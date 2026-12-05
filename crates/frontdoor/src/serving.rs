//! What the front door needs to answer statements from the mirror: the mirror's store, a
//! DuckDB worker over it, and the source's clock as Snowflake's responses bound it.

use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use arrow_array::RecordBatch;
use futures_util::TryStreamExt;
use superheavy_core::{
    ETag, Engine, FileCatalog, MirrorTable, Object, ObjectPath, ObjectStore, PutMode, SourceId,
    SourceInstant, StoreError, TableRef,
};
use superheavy_engine::{DuckDbEngine, Resources};
use superheavy_router::{Config as RouterConfig, Router, SourceClock};
use superheavy_store::{DirectoryStore, S3Store};
use superheavy_translate::Allowlist;

use crate::config::Mirror;

const CACHE_BYTES: u64 = 8 << 30;

const MEMORY_LIMIT_BYTES: u64 = 4 << 30;

pub type MirrorRouter = Router<MirrorStore, Worker, Clock>;

#[derive(Clone)]
pub enum MirrorStore {
    Directory(DirectoryStore),
    S3(S3Store),
}

impl ObjectStore for MirrorStore {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        match self {
            Self::Directory(s) => s.get(path).await,
            Self::S3(s) => s.get(path).await,
        }
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        match self {
            Self::Directory(s) => s.put(path, bytes, mode).await,
            Self::S3(s) => s.put(path, bytes, mode).await,
        }
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        match self {
            Self::Directory(s) => s.list(prefix).await,
            Self::S3(s) => s.list(prefix).await,
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self {
            Self::Directory(s) => s.delete(path).await,
            Self::S3(s) => s.delete(path).await,
        }
    }
}

pub struct Worker(DuckDbEngine<FileCatalog<MirrorStore>, MirrorStore>);

impl superheavy_router::Worker for Worker {
    fn relation(&self, table: &TableRef) -> String {
        superheavy_engine::relation(table)
    }

    async fn run(
        &self,
        time_zone: &str,
        sql: &str,
        pins: &[MirrorTable],
    ) -> Result<Vec<RecordBatch>, String> {
        let batches = self
            .0
            .session(time_zone)
            .execute(sql, pins)
            .await
            .map_err(|e| e.to_string())?;
        batches.try_collect().await.map_err(|e| e.to_string())
    }
}

/// Bounds on Snowflake's clock from the latest `Date` header Snowflake sent: the header
/// rounded up to the next second plus the time since the request it answered was sent, and
/// the header plus the time since its response arrived. No bound is known once the host's
/// wall clock has moved apart from its monotonic clock since that response, as it does when
/// the host was suspended, until the next `Date` header arrives.
#[derive(Default)]
pub struct Clock {
    anchor: Mutex<Option<Anchor>>,
}

#[derive(Clone, Copy)]
struct Anchor {
    at: i64,
    sent: Instant,
    received: Instant,
    wall: SystemTime,
}

const SUSPEND_TOLERANCE: Duration = Duration::from_secs(10);

impl Clock {
    /// Takes the bound from a response's `Date` header to a request sent at `sent`.
    pub fn observe(&self, date: Option<&http::HeaderValue>, sent: Instant) {
        self.observe_at(date, sent, Instant::now(), SystemTime::now());
    }

    fn observe_at(
        &self,
        date: Option<&http::HeaderValue>,
        sent: Instant,
        received: Instant,
        wall: SystemTime,
    ) {
        let Some(at) = date
            .and_then(|d| d.to_str().ok())
            .and_then(|d| jiff::fmt::rfc2822::parse(d).ok())
            .and_then(|z| i64::try_from(z.timestamp().as_nanosecond()).ok())
        else {
            return;
        };
        *self.anchor.lock().expect("not poisoned") = Some(Anchor {
            at,
            sent,
            received,
            wall,
        });
    }

    fn anchor_at(&self, now: Instant, wall: SystemTime) -> Option<Anchor> {
        let mut guard = self.anchor.lock().expect("not poisoned");
        let anchor = (*guard)?;
        let monotonic = now.saturating_duration_since(anchor.received);
        let steady = match wall.duration_since(anchor.wall) {
            Ok(forward) => forward.abs_diff(monotonic) <= SUSPEND_TOLERANCE,
            Err(_) => false,
        };
        if !steady {
            *guard = None;
            return None;
        }
        Some(anchor)
    }

    fn now_at(&self, now: Instant, wall: SystemTime) -> Option<SourceInstant> {
        let anchor = self.anchor_at(now, wall)?;
        Some(SourceInstant(
            anchor
                .at
                .saturating_add(1_000_000_000)
                .saturating_add(nanos_between(anchor.sent, now)),
        ))
    }

    fn earliest_at(&self, now: Instant, wall: SystemTime) -> Option<SourceInstant> {
        let anchor = self.anchor_at(now, wall)?;
        Some(SourceInstant(
            anchor
                .at
                .saturating_add(nanos_between(anchor.received, now)),
        ))
    }
}

impl SourceClock for Clock {
    fn now(&self) -> Option<SourceInstant> {
        self.now_at(Instant::now(), SystemTime::now())
    }

    fn earliest(&self) -> Option<SourceInstant> {
        self.earliest_at(Instant::now(), SystemTime::now())
    }
}

fn nanos_between(from: Instant, to: Instant) -> i64 {
    i64::try_from(to.saturating_duration_since(from).as_nanos()).unwrap_or(i64::MAX)
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("mirror store {0}: {1}")]
    Store(String, String),
    #[error("mirror worker: {0}")]
    Worker(String),
    #[error("mirror: {0}")]
    Config(String),
}

pub async fn router(mirror: &Mirror) -> Result<MirrorRouter, Error> {
    let store = match mirror.store.strip_prefix("s3://") {
        Some(location) => {
            let (bucket, prefix) = location.split_once('/').unwrap_or((location, ""));
            MirrorStore::S3(
                S3Store::new(bucket, prefix)
                    .await
                    .map_err(|e| Error::Store(mirror.store.clone(), e.to_string()))?,
            )
        }
        None => MirrorStore::Directory(
            DirectoryStore::open(Path::new(&mirror.store))
                .map_err(|e| Error::Store(mirror.store.clone(), e.to_string()))?,
        ),
    };
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let engine = DuckDbEngine::open(
        FileCatalog::new(store.clone()),
        store.clone(),
        &Resources {
            local_dir: mirror.work_dir.clone(),
            cache_bytes: CACHE_BYTES,
            memory_limit_bytes: MEMORY_LIMIT_BYTES,
            threads,
        },
    )
    .map_err(|e| Error::Worker(e.to_string()))?;
    let mut config = RouterConfig::new(SourceId(mirror.source.clone()));
    if matches!(store, MirrorStore::Directory(_)) {
        config.state_ttl = Duration::ZERO;
    }
    if let Some(seconds) = mirror.tolerance_seconds {
        config.tolerance = Duration::from_secs(seconds);
    }
    config.tolerances = mirror
        .tolerances
        .iter()
        .map(|(table, seconds)| (table.clone(), Duration::from_secs(*seconds)))
        .collect();
    Router::new(
        store,
        Worker(engine),
        Clock::default(),
        config,
        Allowlist::shipped(),
    )
    .map_err(|e| Error::Config(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slow_response_widens_the_clock_bounds_by_its_round_trip() {
        let clock = Clock::default();
        let date = http::HeaderValue::from_static("Thu, 31 Dec 2026 23:59:15 GMT");
        let sent = Instant::now()
            .checked_sub(Duration::from_secs(360))
            .expect("the host has been up for six minutes");
        clock.observe(Some(&date), sent);
        let at = 1_798_761_555_000_000_000;
        let (earliest, latest) = (clock.earliest().unwrap().0, clock.now().unwrap().0);
        assert!((at..at + 60_000_000_000).contains(&earliest), "{earliest}");
        assert!(latest >= at + 361_000_000_000, "{latest}");
    }

    fn observed_before_midnight() -> (Clock, Instant, SystemTime) {
        let clock = Clock::default();
        let date = http::HeaderValue::from_static("Thu, 31 Dec 2026 23:59:00 GMT");
        let (received, wall) = (Instant::now(), SystemTime::now());
        clock.observe_at(Some(&date), received, received, wall);
        (clock, received, wall)
    }

    #[test]
    fn a_steady_host_keeps_its_clock_bounds() {
        let (clock, received, wall) = observed_before_midnight();
        let later = Duration::from_secs(30);
        let at = 1_798_761_540_000_000_000;
        assert_eq!(
            clock.earliest_at(received + later, wall + later),
            Some(SourceInstant(at + 30_000_000_000))
        );
        assert_eq!(
            clock.now_at(received + later, wall + later),
            Some(SourceInstant(at + 31_000_000_000))
        );
    }

    #[test]
    fn a_host_suspended_across_midnight_has_no_clock_bounds() {
        let (clock, received, wall) = observed_before_midnight();
        let awake = received + Duration::from_secs(2);
        let after_midnight = wall + Duration::from_secs(8 * 3600);
        assert_eq!(clock.now_at(awake, after_midnight), None);
        assert_eq!(clock.earliest_at(awake, after_midnight), None);
        let steady = Duration::from_secs(3);
        assert_eq!(clock.now_at(awake + steady, after_midnight + steady), None);
        assert_eq!(
            clock.earliest_at(awake + steady, after_midnight + steady),
            None
        );
    }

    #[test]
    fn a_wall_clock_set_back_leaves_no_clock_bounds() {
        let (clock, received, wall) = observed_before_midnight();
        let now = received + Duration::from_secs(60);
        let back = wall.checked_sub(Duration::from_secs(60)).unwrap();
        assert_eq!(clock.earliest_at(now, back), None);
        assert_eq!(clock.now_at(now, back), None);
    }

    #[test]
    fn a_fresh_date_header_restores_the_bounds_after_a_suspend() {
        let (clock, received, wall) = observed_before_midnight();
        let awake = received + Duration::from_secs(2);
        let after_midnight = wall + Duration::from_secs(8 * 3600);
        assert_eq!(clock.now_at(awake, after_midnight), None);
        let date = http::HeaderValue::from_static("Fri, 01 Jan 2027 07:59:02 GMT");
        clock.observe_at(Some(&date), awake, awake, after_midnight);
        assert_eq!(
            clock.earliest_at(awake, after_midnight),
            Some(SourceInstant(1_798_790_342_000_000_000))
        );
    }
}
