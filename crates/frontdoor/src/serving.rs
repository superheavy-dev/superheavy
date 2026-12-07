//! What the front door needs to answer statements from the mirror: the mirror's store, a
//! DuckDB worker over it, and the source's clock as Snowflake's responses bound it.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use arrow_array::RecordBatch;
use futures_util::TryStreamExt;
use superheavy_core::{
    ETag, Engine, FileCatalog, MirrorTable, Object, ObjectPath, ObjectStore, PutMode, SourceId,
    SourceInstant, StoreError, Suffix, TableRef,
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

    async fn get_suffix(&self, path: &ObjectPath, n: u64) -> Result<Suffix, StoreError> {
        match self {
            Self::Directory(s) => s.get_suffix(path, n).await,
            Self::S3(s) => s.get_suffix(path, n).await,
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

pub struct Worker(Arc<CopyEngine>);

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
/// the header plus the time since its response arrived. A host's monotonic clock stops while
/// the host is suspended, so a `Date` header is taken only when the host's wall clock and
/// monotonic clock moved together from the request to its response, and no bound is known
/// once they have moved apart since, until the next such header arrives.
#[derive(Default)]
pub struct Clock {
    anchor: Mutex<Option<Anchor>>,
}

/// A moment on both of the host's clocks.
#[derive(Clone, Copy)]
pub struct Stamp {
    monotonic: Instant,
    wall: SystemTime,
}

impl Stamp {
    pub fn now() -> Self {
        Self {
            monotonic: Instant::now(),
            wall: SystemTime::now(),
        }
    }

    fn steady_since(self, earlier: Stamp) -> bool {
        let Some(monotonic) = self.monotonic.checked_duration_since(earlier.monotonic) else {
            return false;
        };
        let drift = match self.wall.duration_since(earlier.wall) {
            Ok(forward) => forward.abs_diff(monotonic),
            Err(back) => back.duration().saturating_add(monotonic),
        };
        drift <= SUSPEND_TOLERANCE
    }
}

#[derive(Clone, Copy)]
struct Anchor {
    at: i64,
    sent: Instant,
    received: Stamp,
}

const SUSPEND_TOLERANCE: Duration = Duration::from_secs(10);

impl Clock {
    /// Takes the bound from a response's `Date` header to a request sent at `sent`.
    pub fn observe(&self, date: Option<&http::HeaderValue>, sent: Stamp) {
        self.observe_at(date, sent, Stamp::now);
    }

    fn observe_at(
        &self,
        date: Option<&http::HeaderValue>,
        sent: Stamp,
        received: impl FnOnce() -> Stamp,
    ) {
        let Some(at) = date
            .and_then(|d| d.to_str().ok())
            .and_then(|d| jiff::fmt::rfc2822::parse(d).ok())
            .and_then(|z| i64::try_from(z.timestamp().as_nanosecond()).ok())
        else {
            return;
        };
        let mut anchor = self.anchor.lock().expect("not poisoned");
        let received = received();
        if anchor.is_some_and(|a| a.received.monotonic > received.monotonic) {
            return;
        }
        if !received.steady_since(sent) {
            *anchor = None;
            return;
        }
        *anchor = Some(Anchor {
            at,
            sent: sent.monotonic,
            received,
        });
    }

    fn anchor_at(&self, now: impl FnOnce() -> Stamp) -> Option<(Anchor, Stamp)> {
        let mut guard = self.anchor.lock().expect("not poisoned");
        let anchor = (*guard)?;
        let now = now();
        if now.monotonic < anchor.received.monotonic {
            return None;
        }
        if !now.steady_since(anchor.received) {
            *guard = None;
            return None;
        }
        Some((anchor, now))
    }

    fn now_at(&self, now: impl FnOnce() -> Stamp) -> Option<SourceInstant> {
        let (anchor, now) = self.anchor_at(now)?;
        Some(SourceInstant(
            anchor
                .at
                .saturating_add(1_000_000_000)
                .saturating_add(nanos_between(anchor.sent, now.monotonic)),
        ))
    }

    fn earliest_at(&self, now: impl FnOnce() -> Stamp) -> Option<SourceInstant> {
        let (anchor, now) = self.anchor_at(now)?;
        Some(SourceInstant(anchor.at.saturating_add(nanos_between(
            anchor.received.monotonic,
            now.monotonic,
        ))))
    }
}

impl SourceClock for Clock {
    fn now(&self) -> Option<SourceInstant> {
        self.now_at(Stamp::now)
    }

    fn earliest(&self) -> Option<SourceInstant> {
        self.earliest_at(Stamp::now)
    }
}

fn nanos_between(from: Instant, to: Instant) -> i64 {
    i64::try_from(to.saturating_duration_since(from).as_nanos()).unwrap_or(i64::MAX)
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the copy's store {0}: {1}")]
    Store(String, String),
    #[error("the copy's worker: {0}")]
    Worker(String),
    #[error("copy: {0}")]
    Config(String),
}

/// The mirror's object store, as the configuration names it.
pub async fn store(mirror: &Mirror) -> Result<MirrorStore, Error> {
    Ok(match mirror.store.strip_prefix("s3://") {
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
    })
}

pub type CopyEngine = DuckDbEngine<FileCatalog<MirrorStore>, MirrorStore>;

/// What reads the copy: its configuration, its object store and the one DuckDB worker that
/// owns its `work_dir`. Clones share the worker, so every server in a process reads the copy
/// through one file cache and one memory limit.
#[derive(Clone)]
pub struct Reader {
    pub mirror: Mirror,
    pub store: MirrorStore,
    pub engine: Arc<CopyEngine>,
}

impl Reader {
    pub async fn open(mirror: &Mirror) -> Result<Self, Error> {
        let store = store(mirror).await?;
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
        Ok(Self {
            mirror: mirror.clone(),
            store,
            engine: Arc::new(engine),
        })
    }

    /// The router settings of the copy: its source, its freshness tolerances, and no cached
    /// table states for a directory store, whose reads are local.
    pub fn router_config(&self) -> RouterConfig {
        let mirror = &self.mirror;
        let mut config = RouterConfig::new(SourceId(mirror.source.clone()));
        if matches!(self.store, MirrorStore::Directory(_)) {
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
        config
    }
}

pub fn router(reader: Reader) -> Result<MirrorRouter, Error> {
    Router::new(
        reader.store.clone(),
        Worker(reader.engine.clone()),
        Clock::default(),
        reader.router_config(),
        Allowlist::shipped(),
    )
    .map_err(|e| Error::Config(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stamp(base: Stamp, monotonic_secs: u64, wall_secs: u64) -> Stamp {
        Stamp {
            monotonic: base.monotonic + Duration::from_secs(monotonic_secs),
            wall: base.wall + Duration::from_secs(wall_secs),
        }
    }

    fn header(date: &'static str) -> http::HeaderValue {
        http::HeaderValue::from_static(date)
    }

    const BEFORE_MIDNIGHT: &str = "Thu, 31 Dec 2026 23:59:00 GMT";

    const BEFORE_MIDNIGHT_NANOS: i64 = 1_798_761_540_000_000_000;

    fn observed_before_midnight() -> (Clock, Stamp) {
        let clock = Clock::default();
        let base = Stamp::now();
        clock.observe_at(Some(&header(BEFORE_MIDNIGHT)), base, || base);
        (clock, base)
    }

    #[test]
    fn a_slow_response_widens_the_clock_bounds_by_its_round_trip() {
        let clock = Clock::default();
        let date = header("Thu, 31 Dec 2026 23:59:15 GMT");
        let now = Stamp::now();
        let sent = Stamp {
            monotonic: now
                .monotonic
                .checked_sub(Duration::from_secs(360))
                .expect("the host has been up for six minutes"),
            wall: now.wall - Duration::from_secs(360),
        };
        clock.observe(Some(&date), sent);
        let at = 1_798_761_555_000_000_000;
        let (earliest, latest) = (clock.earliest().unwrap().0, clock.now().unwrap().0);
        assert!((at..at + 60_000_000_000).contains(&earliest), "{earliest}");
        assert!(latest >= at + 361_000_000_000, "{latest}");
    }

    #[test]
    fn a_steady_host_keeps_its_clock_bounds() {
        let (clock, base) = observed_before_midnight();
        let later = stamp(base, 30, 30);
        assert_eq!(
            clock.earliest_at(|| later),
            Some(SourceInstant(BEFORE_MIDNIGHT_NANOS + 30_000_000_000))
        );
        assert_eq!(
            clock.now_at(|| later),
            Some(SourceInstant(BEFORE_MIDNIGHT_NANOS + 31_000_000_000))
        );
    }

    #[test]
    fn a_host_suspended_across_midnight_has_no_clock_bounds() {
        let (clock, base) = observed_before_midnight();
        let awake = stamp(base, 2, 8 * 3600);
        assert_eq!(clock.now_at(|| awake), None);
        assert_eq!(clock.earliest_at(|| awake), None);
        let steady = stamp(base, 5, 8 * 3600 + 3);
        assert_eq!(clock.now_at(|| steady), None);
        assert_eq!(clock.earliest_at(|| steady), None);
    }

    #[test]
    fn a_wall_clock_set_back_leaves_no_clock_bounds() {
        let (clock, base) = observed_before_midnight();
        let back = Stamp {
            monotonic: base.monotonic + Duration::from_secs(60),
            wall: base.wall - Duration::from_secs(60),
        };
        assert_eq!(clock.earliest_at(|| back), None);
        assert_eq!(clock.now_at(|| back), None);
    }

    #[test]
    fn a_fresh_date_header_restores_the_bounds_after_a_suspend() {
        let (clock, base) = observed_before_midnight();
        let awake = stamp(base, 2, 8 * 3600);
        assert_eq!(clock.now_at(|| awake), None);
        clock.observe_at(
            Some(&header("Fri, 01 Jan 2027 07:59:02 GMT")),
            awake,
            || awake,
        );
        assert_eq!(
            clock.earliest_at(|| awake),
            Some(SourceInstant(1_798_790_342_000_000_000))
        );
    }

    #[test]
    fn a_response_whose_round_trip_spans_a_suspend_gives_no_bounds() {
        let (clock, base) = observed_before_midnight();
        let sent = stamp(base, 1, 1);
        let awake = stamp(base, 2, 8 * 3600);
        clock.observe_at(Some(&header("Thu, 31 Dec 2026 23:59:01 GMT")), sent, || {
            awake
        });
        assert_eq!(clock.now_at(|| awake), None);
        assert_eq!(clock.earliest_at(|| awake), None);
        let later = stamp(base, 3, 8 * 3600 + 1);
        assert_eq!(clock.now_at(|| later), None);
    }

    #[test]
    fn a_reader_sampled_before_a_fresh_observation_keeps_it() {
        let (clock, base) = observed_before_midnight();
        let observed = stamp(base, 2, 2);
        clock.observe_at(Some(&header(BEFORE_MIDNIGHT)), observed, || observed);
        assert_eq!(clock.now_at(|| stamp(base, 1, 1)), None);
        assert_eq!(
            clock.earliest_at(|| observed),
            Some(SourceInstant(BEFORE_MIDNIGHT_NANOS))
        );
    }

    #[test]
    fn an_older_observation_does_not_replace_a_newer_one() {
        let (clock, base) = observed_before_midnight();
        let newer = stamp(base, 10, 10);
        clock.observe_at(
            Some(&header("Thu, 31 Dec 2026 23:59:10 GMT")),
            newer,
            || newer,
        );
        let older = stamp(base, 5, 5);
        clock.observe_at(
            Some(&header("Thu, 31 Dec 2026 23:59:05 GMT")),
            older,
            || older,
        );
        assert_eq!(
            clock.earliest_at(|| newer),
            Some(SourceInstant(BEFORE_MIDNIGHT_NANOS + 10_000_000_000))
        );
    }

    #[test]
    fn the_bounds_survive_drift_up_to_the_tolerance_and_no_further() {
        for (wall, kept) in [
            (Duration::new(10, 0), true),
            (Duration::new(9, 999_999_999), false),
            (Duration::new(30, 0), true),
            (Duration::new(30, 1), false),
        ] {
            let (clock, base) = observed_before_midnight();
            let now = Stamp {
                monotonic: base.monotonic + Duration::from_secs(20),
                wall: base.wall + wall,
            };
            assert_eq!(clock.now_at(|| now).is_some(), kept, "{wall:?}");
            assert_eq!(clock.earliest_at(|| now).is_some(), kept, "{wall:?}");
        }
    }

    fn at(base: Stamp, monotonic: Duration, forward: Duration, back: Duration) -> Stamp {
        Stamp {
            monotonic: base.monotonic + monotonic,
            wall: base.wall + forward - back,
        }
    }

    #[test]
    fn a_reader_whose_wall_sample_trails_the_anchor_keeps_it() {
        let (clock, base) = observed_before_midnight();
        let z = Duration::ZERO;
        let reader = at(base, Duration::from_micros(1), z, Duration::from_micros(1));
        assert!(clock.now_at(|| reader).is_some());
        let later = at(base, Duration::from_secs(1), Duration::from_secs(1), z);
        assert_eq!(
            clock.earliest_at(|| later),
            Some(SourceInstant(BEFORE_MIDNIGHT_NANOS + 1_000_000_000))
        );
    }

    #[test]
    fn a_small_wall_step_back_during_a_round_trip_keeps_the_header() {
        let (clock, base) = observed_before_midnight();
        let z = Duration::ZERO;
        let sent = at(base, Duration::from_secs(60), Duration::from_secs(60), z);
        let received = Stamp {
            monotonic: base.monotonic + Duration::from_millis(60_500),
            wall: sent.wall - Duration::from_micros(1),
        };
        clock.observe_at(Some(&header("Thu, 31 Dec 2026 23:59:30 GMT")), sent, || {
            received
        });
        let now = at(base, Duration::from_secs(91), Duration::from_secs(91), z);
        assert_eq!(
            clock.earliest_at(|| now),
            Some(SourceInstant(BEFORE_MIDNIGHT_NANOS + 60_500_000_000))
        );
    }

    #[test]
    fn ten_seconds_of_drift_is_the_edge_in_both_directions() {
        let mono = Duration::from_secs(60);
        let ten = Duration::from_secs(10);
        let ns = Duration::from_nanos(1);
        let z = Duration::ZERO;
        for (forward, back, kept) in [
            (mono + ten, z, true),
            (mono + ten + ns, z, false),
            (mono, ten, true),
            (mono, ten + ns, false),
            (z, ten, false),
        ] {
            let (clock, base) = observed_before_midnight();
            let now = at(base, mono, forward, back);
            assert_eq!(clock.now_at(|| now).is_some(), kept, "{forward:?} {back:?}");
        }
    }

    #[test]
    fn a_rejected_response_older_than_the_anchor_leaves_it() {
        let (clock, base) = observed_before_midnight();
        let newer = stamp(base, 10, 10);
        clock.observe_at(Some(&header(BEFORE_MIDNIGHT)), newer, || newer);
        let sent = stamp(base, 1, 1);
        let received = stamp(base, 5, 3600);
        clock.observe_at(Some(&header("Thu, 31 Dec 2026 23:59:05 GMT")), sent, || {
            received
        });
        assert_eq!(
            clock.earliest_at(|| newer),
            Some(SourceInstant(BEFORE_MIDNIGHT_NANOS))
        );
    }
}
