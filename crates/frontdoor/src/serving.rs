//! What the front door needs to answer statements from the mirror: the mirror's store, a
//! DuckDB worker over it, and the source's clock as Snowflake's responses bound it.

use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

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
/// the header plus the time since its response arrived.
#[derive(Default)]
pub struct Clock {
    anchor: Mutex<Option<Anchor>>,
}

#[derive(Clone, Copy)]
struct Anchor {
    at: i64,
    sent: Instant,
    received: Instant,
}

impl Clock {
    /// Takes the bound from a response's `Date` header to a request sent at `sent`.
    pub fn observe(&self, date: Option<&http::HeaderValue>, sent: Instant) {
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
            received: Instant::now(),
        });
    }
}

impl SourceClock for Clock {
    fn now(&self) -> Option<SourceInstant> {
        let anchor = (*self.anchor.lock().expect("not poisoned"))?;
        Some(SourceInstant(
            anchor
                .at
                .saturating_add(1_000_000_000)
                .saturating_add(nanos_since(anchor.sent)),
        ))
    }

    fn earliest(&self) -> Option<SourceInstant> {
        let anchor = (*self.anchor.lock().expect("not poisoned"))?;
        Some(SourceInstant(
            anchor.at.saturating_add(nanos_since(anchor.received)),
        ))
    }
}

fn nanos_since(instant: Instant) -> i64 {
    i64::try_from(instant.elapsed().as_nanos()).unwrap_or(i64::MAX)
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

pub async fn router(mirror: &Mirror) -> Result<MirrorRouter, Error> {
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
}
