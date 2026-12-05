use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use superheavy_core::{
    ETag, Engine, FileCatalog, IcebergLocation, Ident, MirrorTable, Object, ObjectPath,
    ObjectStore, PutMode, SnapshotId, SourceId, StoreError, TableRef,
};
use superheavy_engine::{DuckDbEngine, Error, Resources, relation};

#[derive(Clone)]
struct Scripted {
    calls: Arc<AtomicUsize>,
    hang_first: usize,
    answer_after: Duration,
}

impl ObjectStore for Scripted {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        let n = self.calls.fetch_add(1, SeqCst);
        if n < self.hang_first {
            std::future::pending().await
        } else {
            tokio::time::sleep(self.answer_after).await;
            Err(StoreError::NotFound(path.clone()))
        }
    }
    async fn put(&self, _: &ObjectPath, _: Vec<u8>, _: PutMode) -> Result<ETag, StoreError> {
        unreachable!()
    }
    async fn list(&self, _: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        unreachable!()
    }
    async fn delete(&self, _: &ObjectPath) -> Result<(), StoreError> {
        unreachable!()
    }
}

fn setup(
    store: Scripted,
) -> (
    tempfile::TempDir,
    DuckDbEngine<FileCatalog<Scripted>, Scripted>,
    TableRef,
    MirrorTable,
) {
    let dir = tempfile::tempdir().unwrap();
    let worker = DuckDbEngine::open(
        FileCatalog::new(store.clone()),
        store,
        &Resources {
            local_dir: dir.path().into(),
            cache_bytes: 1 << 20,
            memory_limit_bytes: 1 << 30,
            threads: 1,
        },
    )
    .unwrap();
    let table = TableRef {
        source: SourceId("test".into()),
        path: vec![Ident("T".into())],
    };
    let pin = MirrorTable {
        table: table.clone(),
        iceberg: IcebergLocation("t".into()),
        snapshot: SnapshotId(1),
    };
    (dir, worker, table, pin)
}

#[tokio::test(start_paused = true)]
async fn engine_recovers_after_catalog_timeout_and_after_outer_cancel() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (_dir, worker, table, pin) = setup(Scripted {
        calls: calls.clone(),
        hang_first: 2,
        answer_after: Duration::ZERO,
    });
    let sql = format!("SELECT 1 FROM {}", relation(&table));
    let session = worker.session("UTC");
    let start = tokio::time::Instant::now();
    let r = session.execute(&sql, std::slice::from_ref(&pin)).await;
    assert!(matches!(r, Err(Error::CatalogTimedOut { .. })));
    assert_eq!(start.elapsed(), Duration::from_secs(30));
    let cancelled = tokio::time::timeout(
        Duration::from_secs(10),
        session.execute(&sql, std::slice::from_ref(&pin)),
    )
    .await;
    assert!(cancelled.is_err());
    let r = session.execute(&sql, std::slice::from_ref(&pin)).await;
    assert!(matches!(r, Err(Error::NotMirrored(_))), "{:?}", r.err());
    assert_eq!(calls.load(SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn catalog_answer_just_inside_deadline_is_not_a_timeout() {
    let (_dir, worker, table, pin) = setup(Scripted {
        calls: Arc::new(AtomicUsize::new(0)),
        hang_first: 0,
        answer_after: Duration::from_millis(29_999),
    });
    let sql = format!("SELECT 1 FROM {}", relation(&table));
    let r = worker.session("UTC").execute(&sql, &[pin]).await;
    assert!(matches!(r, Err(Error::NotMirrored(_))), "{:?}", r.err());
}

#[tokio::test(start_paused = true)]
async fn concurrent_queries_on_hung_catalog_each_bounded() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (_dir, worker, table, pin) = setup(Scripted {
        calls: calls.clone(),
        hang_first: usize::MAX,
        answer_after: Duration::ZERO,
    });
    let sql = format!("SELECT 1 FROM {}", relation(&table));
    let session = worker.session("UTC");
    let start = tokio::time::Instant::now();
    let runs = (0..8).map(|_| session.execute(&sql, std::slice::from_ref(&pin)));
    let out = futures_util::future::join_all(runs).await;
    for r in out {
        assert!(matches!(r, Err(Error::CatalogTimedOut { .. })));
    }
    assert_eq!(start.elapsed(), Duration::from_secs(30));
}
