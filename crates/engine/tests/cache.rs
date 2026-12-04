use std::sync::Arc;

use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
use superheavy_engine::Error;

#[path = "../src/cache.rs"]
mod cache_under_test;

struct HeldGet {
    ready: std::sync::atomic::AtomicBool,
    bytes: Vec<u8>,
}

impl ObjectStore for HeldGet {
    async fn get(&self, _: &ObjectPath) -> Result<Object, StoreError> {
        std::future::poll_fn(|_| {
            if self.ready.load(std::sync::atomic::Ordering::Relaxed) {
                std::task::Poll::Ready(Ok(Object {
                    bytes: self.bytes.clone(),
                    etag: ETag("test".into()),
                }))
            } else {
                std::task::Poll::Pending
            }
        })
        .await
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

#[derive(Default)]
struct IoFinished(tokio::sync::Notify);

impl std::task::Wake for IoFinished {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.notify_one();
    }
}

async fn occupy_blocking_thread() -> std::sync::mpsc::Sender<()> {
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    tokio::task::spawn_blocking(move || {
        let _ = started_tx.send(());
        let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
    });
    started_rx.await.unwrap();
    release_tx
}

#[test]
fn duplicate_miss_lease_keeps_its_file_after_the_first_reader_drops() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_under_test::FileCache::open(dir.path().join("cache"), 0).unwrap();
        let key = ObjectPath("data.parquet".into());
        let store = HeldGet {
            ready: false.into(),
            bytes: b"contents".to_vec(),
        };
        let bytes = store.bytes.len() as u64;
        let completion = Arc::new(IoFinished::default());
        let waker = std::task::Waker::from(completion.clone());
        let mut duplicate = std::pin::pin!(cache.fetch(&store, &key, bytes));
        assert!(
            duplicate
                .as_mut()
                .poll(&mut std::task::Context::from_waker(&waker))
                .is_pending()
        );

        store
            .ready
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let first = cache.fetch(&store, &key, bytes).await.unwrap();
        let path = first.path();
        assert!(path.exists());

        for step in ["install the file"] {
            let gate = occupy_blocking_thread().await;
            assert!(
                duplicate
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(&waker))
                    .is_pending(),
                "{step}"
            );
            gate.send(()).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), completion.0.notified())
                .await
                .unwrap_or_else(|_| panic!("timed out waiting to {step}"));
        }
        drop(first);

        let duplicate = duplicate.await.unwrap();
        let bytes_read = std::fs::read(duplicate.path());
        assert_eq!(
            bytes_read.as_ref().ok(),
            Some(&store.bytes),
            "the second reader's live lease points to a missing file: {bytes_read:?}"
        );
    });
}

#[test]
fn a_cancelled_download_leaves_no_file_behind() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let files = dir.path().join("cache");
        let cache = cache_under_test::FileCache::open(files.clone(), 1 << 30).unwrap();
        let key = ObjectPath("data.parquet".into());
        let store = HeldGet {
            ready: true.into(),
            bytes: vec![7; 1 << 20],
        };
        let bytes = store.bytes.len() as u64;
        let gate = occupy_blocking_thread().await;
        {
            let completion = Arc::new(IoFinished::default());
            let waker = std::task::Waker::from(completion);
            let mut fetch = std::pin::pin!(cache.fetch(&store, &key, bytes));
            assert!(
                fetch
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(&waker))
                    .is_pending()
            );
        }
        gate.send(()).unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        let left: Vec<_> = std::fs::read_dir(&files)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(left.is_empty(), "{left:?}");
        let lease = cache.fetch(&store, &key, bytes).await.unwrap();
        assert_eq!(std::fs::read(lease.path()).unwrap(), store.bytes);
    });
}
