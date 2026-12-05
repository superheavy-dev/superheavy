use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::Poll;
use std::time::Duration;

use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
use superheavy_engine::Error;
use tokio::time::{Instant, advance, sleep, timeout};

struct Store<F>(F);

impl<F, Fut> ObjectStore for Store<F>
where
    F: Fn(ObjectPath) -> Fut + Sync,
    Fut: Future<Output = Result<Object, StoreError>> + Send,
{
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.0(path.clone()).await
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

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

fn assert_timeout<T>(result: Result<T, Error>, key: &ObjectPath, after: u64) {
    assert!(
        matches!(&result, Err(Error::GetTimedOut { path, after: elapsed }) if path == key && *elapsed == secs(after)),
        "unexpected result: {:?}",
        result.err()
    );
}

mod objects {
    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/objects.rs"));

    #[tokio::test(start_paused = true)]
    async fn queued_and_late_metadata_readers_do_not_depend_on_polling_the_leader() {
        use crate::{
            AtomicUsize, SeqCst, Store, advance, assert_timeout, poll_once, secs, timeout,
        };
        let cache = ObjectCache::default();
        let key = ObjectPath("metadata.json".into());
        let calls = AtomicUsize::new(0);
        let store = Store(|_| async {
            calls.fetch_add(1, SeqCst);
            std::future::pending().await
        });
        let mut leader = Box::pin(cache.get(&store, &key));
        assert!(poll_once(leader.as_mut()).await.is_pending());
        let mut queued = Box::pin(cache.get(&store, &key));
        assert!(poll_once(queued.as_mut()).await.is_pending());
        advance(secs(31)).await;
        let (queued, late) = tokio::join!(
            timeout(secs(1), queued),
            timeout(secs(1), cache.get(&store, &key)),
        );
        assert_eq!(calls.load(SeqCst), 1);
        assert_timeout(leader.await, &key, 30);
        let state = cache.state.lock().unwrap();
        assert!(state.flights.is_empty() && state.kept.is_empty());
        assert!(
            queued.is_ok() && late.is_ok(),
            "queued: {queued:?}; late: {late:?}; neither reader should wait on the expired leader"
        );
        assert_timeout(queued.unwrap(), &key, 30);
        assert_timeout(late.unwrap(), &key, 30);
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_error_hands_off_with_only_the_remaining_budget() {
        use crate::{AtomicUsize, Instant, SeqCst, Store, assert_timeout, secs, sleep};
        use superheavy_core::{ETag, Object, StoreError};
        for retry_seconds in [1, 10] {
            let cache = ObjectCache::default();
            let key = ObjectPath("metadata.json".into());
            let calls = AtomicUsize::new(0);
            let calls = &calls;
            let store = Store(move |path| async move {
                if calls.fetch_add(1, SeqCst) == 0 {
                    sleep(secs(25)).await;
                    Err(StoreError::NotFound(path))
                } else {
                    sleep(secs(retry_seconds)).await;
                    Ok(Object {
                        bytes: vec![7],
                        etag: ETag("test".into()),
                    })
                }
            });
            let start = Instant::now();
            let (leader, waiter1, waiter2) = tokio::join!(
                cache.get(&store, &key),
                cache.get(&store, &key),
                cache.get(&store, &key),
            );
            assert!(matches!(leader, Err(Error::Store(StoreError::NotFound(_)))));
            assert_eq!(calls.load(SeqCst), 2);
            assert!(cache.state.lock().unwrap().flights.is_empty());
            if retry_seconds == 1 {
                assert_eq!(start.elapsed(), secs(26));
                assert_eq!(&*waiter1.unwrap(), &[7]);
                assert_eq!(&*waiter2.unwrap(), &[7]);
            } else {
                assert_eq!(start.elapsed(), secs(30));
                assert_timeout(waiter1, &key, 30);
                assert_timeout(waiter2, &key, 30);
                assert!(cache.state.lock().unwrap().kept.is_empty());
            }
        }
    }
}

mod cache {
    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/cache.rs"));

    #[tokio::test(start_paused = true)]
    async fn manifest_deadline_boundaries_and_permit_recovery() {
        use crate::{Instant, Store, assert_timeout, secs};
        let dir = tempfile::tempdir().unwrap();
        let cache = FileCache::open(dir.path().into(), 1 << 30).unwrap();
        let store = Store(|_| std::future::pending());
        let key = ObjectPath("data.parquet".into());
        for (bytes, expected) in [
            (0, 30),
            (256 << 20, 62),
            ((1 << 30) - 1, 157),
            (1 << 30, 158),
            ((1 << 30) + 1, 158),
            (i64::MAX as u64, 158),
            (u64::MAX, 158),
        ] {
            let start = Instant::now();
            assert_timeout(cache.fetch(&store, &key, bytes).await, &key, expected);
            assert_eq!(start.elapsed(), secs(expected), "{bytes} bytes");
            assert_eq!(cache.downloads.available_permits(), DOWNLOAD_MIB as usize);
            let state = cache.state.lock().unwrap();
            assert!(state.entries.is_empty());
            assert_eq!(state.used, 0);
        }
        let ready = Store(|_| async {
            Ok(superheavy_core::Object {
                bytes: vec![7],
                etag: superheavy_core::ETag("test".into()),
            })
        });
        let lease = cache.fetch(&ready, &key, 1).await.unwrap();
        assert_eq!(std::fs::read(lease.path()).unwrap(), [7]);
    }

    #[tokio::test(start_paused = true)]
    async fn file_hedge_timer_respects_mirror_size_and_cap() {
        use crate::{Instant, Store, assert_timeout, poll_once, secs};
        let dir = tempfile::tempdir().unwrap();
        let cache = FileCache::open(dir.path().into(), 1 << 30).unwrap();
        let starts = Mutex::new(Vec::new());
        let store = Store(|_| async {
            starts.lock().unwrap().push(Instant::now());
            std::future::pending().await
        });
        let key = ObjectPath("data.parquet".into());
        for (bytes, hedge_after, deadline, permits) in [
            (256 << 20, 9, 62, DOWNLOAD_MIB),
            ((1 << 30) - 1, 32, 157, 2 * DOWNLOAD_MIB),
            (1 << 30, 33, 158, 2 * DOWNLOAD_MIB),
            (i64::MAX as u64, 33, 158, 2 * DOWNLOAD_MIB),
        ] {
            let existing = cache.downloads.available_permits();
            cache.downloads.add_permits(permits as usize - existing);
            starts.lock().unwrap().clear();
            let start = Instant::now();
            let mut leader = Box::pin(cache.fetch(&store, &key, bytes));
            assert!(poll_once(leader.as_mut()).await.is_pending());
            let (leader, hedge) = tokio::join!(leader, cache.fetch(&store, &key, bytes));
            assert_timeout(leader, &key, deadline);
            assert_timeout(hedge, &key, deadline);
            assert_eq!(*starts.lock().unwrap(), [start, start + secs(hedge_after)]);
            assert_eq!(cache.downloads.available_permits(), permits as usize);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn overlapping_manifest_reservations_must_not_poison_the_cache() {
        use crate::{Store, poll_once};
        use std::panic::{AssertUnwindSafe, catch_unwind};
        let dir = tempfile::tempdir().unwrap();
        let cache = FileCache::open(dir.path().into(), 1 << 30).unwrap();
        let store = Store(|_| std::future::pending());
        let keys = ["a", "b", "c"].map(|name| ObjectPath(format!("{name}.parquet")));
        let (mut a, mut b, mut c) = (
            Box::pin(cache.fetch(&store, &keys[0], i64::MAX as u64)),
            Box::pin(cache.fetch(&store, &keys[1], i64::MAX as u64)),
            Box::pin(cache.fetch(&store, &keys[2], 2)),
        );
        let result = poll_once(a.as_mut()).await;
        assert!(!matches!(result, std::task::Poll::Ready(Ok(_))));
        let result = poll_once(b.as_mut()).await;
        assert!(!matches!(result, std::task::Poll::Ready(Ok(_))));
        let result = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(catch_unwind(AssertUnwindSafe(|| c.as_mut().poll(cx))))
        })
        .await;
        if result.is_err() {
            let poisoned = cache.state.is_poisoned();
            let a_drop = catch_unwind(AssertUnwindSafe(|| drop(a))).is_err();
            let b_drop = catch_unwind(AssertUnwindSafe(|| drop(b))).is_err();
            panic!(
                "manifest reservation panicked; mutex poisoned: {poisoned}; earlier leases panic on drop: {a_drop}, {b_drop}"
            );
        }
        let (used, reserved) = {
            let state = cache.state.lock().unwrap();
            (
                state.used,
                state
                    .entries
                    .values()
                    .map(|entry| u128::from(entry.bytes))
                    .sum::<u128>(),
            )
        };
        drop((a, b, c, result));
        assert!(!cache.state.is_poisoned());
        assert_eq!(cache.downloads.available_permits(), DOWNLOAD_MIB as usize);
        assert_eq!(
            used, reserved,
            "active reservation accounting must not wrap"
        );
    }
}
