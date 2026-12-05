use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::Poll;
use std::time::Duration;

use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
use superheavy_engine::Error;
use tokio::sync::Notify;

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

fn body(bytes: Vec<u8>) -> Object {
    Object {
        bytes,
        etag: ETag("test".into()),
    }
}

async fn pending_once<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

mod cache {
    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/cache.rs"));

    mod adv {
        use super::*;
        use crate::{Duration, Store, body, pending_once};

        fn deadline_for(bytes: u64) -> Option<Duration> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            rt.block_on(async {
                let tmp = tempfile::tempdir().unwrap();
                let cache = FileCache::open(tmp.path().into(), u64::MAX).unwrap();
                let store = Store(move |_| async move { std::future::pending().await });
                let path = ObjectPath("x.parquet".into());
                let start = tokio::time::Instant::now();
                let r = cache.fetch(&store, &path, bytes).await;
                let after = match r {
                    Err(Error::GetTimedOut { after, .. }) => Some(after),
                    _ => None,
                };
                assert_eq!(Some(start.elapsed()), after);
                assert_eq!(cache.downloads.available_permits(), DOWNLOAD_MIB as usize);
                after
            })
        }

        #[test]
        fn deadline_boundaries() {
            let cases: &[(u64, u64)] = &[
                (0, 30),
                (1, 30),
                (8 * MIB - 1, 30),
                (8 * MIB, 31),
                (256 * MIB, 62),
                (256 * MIB + 3 * MIB, 62),
                ((1 << 30) - 1, 157),
                (1 << 30, 158),
                ((1 << 30) + 1, 158),
                (2 << 30, 158),
                (i64::MAX as u64, 158),
                (u64::MAX, 158),
            ];
            for &(bytes, secs) in cases {
                assert_eq!(
                    deadline_for(bytes),
                    Some(Duration::from_secs(secs)),
                    "bytes={bytes}"
                );
            }
        }

        async fn hedge_at(bytes: u64) -> Duration {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), u64::MAX).unwrap();
            let calls = &std::sync::atomic::AtomicUsize::new(0);
            let store = Store(move |_| async move {
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    Ok(body(vec![1]))
                }
            });
            let path = ObjectPath("h.parquet".into());
            let start = tokio::time::Instant::now();
            let mut leader = Box::pin(cache.fetch(&store, &path, bytes));
            pending_once(leader.as_mut()).await;
            let r = cache.fetch(&store, &path, bytes).await;
            assert!(
                matches!(r, Err(Error::FileSize { .. })),
                "hedge result {:?}",
                r.as_ref().err()
            );
            let at = start.elapsed();
            drop(leader);
            at
        }

        #[tokio::test(start_paused = true)]
        async fn hedge_boundaries() {
            assert_eq!(hedge_at(2).await, Duration::from_secs(1));
            assert_eq!(hedge_at(256 * MIB).await, Duration::from_secs(9));
            assert_eq!(hedge_at(255 * MIB).await, Duration::from_secs(8));
        }

        #[tokio::test(start_paused = true)]
        async fn real_256mib_file_at_8mib_per_sec_floor_succeeds() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), 1 << 40).unwrap();
            let store = Store(move |_| async move {
                tokio::time::sleep(Duration::from_secs(61)).await;
                Ok(body(vec![1; (256 * MIB) as usize]))
            });
            let path = ObjectPath("real.parquet".into());
            let lease = cache.fetch(&store, &path, 256 * MIB).await.unwrap();
            assert_eq!(std::fs::metadata(lease.path()).unwrap().len(), 256 * MIB);
        }
    }
}

mod objects {
    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/objects.rs"));

    mod adv {
        use super::*;
        use crate::{
            AtomicUsize, Duration, Future, Notify, Poll, SeqCst, Store, body, pending_once, poll_fn,
        };
        use superheavy_core::StoreError;

        fn flights_empty(cache: &ObjectCache) -> bool {
            cache.state.lock().unwrap().flights.is_empty()
        }

        #[tokio::test(start_paused = true)]
        async fn thousand_readers_share_one_deadline_then_fresh_flight_succeeds() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                if calls.fetch_add(1, SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    Ok(body(vec![9]))
                }
            });
            let path = ObjectPath("m.json".into());
            let start = tokio::time::Instant::now();
            let reads = (0..1000).map(|i| {
                let cache = &cache;
                let store = &store;
                let path = &path;
                async move {
                    tokio::time::sleep(Duration::from_millis(i * 29)).await;
                    let r = cache.get(store, path).await;
                    (r.is_err(), start.elapsed())
                }
            });
            let out = futures_util::future::join_all(reads).await;
            for (err, at) in out {
                assert!(err);
                assert_eq!(at, Duration::from_secs(30));
            }
            assert_eq!(calls.load(SeqCst), 1);
            assert!(flights_empty(&cache));
            assert_eq!(&*cache.get(&store, &path).await.unwrap(), &[9]);
            assert_eq!(calls.load(SeqCst), 2);
            assert!(flights_empty(&cache));
        }

        #[tokio::test(start_paused = true)]
        async fn newcomer_joining_expired_flight_fails_without_get_and_nothing_leaks() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                if calls.fetch_add(1, SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    Ok(body(vec![9]))
                }
            });
            let path = ObjectPath("m.json".into());
            let mut leader = Box::pin(cache.get(&store, &path));
            pending_once(leader.as_mut()).await;
            let mut waiter = Box::pin(cache.get(&store, &path));
            pending_once(waiter.as_mut()).await;
            tokio::time::advance(Duration::from_secs(30)).await;
            assert!(matches!(leader.await, Err(Error::GetTimedOut { .. })));
            assert!(!flights_empty(&cache));
            let l = poll_fn(|cx| Poll::Ready(Box::pin(cache.get(&store, &path)).as_mut().poll(cx)))
                .await;
            let Poll::Ready(l) = l else {
                panic!("a reader joining an expired flight must fail on its first poll");
            };
            let w = waiter.await;
            assert!(matches!(w, Err(Error::GetTimedOut { .. })), "waiter: {w:?}");
            assert!(matches!(l, Err(Error::GetTimedOut { .. })), "late: {l:?}");
            assert_eq!(calls.load(SeqCst), 1);
            assert!(flights_empty(&cache));
            assert_eq!(&*cache.get(&store, &path).await.unwrap(), &[9]);
            assert_eq!(calls.load(SeqCst), 2);
        }

        #[tokio::test(start_paused = true)]
        async fn non_timeout_error_retry_bounded_by_shared_deadline() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |path| async move {
                match calls.fetch_add(1, SeqCst) {
                    0 => {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        Err(StoreError::NotFound(path))
                    }
                    _ => std::future::pending().await,
                }
            });
            let path = ObjectPath("m.json".into());
            let start = tokio::time::Instant::now();
            let read = || async { (cache.get(&store, &path).await, start.elapsed()) };
            let (a, b, c) = tokio::join!(read(), read(), read());
            assert!(
                matches!(a.0, Err(Error::Store(StoreError::NotFound(_)))),
                "{:?}",
                a.0
            );
            assert_eq!(a.1, Duration::from_secs(10));
            for r in [b, c] {
                assert!(matches!(r.0, Err(Error::GetTimedOut { .. })), "{:?}", r.0);
                assert_eq!(r.1, Duration::from_secs(30));
            }
            assert_eq!(calls.load(SeqCst), 2);
            assert!(flights_empty(&cache));
        }

        #[tokio::test(start_paused = true)]
        async fn non_timeout_error_retry_succeeds_within_remaining_budget() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |path| async move {
                match calls.fetch_add(1, SeqCst) {
                    0 => {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        Err(StoreError::NotFound(path))
                    }
                    _ => {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        Ok(body(vec![4]))
                    }
                }
            });
            let path = ObjectPath("m.json".into());
            let start = tokio::time::Instant::now();
            let read = || async { (cache.get(&store, &path).await, start.elapsed()) };
            let (a, b, c) = tokio::join!(read(), read(), read());
            assert!(a.0.is_err());
            for r in [b, c] {
                assert_eq!(&*r.0.unwrap(), &[4]);
                assert_eq!(r.1, Duration::from_secs(15));
            }
            assert_eq!(calls.load(SeqCst), 2);
            assert!(flights_empty(&cache));
        }

        #[tokio::test(start_paused = true)]
        async fn leader_error_exactly_at_deadline_no_second_get() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |path| async move {
                calls.fetch_add(1, SeqCst);
                tokio::time::sleep(Duration::from_secs(30)).await;
                Err(StoreError::NotFound(path))
            });
            let path = ObjectPath("m.json".into());
            let (a, b) = tokio::join!(cache.get(&store, &path), cache.get(&store, &path));
            assert!(a.is_err() && b.is_err());
            assert_eq!(calls.load(SeqCst), 1);
            assert!(flights_empty(&cache));
        }

        #[tokio::test(start_paused = true)]
        async fn cancelled_leader_hands_off_with_remaining_budget() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                calls.fetch_add(1, SeqCst);
                std::future::pending().await
            });
            let path = ObjectPath("m.json".into());
            let start = tokio::time::Instant::now();
            let mut leader = Box::pin(cache.get(&store, &path));
            pending_once(leader.as_mut()).await;
            let mut waiter = Box::pin(cache.get(&store, &path));
            pending_once(waiter.as_mut()).await;
            tokio::time::sleep(Duration::from_secs(20)).await;
            drop(leader);
            assert!(matches!(waiter.await, Err(Error::GetTimedOut { .. })));
            assert_eq!(start.elapsed(), Duration::from_secs(30));
            assert_eq!(calls.load(SeqCst), 2);
            assert!(flights_empty(&cache));
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn panicking_leader_does_not_poison_or_wedge() {
            let cache = std::sync::Arc::new(ObjectCache::default());
            static CALLS: AtomicUsize = AtomicUsize::new(0);
            static GATE: Notify = Notify::const_new();
            let path = ObjectPath("m.json".into());
            let spawn = |c: std::sync::Arc<ObjectCache>, p: ObjectPath| {
                tokio::spawn(async move {
                    let store = Store(|_| async {
                        if CALLS.fetch_add(1, SeqCst) == 0 {
                            GATE.notified().await;
                            panic!("leader store panicked");
                        }
                        Ok(body(vec![3]))
                    });
                    c.get(&store, &p).await.map(|b| b.to_vec())
                })
            };
            let leader = spawn(cache.clone(), path.clone());
            while CALLS.load(SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            let waiter = spawn(cache.clone(), path.clone());
            tokio::time::sleep(Duration::from_millis(50)).await;
            GATE.notify_one();
            assert!(leader.await.unwrap_err().is_panic());
            assert_eq!(waiter.await.unwrap().unwrap(), vec![3]);
            assert!(flights_empty(&cache));
        }
    }
}
