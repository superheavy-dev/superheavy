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

    mod probes {
        use super::*;
        use crate::{AtomicUsize, Duration, Notify, SeqCst, Store, body, pending_once};
        use superheavy_core::StoreError;

        #[tokio::test]
        async fn cancelled_data_leader_releases_permits_and_hands_off() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), MIB).unwrap();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                if calls.fetch_add(1, SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    Ok(body(vec![7]))
                }
            });
            let path = ObjectPath("cancelled.parquet".into());
            let mut leader = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(leader.as_mut()).await;
            let mut waiter = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(waiter.as_mut()).await;
            drop(leader);
            let file = tokio::time::timeout(HEDGE_BASE, waiter)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(std::fs::read(file.path()).unwrap(), [7]);
            assert_eq!(calls.load(SeqCst), 2);
            assert_eq!(cache.downloads.available_permits(), DOWNLOAD_MIB as usize);
        }

        #[tokio::test(start_paused = true)]
        async fn hung_gets_time_out_and_release_permits_to_an_unrelated_download() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), 1 << 30).unwrap();
            let store = Store(move |path: ObjectPath| async move {
                if path.0.starts_with("hung") {
                    std::future::pending().await
                } else {
                    Ok(body(vec![7]))
                }
            });
            let start = tokio::time::Instant::now();
            let first = ObjectPath("hung-1.parquet".into());
            let second = ObjectPath("hung-2.parquet".into());
            let mut hung_first = Box::pin(cache.fetch(&store, &first, 256 * MIB));
            pending_once(hung_first.as_mut()).await;
            let mut hung_second = Box::pin(cache.fetch(&store, &second, 256 * MIB));
            pending_once(hung_second.as_mut()).await;
            assert_eq!(cache.downloads.available_permits(), 0);
            let cold_path = ObjectPath("cold.parquet".into());
            let cold = async {
                let lease = cache.fetch(&store, &cold_path, 1).await;
                (lease, tokio::time::Instant::now())
            };
            let (first_result, second_result, (cold_lease, cold_done)) =
                tokio::time::timeout(Duration::from_secs(3600), async {
                    tokio::join!(hung_first, hung_second, cold)
                })
                .await
                .expect("a hung GET must not hold its permits forever");
            for (result, path) in [(first_result, &first), (second_result, &second)] {
                match result {
                    Err(Error::GetTimedOut {
                        path: timed_out,
                        after,
                    }) => {
                        assert_eq!(&timed_out, path);
                        assert_eq!(after, Duration::from_secs(62));
                    }
                    Err(other) => panic!("expected a GET timeout, got {other}"),
                    Ok(_) => panic!("a GET that never answers must not succeed"),
                }
            }
            let cold_lease = cold_lease.unwrap();
            assert_eq!(std::fs::read(cold_lease.path()).unwrap(), [7]);
            let waited = cold_done - start;
            assert!(
                waited >= Duration::from_secs(62) && waited < Duration::from_secs(63),
                "the unrelated download finished after {waited:?}"
            );
            assert_eq!(cache.downloads.available_permits(), DOWNLOAD_MIB as usize);
        }

        fn timed_out_after(result: &Result<Lease, Error>) -> Option<Duration> {
            match result {
                Err(Error::GetTimedOut { after, .. }) => Some(*after),
                _ => None,
            }
        }

        fn assert_released(cache: &FileCache) {
            assert_eq!(cache.downloads.available_permits(), DOWNLOAD_MIB as usize);
            let state = cache.state.lock().unwrap();
            assert!(state.entries.is_empty());
            assert_eq!(state.used, 0);
        }

        #[tokio::test(start_paused = true)]
        async fn hung_leader_and_hedges_all_time_out_and_release_their_entry() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), 1 << 40).unwrap();
            let store = Store(move |_| async move { std::future::pending().await });
            let path = ObjectPath("hung.parquet".into());
            let reader = || cache.fetch(&store, &path, 256 * MIB);
            let mut leader = Box::pin(reader());
            pending_once(leader.as_mut()).await;
            let results = tokio::time::timeout(Duration::from_secs(3600), async {
                tokio::join!(leader, reader(), reader(), reader())
            })
            .await
            .expect("hung GETs must time out");
            for result in [&results.0, &results.1, &results.2, &results.3] {
                assert_eq!(timed_out_after(result), Some(Duration::from_secs(62)));
            }
            drop(results);
            assert_released(&cache);
        }

        #[tokio::test(start_paused = true)]
        async fn hung_empty_file_get_times_out_at_the_base_deadline() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), 1 << 40).unwrap();
            let store = Store(move |_| async move { std::future::pending().await });
            let path = ObjectPath("empty.parquet".into());
            let result = cache.fetch(&store, &path, 0).await;
            assert_eq!(timed_out_after(&result), Some(Duration::from_secs(30)));
            drop(result);
            assert_released(&cache);
        }

        #[tokio::test(start_paused = true)]
        async fn implausible_manifest_size_cannot_stretch_the_deadline() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), 1 << 40).unwrap();
            let store = Store(move |_| async move { std::future::pending().await });
            let path = ObjectPath("huge.parquet".into());
            let start = tokio::time::Instant::now();
            let result = tokio::time::timeout(
                Duration::from_secs(3600),
                cache.fetch(&store, &path, 1 << 50),
            )
            .await
            .expect("a manifest size must not stretch the GET deadline past an hour");
            assert_eq!(timed_out_after(&result), Some(Duration::from_secs(158)));
            assert_eq!(start.elapsed(), Duration::from_secs(158));
            drop(result);
            assert_released(&cache);
        }

        #[tokio::test(start_paused = true)]
        async fn slow_get_that_finishes_inside_its_deadline_succeeds() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), 1 << 40).unwrap();
            let store = Store(move |_| async move {
                tokio::time::sleep(Duration::from_secs(31)).await;
                Ok(body(vec![1; (8 * MIB) as usize]))
            });
            let path = ObjectPath("slow.parquet".into());
            let file = cache.fetch(&store, &path, 8 * MIB).await.unwrap();
            assert_eq!(std::fs::metadata(file.path()).unwrap().len(), 8 * MIB);
        }

        #[tokio::test]
        async fn cancelled_leaders_timer_must_not_hedge_its_queued_successor() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), MIB).unwrap();
            let reserved = cache
                .downloads
                .clone()
                .acquire_many_owned(511)
                .await
                .unwrap();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                calls.fetch_add(1, SeqCst);
                std::future::pending().await
            });
            let path = ObjectPath("shared.parquet".into());
            let mut first = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(first.as_mut()).await;
            let mut successor = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(successor.as_mut()).await;
            let mut follower = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(follower.as_mut()).await;
            let mut other = Box::pin(cache.downloads.clone().acquire_owned());
            pending_once(other.as_mut()).await;
            drop(first);
            let other = other.await.unwrap();
            pending_once(successor.as_mut()).await;
            assert_eq!(cache.downloads.available_permits(), 0);
            tokio::time::sleep(HEDGE_BASE + Duration::from_millis(50)).await;
            pending_once(follower.as_mut()).await;
            assert_eq!(calls.load(SeqCst), 1, "successor has not entered GET yet");
            drop(other);
            drop(reserved);
            pending_once(successor.as_mut()).await;
            assert_eq!(calls.load(SeqCst), 2, "successor just started its GET");
            pending_once(follower.as_mut()).await;
            assert_eq!(
                calls.load(SeqCst),
                2,
                "the cancelled leader's expired clock started a second GET immediately after its successor"
            );
        }

        #[tokio::test]
        async fn active_hedge_must_observe_primary_install() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), MIB).unwrap();
            let release_primary = &Notify::new();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                match calls.fetch_add(1, SeqCst) {
                    0 => {
                        release_primary.notified().await;
                        Ok(body(vec![7]))
                    }
                    _ => std::future::pending().await,
                }
            });
            let path = ObjectPath("shared.parquet".into());
            let mut leader = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(leader.as_mut()).await;
            let mut follower = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(follower.as_mut()).await;
            tokio::time::sleep(HEDGE_BASE + Duration::from_millis(50)).await;
            pending_once(follower.as_mut()).await;
            assert_eq!(calls.load(SeqCst), 2, "hedge must already be in GET");
            release_primary.notify_one();
            let installed = leader.await.unwrap();
            assert_eq!(std::fs::read(installed.path()).unwrap(), [7]);
            let fresh_reader = cache.fetch(&store, &path, 1).await.unwrap();
            assert_eq!(std::fs::read(fresh_reader.path()).unwrap(), [7]);
            let done = tokio::time::timeout(Duration::from_millis(200), follower).await;
            assert!(
                done.is_ok(),
                "the active hedge stalled even after the primary published the file"
            );
            assert!(done.unwrap().is_ok());
        }

        #[tokio::test]
        async fn hedge_must_not_fire_while_the_leader_waits_for_memory() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), MIB).unwrap();
            let reserved = cache
                .downloads
                .clone()
                .acquire_many_owned(DOWNLOAD_MIB)
                .await
                .unwrap();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                calls.fetch_add(1, SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(body(vec![7]))
            });
            let path = ObjectPath("shared.parquet".into());
            let mut leader = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(leader.as_mut()).await;
            let mut reader = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(reader.as_mut()).await;
            tokio::time::sleep(HEDGE_BASE + Duration::from_millis(50)).await;
            pending_once(reader.as_mut()).await;
            assert_eq!(calls.load(SeqCst), 0);
            drop(reserved);
            let (leader, reader) = tokio::join!(leader, reader);
            assert_eq!(std::fs::read(leader.unwrap().path()).unwrap(), [7]);
            assert_eq!(std::fs::read(reader.unwrap().path()).unwrap(), [7]);
            assert_eq!(
                calls.load(SeqCst),
                1,
                "the leader waited on download memory, not on the store, yet the reader issued its own GET"
            );
        }

        #[tokio::test]
        async fn queued_hedge_must_reuse_file_installed_while_awaiting_permit() {
            let tmp = tempfile::tempdir().unwrap();
            let cache = FileCache::open(tmp.path().into(), MIB).unwrap();
            let reserved = cache
                .downloads
                .clone()
                .acquire_many_owned(511)
                .await
                .unwrap();
            let unblock = &Notify::new();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |path| async move {
                match calls.fetch_add(1, SeqCst) {
                    0 => {
                        unblock.notified().await;
                        Ok(body(vec![7]))
                    }
                    _ => Err(StoreError::NotFound(path)),
                }
            });
            let path = ObjectPath("shared.parquet".into());
            let mut leader = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(leader.as_mut()).await;
            let mut reader = Box::pin(cache.fetch(&store, &path, 1));
            pending_once(reader.as_mut()).await;
            tokio::time::sleep(HEDGE_BASE + Duration::from_millis(50)).await;
            pending_once(reader.as_mut()).await;
            assert_eq!(cache.downloads.available_permits(), 0);
            assert_eq!(calls.load(SeqCst), 1);
            unblock.notify_one();
            let leader = leader.await.unwrap();
            let bytes = std::fs::read(leader.path()).unwrap();
            assert_eq!(bytes, [7]);
            let reader = reader.await;
            assert!(
                reader.is_ok(),
                "file is installed and readable, but reader failed after {} GETs: {:?}",
                calls.load(SeqCst),
                reader.err()
            );
            drop(reserved);
        }
    }
}

mod objects {
    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/objects.rs"));

    mod probes {
        use super::*;
        use crate::{
            AtomicUsize, Duration, Notify, Poll, SeqCst, Store, body, pending_once, poll_fn,
        };
        use superheavy_core::StoreError;

        #[tokio::test]
        async fn metadata_failure_must_not_split_retry_into_two_flights() {
            let cache = ObjectCache::default();
            let unblock = &Notify::new();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |path| async move {
                match calls.fetch_add(1, SeqCst) {
                    0 => {
                        unblock.notified().await;
                        Err(StoreError::NotFound(path))
                    }
                    _ => std::future::pending().await,
                }
            });
            let path = ObjectPath("metadata.json".into());
            let mut leader = Box::pin(cache.get(&store, &path));
            pending_once(leader.as_mut()).await;
            let mut waiter = Box::pin(cache.get(&store, &path));
            pending_once(waiter.as_mut()).await;
            unblock.notify_one();
            assert!(leader.await.is_err());
            poll_fn(|cx| {
                if let Poll::Ready(result) = waiter.as_mut().poll(cx) {
                    assert!(result.is_err());
                }
                Poll::Ready(())
            })
            .await;
            let mut newcomer = Box::pin(cache.get(&store, &path));
            pending_once(newcomer.as_mut()).await;
            assert_eq!(
                calls.load(SeqCst),
                2,
                "retry and newcomer both GET the same key"
            );
        }

        #[tokio::test(start_paused = true)]
        async fn hung_metadata_get_times_out_and_the_next_read_gets_through() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                if calls.fetch_add(1, SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    Ok(body(vec![7]))
                }
            });
            let path = ObjectPath("metadata.json".into());
            let start = tokio::time::Instant::now();
            let hung = tokio::time::timeout(Duration::from_secs(3600), cache.get(&store, &path))
                .await
                .expect("a hung metadata GET must not wait forever");
            match hung {
                Err(Error::GetTimedOut {
                    path: timed_out,
                    after,
                }) => {
                    assert_eq!(timed_out, path);
                    assert_eq!(after, Duration::from_secs(30));
                }
                Err(other) => panic!("expected a GET timeout, got {other}"),
                Ok(_) => panic!("a GET that never answers must not succeed"),
            }
            assert_eq!(start.elapsed(), Duration::from_secs(30));
            assert_eq!(&*cache.get(&store, &path).await.unwrap(), [7]);
            assert_eq!(calls.load(SeqCst), 2);
        }

        #[tokio::test(start_paused = true)]
        async fn readers_queued_on_a_hung_metadata_get_share_its_deadline() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                calls.fetch_add(1, SeqCst);
                std::future::pending().await
            });
            let path = ObjectPath("metadata.json".into());
            let start = tokio::time::Instant::now();
            let read = || async {
                let result = cache.get(&store, &path).await;
                (result, start.elapsed())
            };
            let results = tokio::time::timeout(Duration::from_secs(3600), async {
                tokio::join!(read(), read(), read(), read())
            })
            .await
            .expect("hung metadata GETs must time out");
            for (result, elapsed) in [results.0, results.1, results.2, results.3] {
                assert!(
                    matches!(result, Err(Error::GetTimedOut { after, .. }) if after == Duration::from_secs(30)),
                    "expected a GET timeout, got {result:?}"
                );
                assert_eq!(elapsed, Duration::from_secs(30));
            }
            assert_eq!(calls.load(SeqCst), 1);
            assert!(cache.state.lock().unwrap().flights.is_empty());
        }

        #[tokio::test]
        async fn metadata_admission_must_not_evict_an_active_flight() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |path: ObjectPath| async move {
                if path.0 == "active" {
                    calls.fetch_add(1, SeqCst);
                }
                if path.0 == "complete" {
                    Ok(body(vec![7]))
                } else {
                    std::future::pending().await
                }
            });
            let key = ObjectPath("active".into());
            let mut first = Box::pin(cache.get(&store, &key));
            pending_once(first.as_mut()).await;
            let keys: Vec<_> = (0..MAX_ENTRIES)
                .map(|i| ObjectPath(format!("pending-{i}")))
                .collect();
            let mut pending: Vec<_> = keys
                .iter()
                .map(|key| Box::pin(cache.get(&store, key)))
                .collect();
            for future in &mut pending {
                pending_once(future.as_mut()).await;
            }
            assert_eq!(
                &*cache
                    .get(&store, &ObjectPath("complete".into()))
                    .await
                    .unwrap(),
                &[7]
            );
            let mut second = Box::pin(cache.get(&store, &key));
            pending_once(second.as_mut()).await;
            assert_eq!(
                calls.load(SeqCst),
                1,
                "one active GET was evicted and another started"
            );
        }

        #[tokio::test]
        async fn oversized_metadata_must_not_flush_a_hot_entry() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |path: ObjectPath| async move {
                if path.0 == "large" {
                    Ok(body(vec![0; BUDGET_BYTES as usize + 1]))
                } else {
                    calls.fetch_add(1, SeqCst);
                    Ok(body(vec![7]))
                }
            });
            let hot = ObjectPath("hot".into());
            assert_eq!(&*cache.get(&store, &hot).await.unwrap(), &[7]);
            let big = cache
                .get(&store, &ObjectPath("large".into()))
                .await
                .unwrap();
            assert_eq!(big.len(), BUDGET_BYTES as usize + 1);
            assert_eq!(&*cache.get(&store, &hot).await.unwrap(), &[7]);
            assert_eq!(
                calls.load(SeqCst),
                1,
                "an inadmissible object evicted a warm entry"
            );
        }

        #[tokio::test]
        async fn metadata_cancelled_leader_hands_off_to_existing_waiter() {
            let cache = ObjectCache::default();
            let calls = &AtomicUsize::new(0);
            let store = Store(move |_| async move {
                if calls.fetch_add(1, SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    Ok(body(vec![7]))
                }
            });
            let key = ObjectPath("cancelled".into());
            let mut leader = Box::pin(cache.get(&store, &key));
            pending_once(leader.as_mut()).await;
            let mut waiter = Box::pin(cache.get(&store, &key));
            pending_once(waiter.as_mut()).await;
            drop(leader);
            let bytes = tokio::time::timeout(Duration::from_secs(1), waiter)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&*bytes, &[7]);
            assert_eq!(calls.load(SeqCst), 2);
        }
    }
}
