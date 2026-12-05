use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::OnceCell;
use tokio::time::Instant;

type Read<V> = Arc<OnceCell<Result<Option<V>, String>>>;

/// Objects read from the object store, each reused until `ttl` after its read began. Callers that
/// ask for a key while its read is in flight share that read. A value is returned only when its
/// read began less than the TTL ago and after the last [`Recent::clear`]; otherwise it is read
/// again. A failed read or a missing object is returned to the callers that shared it and kept
/// for no one else.
pub(crate) struct Recent<K, V> {
    ttl: Duration,
    limit: usize,
    state: Mutex<State<K, V>>,
}

struct State<K, V> {
    generation: u64,
    reads: HashMap<K, (Instant, Read<V>)>,
}

impl<K: Eq + Hash + Clone, V: Clone> Recent<K, V> {
    pub fn new(ttl: Duration, limit: usize) -> Self {
        Self {
            ttl,
            limit,
            state: Mutex::new(State {
                generation: 0,
                reads: HashMap::new(),
            }),
        }
    }

    /// The object `read` returns for `key`. A zero TTL reads every time.
    pub async fn get<F: Future<Output = Result<Option<V>, String>>>(
        &self,
        key: &K,
        read: impl Fn() -> F,
    ) -> Result<Option<V>, String> {
        if self.ttl.is_zero() {
            return read().await;
        }
        let (generation, began, cell) = {
            let mut state = self.state.lock().expect("not poisoned");
            let generation = state.generation;
            match state.reads.get(key) {
                Some((began, cell))
                    if began.elapsed() < self.ttl
                        && matches!(cell.get(), None | Some(Ok(Some(_)))) =>
                {
                    (generation, *began, cell.clone())
                }
                _ => {
                    if state.reads.len() >= self.limit {
                        state
                            .reads
                            .retain(|_, (began, _)| began.elapsed() < self.ttl);
                    }
                    let began = Instant::now();
                    let cell = Arc::new(OnceCell::new());
                    state.reads.insert(key.clone(), (began, cell.clone()));
                    (generation, began, cell)
                }
            }
        };
        let found = cell.get_or_init(&read).await.clone();
        if !matches!(found, Ok(Some(_))) {
            let mut state = self.state.lock().expect("not poisoned");
            if state
                .reads
                .get(key)
                .is_some_and(|(_, kept)| Arc::ptr_eq(kept, &cell))
            {
                state.reads.remove(key);
            }
            return found;
        }
        let current = began.elapsed() < self.ttl
            && self.state.lock().expect("not poisoned").generation == generation;
        if current { found } else { read().await }
    }

    pub fn clear(&self) {
        let mut state = self.state.lock().expect("not poisoned");
        state.generation += 1;
        state.reads.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    async fn counted(
        reads: &AtomicUsize,
        value: Result<Option<u32>, String>,
    ) -> Result<Option<u32>, String> {
        reads.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(10)).await;
        value
    }

    #[tokio::test(start_paused = true)]
    async fn a_value_is_reused_until_its_read_is_older_than_the_ttl() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        assert_eq!(
            recent.get(&"t", || counted(&reads, Ok(Some(1)))).await,
            Ok(Some(1))
        );
        tokio::time::advance(Duration::from_millis(4_970)).await;
        assert_eq!(
            recent.get(&"t", || counted(&reads, Ok(Some(2)))).await,
            Ok(Some(1))
        );
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_millis(30)).await;
        assert_eq!(
            recent.get(&"t", || counted(&reads, Ok(Some(2)))).await,
            Ok(Some(2))
        );
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn callers_share_a_read_in_flight() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        let answers = futures_util::future::join_all(
            (0..8).map(|_| recent.get(&"t", || counted(&reads, Ok(Some(7))))),
        )
        .await;
        assert_eq!(answers, vec![Ok(Some(7)); 8]);
        assert_eq!(reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_read_or_a_missing_object_is_not_kept() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        assert!(
            recent
                .get(&"t", || counted(&reads, Err("down".into())))
                .await
                .is_err()
        );
        assert_eq!(
            recent.get(&"t", || counted(&reads, Ok(None))).await,
            Ok(None)
        );
        assert_eq!(
            recent.get(&"t", || counted(&reads, Ok(Some(3)))).await,
            Ok(Some(3))
        );
        assert_eq!(reads.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_in_flight_across_a_clear_is_read_again() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        let mut joined = std::pin::pin!(recent.get(&"t", || counted(&reads, Ok(Some(1)))));
        assert!(futures_util::poll!(joined.as_mut()).is_pending());
        recent.clear();
        assert_eq!(joined.await, Ok(Some(1)));
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_ends_after_the_ttl_is_read_again() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        let slow = || async {
            let n = reads.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::time::sleep(Duration::from_secs(6)).await;
            Ok(Some(n))
        };
        let joiner = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            recent.get(&"t", slow).await
        };
        let (first, joiner) = tokio::join!(recent.get(&"t", slow), joiner);
        assert_ne!(first, Ok(Some(1)));
        assert_ne!(joiner, Ok(Some(1)));
        assert_eq!(reads.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn clear_and_a_zero_ttl_read_again() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        recent
            .get(&"t", || counted(&reads, Ok(Some(1))))
            .await
            .unwrap();
        recent.clear();
        assert_eq!(
            recent.get(&"t", || counted(&reads, Ok(Some(2)))).await,
            Ok(Some(2))
        );
        let strict = Recent::new(Duration::ZERO, 16);
        strict
            .get(&"t", || counted(&reads, Ok(Some(3))))
            .await
            .unwrap();
        assert_eq!(
            strict.get(&"t", || counted(&reads, Ok(Some(4)))).await,
            Ok(Some(4))
        );
        assert_eq!(reads.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_entries_are_dropped_at_the_limit() {
        let recent = Recent::new(Duration::from_secs(5), 2);
        let reads = AtomicUsize::new(0);
        for key in ["a", "b"] {
            recent
                .get(&key, || counted(&reads, Ok(Some(1))))
                .await
                .unwrap();
        }
        tokio::time::advance(Duration::from_secs(6)).await;
        recent
            .get(&"c", || counted(&reads, Ok(Some(1))))
            .await
            .unwrap();
        assert_eq!(recent.state.lock().unwrap().reads.len(), 1);
    }
}
