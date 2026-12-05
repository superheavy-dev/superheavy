use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::OnceCell;
use tokio::time::Instant;

type Read<V> = Arc<OnceCell<Result<V, String>>>;

/// Values read from the object store, each reused until `ttl` after its read began. Callers that
/// ask for a key while its read is in flight share that read. A failed read is returned to the
/// callers that shared it and kept for no one else.
pub(crate) struct Recent<K, V> {
    ttl: Duration,
    limit: usize,
    reads: Mutex<HashMap<K, (Instant, Read<V>)>>,
}

impl<K: Eq + Hash + Clone, V: Clone> Recent<K, V> {
    pub fn new(ttl: Duration, limit: usize) -> Self {
        Self {
            ttl,
            limit,
            reads: Mutex::new(HashMap::new()),
        }
    }

    /// The value `read` returns for `key`, from a read that began less than the TTL ago. A zero
    /// TTL reads every time.
    pub async fn get<F: Future<Output = Result<V, String>>>(
        &self,
        key: &K,
        read: impl FnOnce() -> F,
    ) -> Result<V, String> {
        if self.ttl.is_zero() {
            return read().await;
        }
        let cell = {
            let mut reads = self.reads.lock().expect("not poisoned");
            match reads.get(key) {
                Some((began, cell))
                    if began.elapsed() < self.ttl && !matches!(cell.get(), Some(Err(_))) =>
                {
                    cell.clone()
                }
                _ => {
                    if reads.len() >= self.limit {
                        reads.retain(|_, (began, _)| began.elapsed() < self.ttl);
                    }
                    let cell = Arc::new(OnceCell::new());
                    reads.insert(key.clone(), (Instant::now(), cell.clone()));
                    cell
                }
            }
        };
        cell.get_or_init(read).await.clone()
    }

    pub fn clear(&self) {
        self.reads.lock().expect("not poisoned").clear();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    async fn counted(reads: &AtomicUsize, value: Result<u32, String>) -> Result<u32, String> {
        reads.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(10)).await;
        value
    }

    #[tokio::test(start_paused = true)]
    async fn a_value_is_reused_until_its_read_is_older_than_the_ttl() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        assert_eq!(recent.get(&"t", || counted(&reads, Ok(1))).await, Ok(1));
        tokio::time::advance(Duration::from_millis(4_980)).await;
        assert_eq!(recent.get(&"t", || counted(&reads, Ok(2))).await, Ok(1));
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_millis(20)).await;
        assert_eq!(recent.get(&"t", || counted(&reads, Ok(2))).await, Ok(2));
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn callers_share_a_read_in_flight() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        let answers = futures_util::future::join_all(
            (0..8).map(|_| recent.get(&"t", || counted(&reads, Ok(7)))),
        )
        .await;
        assert_eq!(answers, vec![Ok(7); 8]);
        assert_eq!(reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_read_is_not_kept() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        assert!(
            recent
                .get(&"t", || counted(&reads, Err("down".into())))
                .await
                .is_err()
        );
        assert_eq!(recent.get(&"t", || counted(&reads, Ok(3))).await, Ok(3));
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn clear_and_a_zero_ttl_read_again() {
        let recent = Recent::new(Duration::from_secs(5), 16);
        let reads = AtomicUsize::new(0);
        recent.get(&"t", || counted(&reads, Ok(1))).await.unwrap();
        recent.clear();
        assert_eq!(recent.get(&"t", || counted(&reads, Ok(2))).await, Ok(2));
        let strict = Recent::new(Duration::ZERO, 16);
        strict.get(&"t", || counted(&reads, Ok(3))).await.unwrap();
        assert_eq!(strict.get(&"t", || counted(&reads, Ok(4))).await, Ok(4));
        assert_eq!(reads.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_entries_are_dropped_at_the_limit() {
        let recent = Recent::new(Duration::from_secs(5), 2);
        let reads = AtomicUsize::new(0);
        for key in ["a", "b"] {
            recent.get(&key, || counted(&reads, Ok(1))).await.unwrap();
        }
        tokio::time::advance(Duration::from_secs(6)).await;
        recent.get(&"c", || counted(&reads, Ok(1))).await.unwrap();
        assert_eq!(recent.reads.lock().unwrap().len(), 1);
    }
}
