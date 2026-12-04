use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

/// The SHA-256 of everything an entry depends on, serialized as JSON.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
pub(crate) struct Key([u8; 32]);

impl Key {
    pub(crate) fn of(parts: &impl Serialize) -> Self {
        let bytes = serde_json::to_vec(parts).expect("cache keys always serialize");
        Self(Sha256::digest(bytes).into())
    }
}

/// A cache that holds at most `max_entries` entries and `max_bytes` bytes, dropping the least
/// recently used first, and forgets an entry `ttl` after it was stored.
pub(crate) struct Bounded<V> {
    inner: Mutex<Inner<V>>,
    max_entries: usize,
    max_bytes: usize,
    ttl: Option<Duration>,
}

struct Inner<V> {
    entries: HashMap<Key, Entry<V>>,
    order: BTreeMap<u64, Key>,
    next: u64,
    bytes: usize,
}

struct Entry<V> {
    value: V,
    used: u64,
    bytes: usize,
    stored: Instant,
    tags: BTreeSet<String>,
}

impl<V: Clone> Bounded<V> {
    pub(crate) fn new(max_entries: usize, max_bytes: usize, ttl: Option<Duration>) -> Self {
        Self {
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                order: BTreeMap::new(),
                next: 0,
                bytes: 0,
            }),
            max_entries,
            max_bytes,
            ttl,
        }
    }

    pub(crate) fn get(&self, key: &Key) -> Option<V> {
        let mut inner = self.inner.lock().expect("not poisoned");
        let expired = {
            let entry = inner.entries.get(key)?;
            self.ttl.is_some_and(|ttl| entry.stored.elapsed() >= ttl)
        };
        if expired {
            inner.remove(key);
            return None;
        }
        let used = inner.next;
        inner.next += 1;
        let entry = inner.entries.get_mut(key).expect("checked above");
        let previous = std::mem::replace(&mut entry.used, used);
        let value = entry.value.clone();
        inner.order.remove(&previous);
        inner.order.insert(used, *key);
        Some(value)
    }

    /// Stores `value`, which holds about `bytes` bytes, under `key`, tagged with `tags` for
    /// [`Bounded::invalidate`]. A value larger than the whole cache is not stored.
    pub(crate) fn insert(&self, key: Key, value: V, bytes: usize, tags: BTreeSet<String>) {
        if bytes > self.max_bytes || self.max_entries == 0 {
            return;
        }
        let mut inner = self.inner.lock().expect("not poisoned");
        inner.remove(&key);
        while inner.entries.len() >= self.max_entries || inner.bytes + bytes > self.max_bytes {
            let (_, oldest) = inner.order.pop_first().expect("a full cache has entries");
            inner.remove(&oldest);
        }
        let used = inner.next;
        inner.next += 1;
        inner.order.insert(used, key);
        inner.bytes += bytes;
        inner.entries.insert(
            key,
            Entry {
                value,
                used,
                bytes,
                stored: Instant::now(),
                tags,
            },
        );
    }

    /// Drops every entry tagged with any of `tags`.
    pub(crate) fn invalidate(&self, tags: &BTreeSet<String>) {
        if tags.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().expect("not poisoned");
        let doomed: Vec<Key> = inner
            .entries
            .iter()
            .filter(|(_, e)| !e.tags.is_disjoint(tags))
            .map(|(k, _)| *k)
            .collect();
        for key in doomed {
            inner.remove(&key);
        }
    }

    pub(crate) fn clear(&self) {
        let mut inner = self.inner.lock().expect("not poisoned");
        inner.entries.clear();
        inner.order.clear();
        inner.bytes = 0;
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.inner.lock().expect("not poisoned").entries.len()
    }
}

impl<V> Inner<V> {
    fn remove(&mut self, key: &Key) {
        if let Some(entry) = self.entries.remove(key) {
            self.order.remove(&entry.used);
            self.bytes -= entry.bytes;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tags(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|n| (*n).to_owned()).collect()
    }

    #[test]
    fn the_least_recently_used_entry_leaves_first() {
        let cache = Bounded::new(2, 1 << 20, None);
        cache.insert(Key::of(&1), "one", 1, tags(&[]));
        cache.insert(Key::of(&2), "two", 1, tags(&[]));
        assert_eq!(cache.get(&Key::of(&1)), Some("one"));
        cache.insert(Key::of(&3), "three", 1, tags(&[]));
        assert_eq!(cache.get(&Key::of(&2)), None);
        assert_eq!(cache.get(&Key::of(&1)), Some("one"));
        assert_eq!(cache.get(&Key::of(&3)), Some("three"));
    }

    #[test]
    fn bytes_bound_the_cache_and_an_oversized_value_is_not_stored() {
        let cache = Bounded::new(100, 10, None);
        cache.insert(Key::of(&1), 1, 6, tags(&[]));
        cache.insert(Key::of(&2), 2, 6, tags(&[]));
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.get(&Key::of(&2)), Some(2));
        cache.insert(Key::of(&3), 3, 11, tags(&[]));
        assert_eq!(cache.get(&Key::of(&3)), None);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn invalidation_drops_every_entry_with_a_tag() {
        let cache = Bounded::new(10, 100, None);
        cache.insert(Key::of(&1), 1, 1, tags(&["A"]));
        cache.insert(Key::of(&2), 2, 1, tags(&["A", "B"]));
        cache.insert(Key::of(&3), 3, 1, tags(&["C"]));
        cache.invalidate(&tags(&["B"]));
        assert_eq!(cache.get(&Key::of(&1)), Some(1));
        assert_eq!(cache.get(&Key::of(&2)), None);
        cache.invalidate(&tags(&["A"]));
        assert_eq!(cache.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn entries_expire_after_their_ttl() {
        let cache = Bounded::new(10, 100, Some(Duration::from_secs(5)));
        cache.insert(Key::of(&1), 1, 1, tags(&[]));
        tokio::time::advance(Duration::from_millis(4_999)).await;
        assert_eq!(cache.get(&Key::of(&1)), Some(1));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(cache.get(&Key::of(&1)), None);
    }
}
