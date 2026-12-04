use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use sha2::{Digest, Sha256};
use superheavy_core::{ObjectPath, ObjectStore};

use crate::Error;

const SUFFIX: &str = ".parquet";

/// Whole data files copied to local disk. Data files are never rewritten in place, so a file
/// cached under its object path stays correct for as long as it is kept.
pub(crate) struct FileCache {
    dir: PathBuf,
    budget: u64,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    entries: HashMap<String, Entry>,
    used: u64,
    tick: u64,
}

struct Entry {
    bytes: u64,
    last_used: u64,
    leases: usize,
}

/// A cached file that is not evicted while the lease is held.
pub(crate) struct Lease {
    cache: Arc<FileCache>,
    name: String,
}

impl Lease {
    pub(crate) fn path(&self) -> PathBuf {
        self.cache.dir.join(&self.name)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.cache.state.lock().expect("not poisoned");
        if let Some(entry) = state.entries.get_mut(&self.name) {
            entry.leases -= 1;
        }
        self.cache.evict(&mut state);
    }
}

impl FileCache {
    pub(crate) fn open(dir: PathBuf, budget: u64) -> std::io::Result<Arc<Self>> {
        std::fs::create_dir_all(&dir)?;
        let mut found = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let meta = entry.metadata()?;
            if meta.is_file() && is_cache_name(&name) {
                found.push((meta.modified()?, name, meta.len()));
            } else if meta.is_dir() {
                std::fs::remove_dir_all(entry.path())?;
            } else {
                std::fs::remove_file(entry.path())?;
            }
        }
        found.sort();
        let mut state = State::default();
        for (_, name, bytes) in found {
            state.tick += 1;
            state.used += bytes;
            let last_used = state.tick;
            state.entries.insert(
                name,
                Entry {
                    bytes,
                    last_used,
                    leases: 0,
                },
            );
        }
        let cache = Arc::new(Self {
            dir,
            budget,
            state: Mutex::new(State::default()),
        });
        cache.evict(&mut state);
        *cache.state.lock().expect("not poisoned") = state;
        Ok(cache)
    }

    /// Returns the local copy of the data file at `path`, which holds `bytes` bytes, and
    /// downloads it first if it is not cached.
    pub(crate) async fn fetch<S: ObjectStore>(
        self: &Arc<Self>,
        store: &S,
        path: &ObjectPath,
        bytes: u64,
    ) -> Result<Lease, Error> {
        let name = cache_name(path);
        if self.lease(&name, bytes) {
            return Ok(Lease {
                cache: self.clone(),
                name,
            });
        }
        let object = store.get(path).await?;
        let found = u64::try_from(object.bytes.len()).expect("fits in u64");
        if found != bytes {
            return Err(Error::FileSize {
                path: path.clone(),
                expected: bytes,
                found,
            });
        }
        let partial = self
            .dir
            .join(format!("{name}.{}.partial", uuid::Uuid::new_v4()));
        tokio::fs::write(&partial, &object.bytes).await?;
        tokio::fs::rename(&partial, self.dir.join(&name)).await?;
        let mut state = self.state.lock().expect("not poisoned");
        state.tick += 1;
        let tick = state.tick;
        match state.entries.get_mut(&name) {
            Some(entry) => {
                entry.leases += 1;
                entry.last_used = tick;
            }
            None => {
                state.used += bytes;
                state.entries.insert(
                    name.clone(),
                    Entry {
                        bytes,
                        last_used: tick,
                        leases: 1,
                    },
                );
            }
        }
        self.evict(&mut state);
        Ok(Lease {
            cache: self.clone(),
            name,
        })
    }

    fn lease(&self, name: &str, bytes: u64) -> bool {
        let mut state = self.state.lock().expect("not poisoned");
        state.tick += 1;
        let tick = state.tick;
        let Some(entry) = state.entries.get_mut(name) else {
            return false;
        };
        if entry.bytes == bytes {
            entry.leases += 1;
            entry.last_used = tick;
            return true;
        }
        if entry.leases == 0 {
            let stale = entry.bytes;
            state.entries.remove(name);
            state.used -= stale;
            remove(&self.dir.join(name));
        }
        false
    }

    fn evict(&self, state: &mut State) {
        while state.used > self.budget {
            let Some(name) = state
                .entries
                .iter()
                .filter(|(_, e)| e.leases == 0)
                .min_by_key(|(_, e)| e.last_used)
                .map(|(name, _)| name.clone())
            else {
                break;
            };
            let entry = state.entries.remove(&name).expect("just found");
            state.used -= entry.bytes;
            remove(&self.dir.join(&name));
        }
    }
}

fn remove(path: &Path) {
    let _ = std::fs::remove_file(path);
}

fn cache_name(path: &ObjectPath) -> String {
    let hex: String = Sha256::digest(path.0.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("{hex}{SUFFIX}")
}

fn is_cache_name(name: &str) -> bool {
    name.strip_suffix(SUFFIX)
        .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
}
