use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sha2::{Digest, Sha256};
use superheavy_core::{ObjectPath, ObjectStore};
use tokio::sync::{Semaphore, watch};

use crate::Error;

const SUFFIX: &str = ".parquet";

const MIB: u64 = 1 << 20;
const DOWNLOAD_MIB: u32 = 512;
const HEDGE_BASE: Duration = Duration::from_secs(1);
const HEDGE_BYTES_PER_SEC: u64 = 32 * MIB;
const GET_BASE: Duration = Duration::from_secs(30);
const GET_BYTES_PER_SEC: u64 = 8 * MIB;

/// Whole data files copied to local disk. Data files are never rewritten in place, so a file
/// cached under its object path stays correct for as long as it is kept.
pub(crate) struct FileCache {
    dir: PathBuf,
    budget: u64,
    state: Mutex<State>,
    downloads: Arc<Semaphore>,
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
    /// Whether the file is in place. A lease on an entry that is not yet in place belongs to a
    /// reader downloading it or waiting for another reader's download.
    ready: bool,
    gate: Arc<tokio::sync::Mutex<()>>,
    published: watch::Sender<bool>,
    fetching: Arc<watch::Sender<bool>>,
}

enum Leased {
    Ready,
    Download(Download),
}

struct Download {
    gate: Arc<tokio::sync::Mutex<()>>,
    published: watch::Receiver<bool>,
    fetching: Arc<watch::Sender<bool>>,
}

struct Fetching(Arc<watch::Sender<bool>>);

impl Drop for Fetching {
    fn drop(&mut self) {
        self.0.send_replace(false);
    }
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
            if entry.leases == 0 && !entry.ready {
                let bytes = entry.bytes;
                state.entries.remove(&self.name);
                state.used -= bytes;
            }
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
                    ready: true,
                    gate: Arc::default(),
                    published: watch::Sender::new(true),
                    fetching: Arc::new(watch::Sender::new(false)),
                },
            );
        }
        let cache = Arc::new(Self {
            dir,
            budget,
            state: Mutex::new(State::default()),
            downloads: Arc::new(Semaphore::new(DOWNLOAD_MIB as usize)),
        });
        cache.evict(&mut state);
        *cache.state.lock().expect("not poisoned") = state;
        Ok(cache)
    }

    /// Returns the local copy of the data file at `path`, which holds `bytes` bytes, and
    /// downloads it first if it is not cached. Concurrent readers of a file that is not cached
    /// share one download unless it stalls.
    pub(crate) async fn fetch<S: ObjectStore>(
        self: &Arc<Self>,
        store: &S,
        path: &ObjectPath,
        bytes: u64,
    ) -> Result<Lease, Error> {
        let name = cache_name(path);
        let leased = self.lease(&name, path, bytes)?;
        let lease = Lease {
            cache: self.clone(),
            name,
        };
        let Download {
            gate,
            published,
            fetching,
        } = match leased {
            Leased::Ready => return Ok(lease),
            Leased::Download(download) => download,
        };
        let hedge = HEDGE_BASE + Duration::from_secs(bytes / HEDGE_BYTES_PER_SEC);
        let deadline = GET_BASE + Duration::from_secs(bytes / GET_BYTES_PER_SEC);
        let permits = u32::try_from(bytes.div_ceil(MIB))
            .unwrap_or(u32::MAX)
            .clamp(1, DOWNLOAD_MIB);
        let download = async {
            let mut started = fetching.subscribe();
            let turn = tokio::select! {
                biased;
                turn = gate.lock_owned() => Some(turn),
                () = async {
                    loop {
                        if *started.borrow_and_update() {
                            tokio::select! {
                                biased;
                                changed = started.changed() => {
                                    if changed.is_err() {
                                        std::future::pending::<()>().await;
                                    }
                                }
                                () = tokio::time::sleep(hedge) => return,
                            }
                        } else if started.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => None,
            };
            if *published.borrow() {
                return Ok(None);
            }
            let permit = self
                .downloads
                .clone()
                .acquire_many_owned(permits)
                .await
                .expect("never closed");
            if *published.borrow() {
                return Ok(None);
            }
            let _fetching = turn.is_some().then(|| {
                fetching.send_replace(true);
                Fetching(fetching.clone())
            });
            let object = tokio::time::timeout(deadline, store.get(path))
                .await
                .map_err(|_| Error::GetTimedOut {
                    path: path.clone(),
                    after: deadline,
                })??;
            Ok::<_, Error>(Some((object, permit, turn)))
        };
        let mut waiting = published.clone();
        let downloaded = tokio::select! {
            biased;
            downloaded = download => downloaded,
            Ok(_) = waiting.wait_for(|published| *published) => return Ok(lease),
        };
        let (object, permit, turn) = match downloaded {
            Ok(Some(downloaded)) => downloaded,
            Ok(None) => return Ok(lease),
            Err(_) if *published.borrow() => return Ok(lease),
            Err(e) => return Err(e),
        };
        let found = u64::try_from(object.bytes.len()).expect("fits in u64");
        if found != bytes {
            return Err(Error::FileSize {
                path: path.clone(),
                expected: bytes,
                found,
            });
        }
        let cache = self.clone();
        let name = lease.name.clone();
        tokio::task::spawn_blocking(move || {
            let installed = cache.install(&name, &object.bytes);
            drop((permit, turn));
            installed
        })
        .await
        .map_err(std::io::Error::other)??;
        Ok(lease)
    }

    /// Writes `contents` as the file for `name` and marks its entry in place. It runs to the
    /// end even when the reader that started it is cancelled, so no partial file is left, and
    /// a file whose entry was given up meanwhile is removed again.
    fn install(&self, name: &str, contents: &[u8]) -> std::io::Result<()> {
        let partial = self
            .dir
            .join(format!("{name}.{}.partial", uuid::Uuid::new_v4()));
        let path = self.dir.join(name);
        if let Err(e) =
            std::fs::write(&partial, contents).and_then(|()| std::fs::rename(&partial, &path))
        {
            remove(&partial);
            return Err(e);
        }
        let mut state = self.state.lock().expect("not poisoned");
        state.tick += 1;
        let tick = state.tick;
        match state.entries.get_mut(name) {
            Some(entry) => {
                entry.ready = true;
                entry.published.send_replace(true);
                entry.last_used = tick;
                self.evict(&mut state);
            }
            None => remove(&path),
        }
        Ok(())
    }

    /// Takes a lease on the entry for `name`, creating it if there is none, and says whether
    /// the file is in place or the caller must download it.
    fn lease(&self, name: &str, path: &ObjectPath, bytes: u64) -> Result<Leased, Error> {
        let mut state = self.state.lock().expect("not poisoned");
        state.tick += 1;
        let tick = state.tick;
        if let Some(entry) = state.entries.get_mut(name) {
            if entry.bytes == bytes {
                entry.leases += 1;
                entry.last_used = tick;
                return Ok(if entry.ready {
                    Leased::Ready
                } else {
                    Leased::Download(Download {
                        gate: entry.gate.clone(),
                        published: entry.published.subscribe(),
                        fetching: entry.fetching.clone(),
                    })
                });
            }
            if entry.leases > 0 {
                return Err(Error::FileSize {
                    path: path.clone(),
                    expected: bytes,
                    found: entry.bytes,
                });
            }
            let stale = entry.bytes;
            state.entries.remove(name);
            state.used -= stale;
            remove(&self.dir.join(name));
        }
        state.used += bytes;
        let gate = Arc::<tokio::sync::Mutex<()>>::default();
        let published = watch::Sender::new(false);
        let download = Download {
            gate: gate.clone(),
            published: published.subscribe(),
            fetching: Arc::new(watch::Sender::new(false)),
        };
        state.entries.insert(
            name.to_owned(),
            Entry {
                bytes,
                last_used: tick,
                leases: 1,
                ready: false,
                gate,
                published,
                fetching: download.fetching.clone(),
            },
        );
        Ok(Leased::Download(download))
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
