use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;

use sha2::{Digest, Sha256};
use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError, Suffix};

fn etag(bytes: &[u8]) -> ETag {
    ETag(
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect(),
    )
}

fn check(path: &ObjectPath, current: Option<&ETag>, mode: &PutMode) -> Result<(), StoreError> {
    match (mode, current) {
        (PutMode::Overwrite, _) | (PutMode::Create, None) => Ok(()),
        (PutMode::Update(expected), Some(current)) if expected == current => Ok(()),
        _ => Err(StoreError::PreconditionFailed(path.clone())),
    }
}

#[derive(Default)]
pub struct MemoryStore {
    objects: Mutex<BTreeMap<ObjectPath, Vec<u8>>>,
}

impl ObjectStore for MemoryStore {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        let objects = self.objects.lock().expect("lock poisoned");
        let bytes = objects
            .get(path)
            .ok_or_else(|| StoreError::NotFound(path.clone()))?;
        Ok(Object {
            etag: etag(bytes),
            bytes: bytes.clone(),
        })
    }

    async fn get_suffix(&self, path: &ObjectPath, n: u64) -> Result<Suffix, StoreError> {
        let objects = self.objects.lock().expect("lock poisoned");
        let bytes = objects
            .get(path)
            .ok_or_else(|| StoreError::NotFound(path.clone()))?;
        let length = u64::try_from(bytes.len()).expect("an object in memory fits in u64");
        let start = usize::try_from(length.saturating_sub(n)).expect("below the length");
        Ok(Suffix {
            bytes: bytes[start..].to_vec(),
            length,
        })
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        let mut objects = self.objects.lock().expect("lock poisoned");
        check(path, objects.get(path).map(|b| etag(b)).as_ref(), &mode)?;
        let tag = etag(&bytes);
        objects.insert(path.clone(), bytes);
        Ok(tag)
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        let objects = self.objects.lock().expect("lock poisoned");
        Ok(objects
            .keys()
            .filter(|k| k.0.starts_with(&prefix.0))
            .cloned()
            .collect())
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let mut objects = self.objects.lock().expect("lock poisoned");
        objects
            .remove(path)
            .map(drop)
            .ok_or_else(|| StoreError::NotFound(path.clone()))
    }
}

/// Objects as files under one directory, safe for several processes on one host: every write
/// holds an exclusive lock on the directory's lock file and replaces an object's file by renaming
/// a complete file over it, so a read sees a whole object without taking the lock.
#[derive(Clone)]
pub struct DirectoryStore {
    root: PathBuf,
}

impl DirectoryStore {
    pub fn open(root: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(root)?;
        Ok(Self {
            root: root.to_owned(),
        })
    }

    /// The directory each key is stored under, as a path ending in a slash.
    pub fn url(&self) -> String {
        format!("{}/objects/", self.root.display())
    }

    fn file(&self, path: &ObjectPath) -> Result<PathBuf, StoreError> {
        let relative = Path::new(&path.0);
        if path.0.is_empty()
            || !relative
                .components()
                .all(|c| matches!(c, Component::Normal(_)))
        {
            return Err(other(format!(
                "object path {:?} is not a plain relative path",
                path.0
            )));
        }
        Ok(self.root.join("objects").join(relative))
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError> {
    tokio::task::spawn_blocking(f).await.map_err(other)?
}

fn locked<T>(root: &Path, f: impl FnOnce() -> Result<T, StoreError>) -> Result<T, StoreError> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join(".lock"))
        .map_err(other)?;
    lock.lock().map_err(other)?;
    let result = f();
    lock.unlock().map_err(other)?;
    result
}

fn read(file: &Path) -> Result<Option<Vec<u8>>, StoreError> {
    match std::fs::read(file) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(other(e)),
    }
}

fn other(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> StoreError {
    StoreError::Other(e.into())
}

impl ObjectStore for DirectoryStore {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        let file = self.file(path)?;
        let path = path.clone();
        blocking(move || {
            let bytes = read(&file)?.ok_or(StoreError::NotFound(path))?;
            Ok(Object {
                etag: etag(&bytes),
                bytes,
            })
        })
        .await
    }

    async fn get_suffix(&self, path: &ObjectPath, n: u64) -> Result<Suffix, StoreError> {
        let file = self.file(path)?;
        let path = path.clone();
        blocking(move || {
            let mut opened = match File::open(&file) {
                Ok(opened) => opened,
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    return Err(StoreError::NotFound(path));
                }
                Err(e) => return Err(other(e)),
            };
            let length = opened.metadata().map_err(other)?.len();
            let start = length.saturating_sub(n);
            opened.seek(SeekFrom::Start(start)).map_err(other)?;
            let mut bytes = Vec::with_capacity(usize::try_from(length - start).map_err(other)?);
            opened.read_to_end(&mut bytes).map_err(other)?;
            if u64::try_from(bytes.len()).ok() != Some(length - start) {
                return Err(other(format!("{:?} changed while it was read", path.0)));
            }
            Ok(Suffix { bytes, length })
        })
        .await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        let file = self.file(path)?;
        let (root, path) = (self.root.clone(), path.clone());
        blocking(move || {
            locked(&root, || {
                check(&path, read(&file)?.map(|b| etag(&b)).as_ref(), &mode)?;
                let parent = file.parent().expect("object files live under the root");
                std::fs::create_dir_all(parent).map_err(other)?;
                let temporary = parent.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
                let mut out = File::create(&temporary).map_err(other)?;
                out.write_all(&bytes).map_err(other)?;
                out.sync_data().map_err(other)?;
                std::fs::rename(&temporary, &file).map_err(other)?;
                File::open(parent)
                    .and_then(|d| d.sync_all())
                    .map_err(other)?;
                Ok(etag(&bytes))
            })
        })
        .await
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        let base = self.root.join("objects");
        let prefix = prefix.clone();
        blocking(move || {
            let mut found = Vec::new();
            let mut pending = vec![base.clone()];
            while let Some(dir) = pending.pop() {
                let entries = match std::fs::read_dir(&dir) {
                    Ok(entries) => entries,
                    Err(e) if e.kind() == ErrorKind::NotFound => continue,
                    Err(e) => return Err(other(e)),
                };
                for entry in entries {
                    let path = entry.map_err(other)?.path();
                    let name = path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or_default();
                    if name.starts_with('.') {
                        continue;
                    }
                    if path.is_dir() {
                        pending.push(path);
                    } else if let Ok(key) = path.strip_prefix(&base)
                        && let Some(key) = key.to_str()
                        && key.starts_with(&prefix.0)
                    {
                        found.push(ObjectPath(key.to_owned()));
                    }
                }
            }
            found.sort();
            Ok(found)
        })
        .await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let file = self.file(path)?;
        let (root, path) = (self.root.clone(), path.clone());
        blocking(move || {
            locked(&root, || match std::fs::remove_file(&file) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == ErrorKind::NotFound => Err(StoreError::NotFound(path)),
                Err(e) => Err(other(e)),
            })
        })
        .await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    async fn conditional_writes(store: impl ObjectStore) {
        let p = ObjectPath("a/b.json".into());
        let first = store.put(&p, b"1".to_vec(), PutMode::Create).await.unwrap();
        assert!(matches!(
            store.put(&p, b"x".to_vec(), PutMode::Create).await,
            Err(StoreError::PreconditionFailed(_))
        ));
        let second = store
            .put(&p, b"2".to_vec(), PutMode::Update(first.clone()))
            .await
            .unwrap();
        assert!(matches!(
            store.put(&p, b"3".to_vec(), PutMode::Update(first)).await,
            Err(StoreError::PreconditionFailed(_))
        ));
        assert_eq!(
            store.get(&p).await.unwrap(),
            Object {
                bytes: b"2".to_vec(),
                etag: second
            }
        );
        store
            .put(&ObjectPath("a/c".into()), vec![], PutMode::Overwrite)
            .await
            .unwrap();
        store
            .put(&ObjectPath("b".into()), vec![], PutMode::Overwrite)
            .await
            .unwrap();
        assert_eq!(
            store.list(&ObjectPath("a/".into())).await.unwrap(),
            vec![ObjectPath("a/b.json".into()), ObjectPath("a/c".into())]
        );
        store.delete(&p).await.unwrap();
        assert!(matches!(store.get(&p).await, Err(StoreError::NotFound(_))));
        assert!(matches!(
            store.delete(&p).await,
            Err(StoreError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn memory_store_honours_conditions() {
        conditional_writes(MemoryStore::default()).await;
    }

    pub(crate) async fn suffixes(store: impl ObjectStore + Sync) {
        let p = ObjectPath("a/f.parquet".into());
        assert!(matches!(
            store.get_suffix(&p, 4).await,
            Err(StoreError::NotFound(_))
        ));
        store
            .put(&p, b"0123456789".to_vec(), PutMode::Create)
            .await
            .unwrap();
        for (n, bytes) in [
            (0, &b""[..]),
            (1, b"9"),
            (4, b"6789"),
            (10, b"0123456789"),
            (64 << 10, b"0123456789"),
            (u64::MAX, b"0123456789"),
        ] {
            assert_eq!(
                store.get_suffix(&p, n).await.unwrap(),
                Suffix {
                    bytes: bytes.to_vec(),
                    length: 10
                },
                "last {n}"
            );
        }
    }

    #[tokio::test]
    async fn memory_store_returns_an_object_s_last_bytes_and_its_length() {
        suffixes(MemoryStore::default()).await;
    }

    #[tokio::test]
    async fn directory_store_returns_an_object_s_last_bytes_and_its_length() {
        let dir = tempfile::tempdir().unwrap();
        suffixes(DirectoryStore::open(dir.path()).unwrap()).await;
    }

    #[tokio::test]
    async fn directory_store_honours_conditions() {
        let dir = tempfile::tempdir().unwrap();
        conditional_writes(DirectoryStore::open(dir.path()).unwrap()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn directory_store_reads_see_whole_objects_while_a_writer_replaces_them() {
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::open(dir.path()).unwrap();
        let p = ObjectPath("t/state.json".into());
        let versions = [vec![b'a'; 1 << 20], vec![b'b'; 1 << 20]];
        store
            .put(&p, versions[0].clone(), PutMode::Overwrite)
            .await
            .unwrap();
        let writer = {
            let (store, p, versions) = (store.clone(), p.clone(), versions.clone());
            tokio::spawn(async move {
                for i in 0..200 {
                    store
                        .put(&p, versions[i % 2].clone(), PutMode::Overwrite)
                        .await
                        .unwrap();
                }
            })
        };
        let readers: Vec<_> = (0..3)
            .map(|_| {
                let (store, p, versions) = (store.clone(), p.clone(), versions.clone());
                tokio::spawn(async move {
                    for _ in 0..200 {
                        let object = store.get(&p).await.unwrap();
                        assert!(versions.contains(&object.bytes));
                        assert_eq!(object.etag, etag(&object.bytes));
                        assert_eq!(
                            store.list(&ObjectPath("t/".into())).await.unwrap(),
                            std::slice::from_ref(&p)
                        );
                    }
                })
            })
            .collect();
        writer.await.unwrap();
        for reader in readers {
            reader.await.unwrap();
        }
    }

    #[tokio::test]
    async fn directory_store_refuses_escaping_paths() {
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::open(dir.path()).unwrap();
        for bad in ["../x", "/etc/x", "a/../../x", ""] {
            assert!(store.get(&ObjectPath(bad.into())).await.is_err(), "{bad}");
        }
    }
}
