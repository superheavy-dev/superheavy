use std::path::{Component, Path, PathBuf};

use sha2::{Digest, Sha256};
use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
use tokio::sync::Mutex;

/// An object store in a local directory, for a single process.
///
/// Writes go to a temporary file that is renamed into place, so a reader never sees a partial
/// object. Conditional writes are checked and applied under one lock, so they are atomic among
/// the users of this value. The entity tag is the SHA-256 of the content.
pub struct LocalStore {
    root: PathBuf,
    writes: Mutex<()>,
}

impl LocalStore {
    pub fn open(root: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(root)?;
        Ok(Self {
            root: root.canonicalize()?,
            writes: Mutex::new(()),
        })
    }

    fn file(&self, path: &ObjectPath) -> Result<PathBuf, StoreError> {
        let relative = Path::new(&path.0);
        let valid = !path.0.is_empty()
            && !path.0.ends_with('/')
            && relative
                .components()
                .all(|c| matches!(c, Component::Normal(part) if !part.to_string_lossy().starts_with(".tmp-")));
        if !valid {
            return Err(StoreError::Other(
                format!("invalid object path {:?}", path.0).into(),
            ));
        }
        Ok(self.root.join(relative))
    }
}

fn etag(bytes: &[u8]) -> ETag {
    ETag(
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect(),
    )
}

fn other(e: std::io::Error) -> StoreError {
    StoreError::Other(Box::new(e))
}

async fn read(file: &Path) -> Result<Option<Vec<u8>>, StoreError> {
    match tokio::fs::read(file).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(other(e)),
    }
}

impl ObjectStore for LocalStore {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        let bytes = read(&self.file(path)?)
            .await?
            .ok_or_else(|| StoreError::NotFound(path.clone()))?;
        Ok(Object {
            etag: etag(&bytes),
            bytes,
        })
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        let file = self.file(path)?;
        let parent = file.parent().expect("object paths are below the root");
        tokio::fs::create_dir_all(parent).await.map_err(other)?;
        let _guard = self.writes.lock().await;
        let current = read(&file).await?;
        let allowed = match (&mode, &current) {
            (PutMode::Create, existing) => existing.is_none(),
            (PutMode::Update(expected), Some(existing)) => etag(existing) == *expected,
            (PutMode::Update(_), None) => false,
            (PutMode::Overwrite, _) => true,
        };
        if !allowed {
            return Err(StoreError::PreconditionFailed(path.clone()));
        }
        let tag = etag(&bytes);
        let temp = parent.join(format!(".tmp-{}", tag.0));
        tokio::fs::write(&temp, &bytes).await.map_err(other)?;
        tokio::fs::File::open(&temp)
            .await
            .map_err(other)?
            .sync_all()
            .await
            .map_err(other)?;
        tokio::fs::rename(&temp, &file).await.map_err(other)?;
        Ok(tag)
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        let mut found = Vec::new();
        let mut pending = vec![self.root.clone()];
        while let Some(dir) = pending.pop() {
            let mut entries = match tokio::fs::read_dir(&dir).await {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(other(e)),
            };
            while let Some(entry) = entries.next_entry().await.map_err(other)? {
                let path = entry.path();
                let name = entry.file_name();
                if name.to_string_lossy().starts_with(".tmp-") {
                    continue;
                }
                if entry.file_type().await.map_err(other)?.is_dir() {
                    pending.push(path);
                    continue;
                }
                let key = path
                    .strip_prefix(&self.root)
                    .expect("listed below the root")
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                if key.starts_with(&prefix.0) {
                    found.push(ObjectPath(key));
                }
            }
        }
        found.sort();
        Ok(found)
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match tokio::fs::remove_file(self.file(path)?).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(other(e)),
        }
    }
}
