//! Session-map storage for one front door (memory) or several on one host (a shared directory).

use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
use superheavy_store::{DirectoryStore, MemoryStore};

pub enum SessionStore {
    Memory(MemoryStore),
    Directory(DirectoryStore),
}

impl ObjectStore for SessionStore {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        match self {
            Self::Memory(s) => s.get(path).await,
            Self::Directory(s) => s.get(path).await,
        }
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        match self {
            Self::Memory(s) => s.put(path, bytes, mode).await,
            Self::Directory(s) => s.put(path, bytes, mode).await,
        }
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        match self {
            Self::Memory(s) => s.list(prefix).await,
            Self::Directory(s) => s.list(prefix).await,
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self {
            Self::Memory(s) => s.delete(path).await,
            Self::Directory(s) => s.delete(path).await,
        }
    }
}
