use std::future::Future;

/// A key in object storage, relative to the deployment's bucket and prefix.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectPath(pub String);

/// The store's entity tag for one version of an object.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ETag(pub String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub bytes: Vec<u8>,
    pub etag: ETag,
}

/// The condition a write must meet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutMode {
    /// Write only if no object exists at the path.
    Create,
    /// Write only if the object's current entity tag equals this one.
    Update(ETag),
    /// Write unconditionally.
    Overwrite,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("object not found: {0:?}")]
    NotFound(ObjectPath),
    #[error("write condition failed: {0:?}")]
    PreconditionFailed(ObjectPath),
    #[error(transparent)]
    Other(Box<dyn std::error::Error + Send + Sync>),
}

/// Object storage with conditional writes, the only shared state Superheavy keeps.
pub trait ObjectStore {
    fn get(&self, path: &ObjectPath) -> impl Future<Output = Result<Object, StoreError>> + Send;

    /// Writes `bytes` at `path` if `mode` holds and returns the new entity tag.
    /// A failed condition is [`StoreError::PreconditionFailed`] and writes nothing.
    fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> impl Future<Output = Result<ETag, StoreError>> + Send;

    /// Lists every object whose key starts with `prefix`, in key order.
    fn list(
        &self,
        prefix: &ObjectPath,
    ) -> impl Future<Output = Result<Vec<ObjectPath>, StoreError>> + Send;

    fn delete(&self, path: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> + Send;
}
