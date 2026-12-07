use std::future::Future;

/// A key in object storage, relative to the deployment's bucket and prefix.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectPath(pub String);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ETag(pub String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub bytes: Vec<u8>,
    pub etag: ETag,
}

/// The last bytes of an object, and the length of the whole object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Suffix {
    pub bytes: Vec<u8>,
    pub length: u64,
}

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

/// Fails once `received` bytes of an object written by [`ObjectStore::put_chunks`] pass
/// its `size`.
pub fn check_size(path: &ObjectPath, size: u64, received: usize) -> Result<(), StoreError> {
    if received as u64 > size {
        return Err(size_mismatch(path, size, received as u64));
    }
    Ok(())
}

/// The error of an object written by [`ObjectStore::put_chunks`] whose chunks do not add up
/// to its `size`.
pub fn size_mismatch(path: &ObjectPath, size: u64, received: u64) -> StoreError {
    StoreError::Other(
        format!(
            "{:?} received {received}{} bytes, not the {size} it should have",
            path.0,
            if received > size { " or more" } else { "" }
        )
        .into(),
    )
}

pub trait ObjectStore {
    fn get(&self, path: &ObjectPath) -> impl Future<Output = Result<Object, StoreError>> + Send;

    /// Returns the last `n` bytes of the object at `path`, or all of it when it is shorter,
    /// with the object's length. A store that can read part of an object reads only those bytes;
    /// the default reads the whole object.
    fn get_suffix(
        &self,
        path: &ObjectPath,
        n: u64,
    ) -> impl Future<Output = Result<Suffix, StoreError>> + Send
    where
        Self: Sync,
    {
        async move {
            let mut bytes = self.get(path).await?.bytes;
            let length = u64::try_from(bytes.len()).expect("an object in memory fits in u64");
            let start = usize::try_from(length.saturating_sub(n)).expect("below the length");
            bytes.drain(..start);
            Ok(Suffix { bytes, length })
        }
    }

    /// Writes `bytes` at `path` if `mode` holds and returns the new entity tag.
    /// A failed condition is [`StoreError::PreconditionFailed`] and writes nothing.
    fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> impl Future<Output = Result<ETag, StoreError>> + Send;

    /// Writes the object at `path` from `chunks` in order, replacing any object there. Fails
    /// without changing the object when a chunk fails or the chunks do not add up to `size`
    /// bytes. A store that uploads in parts holds only a few parts in memory; the default
    /// collects the chunks and calls [`ObjectStore::put`].
    fn put_chunks(
        &self,
        path: &ObjectPath,
        size: u64,
        chunks: impl futures_core::Stream<Item = Result<Vec<u8>, StoreError>> + Send,
    ) -> impl Future<Output = Result<(), StoreError>> + Send
    where
        Self: Sync,
    {
        async move {
            let mut chunks = std::pin::pin!(chunks);
            let mut bytes = Vec::with_capacity(usize::try_from(size).unwrap_or(0));
            while let Some(chunk) = std::future::poll_fn(|cx| chunks.as_mut().poll_next(cx)).await {
                bytes.extend_from_slice(&chunk?);
                check_size(path, size, bytes.len())?;
            }
            if bytes.len() as u64 != size {
                return Err(size_mismatch(path, size, bytes.len() as u64));
            }
            self.put(path, bytes, PutMode::Overwrite).await.map(drop)
        }
    }

    /// Lists every object whose key starts with `prefix`, in key order.
    fn list(
        &self,
        prefix: &ObjectPath,
    ) -> impl Future<Output = Result<Vec<ObjectPath>, StoreError>> + Send;

    fn delete(&self, path: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> + Send;
}
