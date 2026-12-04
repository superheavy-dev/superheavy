use std::sync::Arc;

use futures_util::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::{ObjectStore as _, ObjectStoreExt as _, PutOptions, UpdateVersion};
use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};

/// An S3 bucket, or a prefix in one, using S3's conditional writes.
///
/// Credentials and region come from the standard AWS environment variables, web identity or
/// the instance metadata service. Keys are used exactly as given: a path or prefix that S3 or
/// the client would re-encode is refused, so a key listed is always the key written.
#[derive(Clone)]
pub struct S3Store {
    bucket: Arc<dyn object_store::ObjectStore>,
    name: String,
    prefix: String,
}

impl S3Store {
    pub fn new(name: &str, prefix: &str) -> Result<Self, StoreError> {
        let bucket = AmazonS3Builder::from_env()
            .with_bucket_name(name)
            .build()
            .map_err(convert)?;
        Self::with_client(Arc::new(bucket), name, prefix)
    }

    /// The store's root, such as `s3://bucket/prefix/`: each key is stored at this URL
    /// followed by the key.
    pub fn url(&self) -> String {
        format!("s3://{}/{}", self.name, self.prefix)
    }

    fn with_client(
        bucket: Arc<dyn object_store::ObjectStore>,
        name: &str,
        prefix: &str,
    ) -> Result<Self, StoreError> {
        let prefix = prefix.trim_matches('/');
        let prefix = if prefix.is_empty() {
            String::new()
        } else {
            exact(prefix)?;
            format!("{prefix}/")
        };
        Ok(Self {
            bucket,
            name: name.to_owned(),
            prefix,
        })
    }

    fn key(&self, path: &ObjectPath) -> Result<object_store::path::Path, StoreError> {
        exact(&format!("{}{}", self.prefix, path.0))
    }
}

fn exact(key: &str) -> Result<object_store::path::Path, StoreError> {
    let parsed = object_store::path::Path::from(key);
    if parsed.as_ref() != key {
        return Err(StoreError::Other(
            format!(
                "object key {key:?} would be stored as {:?}",
                parsed.as_ref()
            )
            .into(),
        ));
    }
    Ok(parsed)
}

fn convert(e: object_store::Error) -> StoreError {
    StoreError::Other(Box::new(e))
}

impl ObjectStore for S3Store {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        let result = match self.bucket.get(&self.key(path)?).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(StoreError::NotFound(path.clone()));
            }
            Err(e) => return Err(convert(e)),
        };
        let tag =
            result.meta.e_tag.clone().ok_or_else(|| {
                StoreError::Other(format!("no entity tag for {:?}", path.0).into())
            })?;
        let bytes = result.bytes().await.map_err(convert)?;
        Ok(Object {
            bytes: bytes.to_vec(),
            etag: ETag(tag),
        })
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        let mode = match mode {
            PutMode::Create => object_store::PutMode::Create,
            PutMode::Update(tag) => object_store::PutMode::Update(UpdateVersion {
                e_tag: Some(tag.0),
                version: None,
            }),
            PutMode::Overwrite => object_store::PutMode::Overwrite,
        };
        let options = PutOptions {
            mode,
            ..PutOptions::default()
        };
        match self
            .bucket
            .put_opts(&self.key(path)?, bytes.into(), options)
            .await
        {
            Ok(result) => result
                .e_tag
                .map(ETag)
                .ok_or_else(|| StoreError::Other(format!("no entity tag for {:?}", path.0).into())),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Err(StoreError::PreconditionFailed(path.clone())),
            Err(e) => Err(convert(e)),
        }
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        let listed = format!("{}{}", self.prefix, prefix.0);
        let directory = listed.rsplit_once('/').map_or("", |(dir, _)| dir);
        let root = (!directory.is_empty())
            .then(|| exact(directory))
            .transpose()?;
        let mut found: Vec<ObjectPath> = self
            .bucket
            .list(root.as_ref())
            .map_ok(|meta| meta.location.as_ref().to_string())
            .try_collect::<Vec<_>>()
            .await
            .map_err(convert)?
            .into_iter()
            .filter_map(|key| key.strip_prefix(&self.prefix).map(str::to_string))
            .filter(|key| key.starts_with(&prefix.0))
            .map(ObjectPath)
            .collect();
        found.sort();
        Ok(found)
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self.bucket.delete(&self.key(path)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(convert(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use superheavy_core::{Ident, SourceId, TableRef};

    use super::*;

    fn store(prefix: &str) -> S3Store {
        S3Store::with_client(Arc::new(object_store::memory::InMemory::new()), "b", prefix).unwrap()
    }

    #[test]
    fn the_url_is_the_root_every_key_is_stored_under() {
        assert_eq!(store("mirror/dev/").url(), "s3://b/mirror/dev/");
        assert_eq!(store("/mirror").url(), "s3://b/mirror/");
        assert_eq!(store("").url(), "s3://b/");
    }

    #[tokio::test]
    async fn table_keys_round_trip_through_put_list_and_get() {
        let store = store("mirror/dev");
        let table = TableRef {
            source: SourceId("acct".into()),
            path: ["DB", "a/b", "x y%", "ORDERS"]
                .iter()
                .map(|p| Ident((*p).into()))
                .collect(),
        };
        let path = ObjectPath(format!("_superheavy/tables/{}/state.json", table.key()));
        store
            .put(&path, b"1".to_vec(), PutMode::Create)
            .await
            .unwrap();
        let listed = store
            .list(&ObjectPath("_superheavy/tables/".into()))
            .await
            .unwrap();
        assert_eq!(listed, vec![path.clone()]);
        assert_eq!(store.get(&listed[0]).await.unwrap().bytes, b"1".to_vec());
    }

    #[tokio::test]
    async fn keys_the_client_would_re_encode_are_refused() {
        let store = store("");
        for bad in ["a%2Fb", "a//b", "a/", "x\\y"] {
            assert!(
                store
                    .put(&ObjectPath(bad.into()), Vec::new(), PutMode::Overwrite)
                    .await
                    .is_err(),
                "{bad}"
            );
        }
        assert!(
            S3Store::with_client(Arc::new(object_store::memory::InMemory::new()), "b", "p%x")
                .is_err()
        );
    }

    #[tokio::test]
    async fn listing_stays_inside_the_prefix() {
        let backend: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let a = S3Store::with_client(backend.clone(), "b", "a").unwrap();
        let ab = S3Store::with_client(backend, "b", "ab").unwrap();
        a.put(&ObjectPath("x".into()), Vec::new(), PutMode::Overwrite)
            .await
            .unwrap();
        ab.put(&ObjectPath("y".into()), Vec::new(), PutMode::Overwrite)
            .await
            .unwrap();
        assert_eq!(
            a.list(&ObjectPath(String::new())).await.unwrap(),
            vec![ObjectPath("x".into())]
        );
    }
}
