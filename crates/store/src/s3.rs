use futures_util::TryStreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::{ObjectStore as _, ObjectStoreExt as _, PutOptions, UpdateVersion};
use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};

/// An S3 bucket, or a prefix in one, using S3's conditional writes.
///
/// Credentials and region come from the standard AWS environment variables, web identity or
/// the instance metadata service.
pub struct S3Store {
    bucket: AmazonS3,
    prefix: String,
}

impl S3Store {
    pub fn new(bucket: &str, prefix: &str) -> Result<Self, StoreError> {
        let bucket = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()
            .map_err(convert)?;
        let prefix = prefix.trim_matches('/');
        Ok(Self {
            bucket,
            prefix: if prefix.is_empty() {
                String::new()
            } else {
                format!("{prefix}/")
            },
        })
    }

    fn key(&self, path: &ObjectPath) -> object_store::path::Path {
        object_store::path::Path::from(format!("{}{}", self.prefix, path.0))
    }
}

fn convert(e: object_store::Error) -> StoreError {
    StoreError::Other(Box::new(e))
}

impl ObjectStore for S3Store {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        let result = match self.bucket.get(&self.key(path)).await {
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
            .put_opts(&self.key(path), bytes.into(), options)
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
        let listing_prefix = self.key(&ObjectPath(String::new()));
        let mut found: Vec<ObjectPath> = self
            .bucket
            .list(Some(&listing_prefix))
            .map_ok(|meta| meta.location.to_string())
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
        match self.bucket.delete(&self.key(path)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(convert(e)),
        }
    }
}
