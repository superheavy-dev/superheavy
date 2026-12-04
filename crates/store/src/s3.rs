use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_config::meta::region::RegionProviderChain;
use aws_config::{BehaviorVersion, Region};
use aws_credential_types::provider::{ProvideCredentials as _, SharedCredentialsProvider};
use futures_util::TryStreamExt;
use object_store::CredentialProvider;
use object_store::aws::{AmazonS3Builder, AwsCredential};
use object_store::{ObjectStore as _, ObjectStoreExt as _, PutOptions, UpdateVersion};
use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
use tokio::sync::Mutex;

const REFRESH_BEFORE_EXPIRY: Duration = Duration::from_secs(5 * 60);

/// An S3 bucket, or a prefix in one, using S3's conditional writes.
///
/// Credentials come from the AWS default chain: environment variables, the shared config and
/// credentials files (`AWS_PROFILE`, role chaining, IAM Identity Center and `aws login`
/// sessions), web identity, and the ECS and EC2 metadata services. Temporary credentials are
/// renewed before they expire, so a long-running process keeps working. The region comes from
/// `AWS_REGION`, `AWS_DEFAULT_REGION` or the profile, else `us-east-1`. Keys are used exactly
/// as given: a path or prefix that S3 or the client would re-encode is refused, so a key listed
/// is always the key written.
#[derive(Clone)]
pub struct S3Store {
    bucket: Arc<dyn object_store::ObjectStore>,
    name: String,
    prefix: String,
}

impl S3Store {
    pub async fn new(name: &str, prefix: &str) -> Result<Self, StoreError> {
        let region = RegionProviderChain::first_try(
            aws_config::environment::EnvironmentVariableRegionProvider::new(),
        )
        .or_else(aws_config::profile::ProfileFileRegionProvider::new())
        .or_else(Region::from_static("us-east-1"));
        let config = aws_config::defaults(BehaviorVersion::latest())
            .region(region)
            .load()
            .await;
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(name);
        if let Some(region) = config.region() {
            builder = builder.with_region(region.as_ref());
        }
        if let Some(chain) = config.credentials_provider() {
            builder =
                builder.with_credentials(Arc::new(Renewing::new(chain, REFRESH_BEFORE_EXPIRY)));
        }
        Self::with_client(Arc::new(builder.build().map_err(convert)?), name, prefix)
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

#[derive(Debug)]
struct Renewing {
    chain: SharedCredentialsProvider,
    early: Duration,
    current: Mutex<Option<(Arc<AwsCredential>, Option<SystemTime>)>>,
}

impl Renewing {
    fn new(chain: SharedCredentialsProvider, early: Duration) -> Self {
        Self {
            chain,
            early,
            current: Mutex::new(None),
        }
    }
}

#[async_trait]
impl CredentialProvider for Renewing {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let mut current = self.current.lock().await;
        let now = SystemTime::now();
        if let Some((credential, expiry)) = &*current
            && expiry.is_none_or(|expiry| now + self.early < expiry)
        {
            return Ok(Arc::clone(credential));
        }
        let fresh = match self.chain.provide_credentials().await {
            Ok(fresh) => fresh,
            Err(e) => {
                return match &*current {
                    Some((credential, Some(expiry))) if now < *expiry => Ok(Arc::clone(credential)),
                    _ => Err(object_store::Error::Generic {
                        store: "S3",
                        source: Box::new(e),
                    }),
                };
            }
        };
        let credential = Arc::new(AwsCredential {
            key_id: fresh.access_key_id().to_owned(),
            secret_key: fresh.secret_access_key().to_owned(),
            token: fresh.session_token().map(str::to_owned),
        });
        *current = Some((Arc::clone(&credential), fresh.expiry()));
        Ok(credential)
    }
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

    type Issued = Arc<std::sync::Mutex<Vec<(String, Option<SystemTime>)>>>;

    #[derive(Debug)]
    struct Issuer {
        lifetime: Option<Duration>,
        issued: Issued,
    }

    impl aws_credential_types::provider::ProvideCredentials for Issuer {
        fn provide_credentials<'a>(
            &'a self,
        ) -> aws_credential_types::provider::future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let mut issued = self.issued.lock().unwrap();
            let key = format!("KEY{}", issued.len());
            let expiry = self.lifetime.map(|lifetime| SystemTime::now() + lifetime);
            issued.push((key.clone(), expiry));
            aws_credential_types::provider::future::ProvideCredentials::ready(Ok(
                aws_credential_types::Credentials::new(key, "secret", None, expiry, "test"),
            ))
        }
    }

    fn issuer(lifetime: Option<Duration>) -> (SharedCredentialsProvider, Issued) {
        let issued = Issued::default();
        let chain = SharedCredentialsProvider::new(Issuer {
            lifetime,
            issued: Arc::clone(&issued),
        });
        (chain, issued)
    }

    async fn mock_s3(issued: Issued) -> String {
        use std::collections::HashMap;
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let objects = Arc::new(std::sync::Mutex::new(HashMap::<String, Vec<u8>>::new()));
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let issued = Arc::clone(&issued);
                let objects = Arc::clone(&objects);
                tokio::spawn(async move {
                    let mut socket = BufReader::new(socket);
                    loop {
                        let mut request = String::new();
                        if socket.read_line(&mut request).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let mut parts = request.split_whitespace();
                        let method = parts.next().unwrap_or_default().to_owned();
                        let path = parts.next().unwrap_or_default().to_owned();
                        let (mut length, mut key) = (0, String::new());
                        loop {
                            let mut line = String::new();
                            socket.read_line(&mut line).await.unwrap();
                            let line = line.trim_end();
                            if line.is_empty() {
                                break;
                            }
                            let (name, value) = line.split_once(':').unwrap();
                            match name.to_ascii_lowercase().as_str() {
                                "content-length" => length = value.trim().parse().unwrap(),
                                "authorization" => {
                                    key = value
                                        .split("Credential=")
                                        .nth(1)
                                        .and_then(|c| c.split('/').next())
                                        .unwrap_or_default()
                                        .to_owned();
                                }
                                _ => {}
                            }
                        }
                        let mut body = vec![0; length];
                        socket.read_exact(&mut body).await.unwrap();
                        let valid = issued.lock().unwrap().iter().any(|(issued, expiry)| {
                            *issued == key && expiry.is_none_or(|e| SystemTime::now() < e)
                        });
                        let (status, headers, body) = if !valid {
                            (
                                "400 Bad Request",
                                String::new(),
                                b"<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>".to_vec(),
                            )
                        } else if method == "PUT" {
                            objects.lock().unwrap().insert(path, body);
                            ("200 OK", "ETag: \"1\"\r\n".to_owned(), Vec::new())
                        } else {
                            match objects.lock().unwrap().get(&path) {
                                Some(object) => (
                                    "200 OK",
                                    "ETag: \"1\"\r\nLast-Modified: Fri, 04 Dec 2026 00:00:00 GMT\r\n"
                                        .to_owned(),
                                    object.clone(),
                                ),
                                None => (
                                    "404 Not Found",
                                    String::new(),
                                    b"<Error><Code>NoSuchKey</Code></Error>".to_vec(),
                                ),
                            }
                        };
                        let head = format!(
                            "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\n\r\n",
                            body.len()
                        );
                        let socket = socket.get_mut();
                        socket.write_all(head.as_bytes()).await.unwrap();
                        socket.write_all(&body).await.unwrap();
                    }
                });
            }
        });
        endpoint
    }

    fn s3_at(endpoint: &str, credentials: object_store::aws::AwsCredentialProvider) -> S3Store {
        let client = AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_region("us-east-1")
            .with_bucket_name("b")
            .with_credentials(credentials)
            .build()
            .unwrap();
        S3Store::with_client(Arc::new(client), "b", "mirror").unwrap()
    }

    #[tokio::test]
    async fn the_mock_rejects_a_credential_once_it_expires() {
        let (chain, issued) = issuer(Some(Duration::from_secs(1)));
        let first = chain.provide_credentials().await.unwrap();
        let fixed = object_store::StaticCredentialProvider::new(AwsCredential {
            key_id: first.access_key_id().to_owned(),
            secret_key: first.secret_access_key().to_owned(),
            token: None,
        });
        let store = s3_at(&mock_s3(issued).await, Arc::new(fixed));
        let path = ObjectPath("a".into());
        store
            .put(&path, b"1".to_vec(), PutMode::Overwrite)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let error = store
            .put(&path, b"2".to_vec(), PutMode::Overwrite)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("ExpiredToken"), "{error}");
    }

    #[tokio::test]
    async fn calls_keep_succeeding_across_credential_expiries() {
        let lifetime = Duration::from_secs(2);
        let (chain, issued) = issuer(Some(lifetime));
        let store = s3_at(
            &mock_s3(Arc::clone(&issued)).await,
            Arc::new(Renewing::new(chain, Duration::from_secs(1))),
        );
        let started = std::time::Instant::now();
        let mut calls = 0_u8;
        while started.elapsed() < lifetime * 5 / 2 {
            let path = ObjectPath(format!("k{calls}"));
            store
                .put(&path, vec![calls], PutMode::Overwrite)
                .await
                .unwrap();
            assert_eq!(store.get(&path).await.unwrap().bytes, vec![calls]);
            calls += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let issued = issued.lock().unwrap().len();
        assert!(
            issued >= 3,
            "{issued} credentials issued over {calls} rounds"
        );
        assert!(
            issued * 4 < usize::from(calls),
            "{issued} credentials issued over {calls} rounds"
        );
    }

    #[tokio::test]
    async fn credentials_without_an_expiry_are_fetched_once() {
        let (chain, issued) = issuer(None);
        let renewing = Renewing::new(chain, REFRESH_BEFORE_EXPIRY);
        for _ in 0..3 {
            assert_eq!(renewing.get_credential().await.unwrap().key_id, "KEY0");
        }
        assert_eq!(issued.lock().unwrap().len(), 1);
    }
}
