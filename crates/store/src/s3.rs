use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use aws_config::meta::region::RegionProviderChain;
use aws_config::{BehaviorVersion, ConfigLoader, Region};
use aws_credential_types::provider::{ProvideCredentials as _, SharedCredentialsProvider};
use futures_util::TryStreamExt;
use object_store::CredentialProvider;
use object_store::aws::{AmazonS3Builder, AwsCredential};
use object_store::{ObjectStore as _, ObjectStoreExt as _, PutOptions, UpdateVersion};
use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
use tokio::sync::Mutex;

/// An S3 bucket, or a prefix in one, using S3's conditional writes.
///
/// Credentials come from the AWS default chain: environment variables, the shared config and
/// credentials files (`AWS_PROFILE`, role chaining, IAM Identity Center and `aws login`
/// sessions), web identity, and the ECS and EC2 metadata services. Temporary credentials are
/// renewed before they expire, so a long-running process keeps working. The region comes from
/// `AWS_REGION`, `AWS_DEFAULT_REGION` or the profile, else `us-east-1`. Keys are used exactly
/// as given: a path that S3 or the client would re-encode is refused, so a key listed is always
/// the key written. A prefix is made of ASCII letters, digits, `_`, `-` and `.` between
/// slashes, with no segment empty or starting with `.`, so an external stage on
/// [`S3Store::url`] names the same keys.
#[derive(Clone)]
pub struct S3Store {
    bucket: Arc<dyn object_store::ObjectStore>,
    name: String,
    prefix: String,
}

impl S3Store {
    pub async fn new(name: &str, prefix: &str) -> Result<Self, StoreError> {
        Self::configured(
            aws_config::defaults(BehaviorVersion::latest()),
            name,
            prefix,
        )
        .await
    }

    async fn configured(
        loader: ConfigLoader,
        name: &str,
        prefix: &str,
    ) -> Result<Self, StoreError> {
        let region = RegionProviderChain::first_try(
            aws_config::environment::EnvironmentVariableRegionProvider::new(),
        )
        .or_else(aws_config::profile::ProfileFileRegionProvider::new())
        .or_else(Region::from_static("us-east-1"));
        let config = off_runtime(loader.region(region).load())
            .await
            .map_err(|e| StoreError::Other(Box::new(e)))?;
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(name);
        if let Some(region) = config.region() {
            builder = builder.with_region(region.as_ref());
        }
        if let Some(chain) = config.credentials_provider() {
            builder = builder.with_credentials(Arc::new(Renewing::new(chain, TIMING)));
        }
        Self::with_client(Arc::new(builder.build().map_err(convert)?), name, prefix)
    }

    /// The store's root, such as `s3://bucket/prefix/`: each key is stored at this URL
    /// followed by the key.
    pub fn url(&self) -> String {
        format!("s3://{}/{}", self.name, self.prefix)
    }

    /// The store at NAME and PREFIX on BUCKET, such as an in-memory object store.
    pub fn with_client(
        bucket: Arc<dyn object_store::ObjectStore>,
        name: &str,
        prefix: &str,
    ) -> Result<Self, StoreError> {
        let prefix = prefix.trim_matches('/');
        let plain = prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/'))
            && prefix
                .split('/')
                .all(|segment| !segment.is_empty() && !segment.starts_with('.'));
        if !prefix.is_empty() && !plain {
            return Err(StoreError::Other(
                format!(
                    "S3 prefix {prefix:?} may hold only ASCII letters, digits, '_', '-' and '.' \
                     between single slashes, with no segment starting with '.'"
                )
                .into(),
            ));
        }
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

#[derive(Debug, Clone, Copy)]
struct Timing {
    early: Duration,
    timeout: Duration,
    retry_after: Duration,
}

const TIMING: Timing = Timing {
    early: Duration::from_secs(5 * 60),
    timeout: Duration::from_secs(10),
    retry_after: Duration::from_secs(10),
};

#[derive(Debug)]
struct Renewing {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    chain: SharedCredentialsProvider,
    timing: Timing,
    state: std::sync::Mutex<State>,
    refresh: Arc<Mutex<()>>,
}

#[derive(Debug, Default)]
struct State {
    current: Option<(Arc<AwsCredential>, Option<SystemTime>)>,
    failed: Option<(Instant, String)>,
}

impl Renewing {
    fn new(chain: SharedCredentialsProvider, timing: Timing) -> Self {
        Self {
            inner: Arc::new(Inner {
                chain,
                timing,
                state: std::sync::Mutex::default(),
                refresh: Arc::default(),
            }),
        }
    }

    fn refresh_in_background(&self) {
        if self.inner.backing_off().is_some() {
            return;
        }
        let Ok(guard) = Arc::clone(&self.inner.refresh).try_lock_owned() else {
            return;
        };
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            let _guard = guard;
            let _ = inner.fetch().await;
        });
    }
}

impl Inner {
    fn valid(&self) -> Option<(Arc<AwsCredential>, bool)> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (credential, expiry) = state.current.as_ref()?;
        let now = SystemTime::now();
        match expiry {
            None => Some((Arc::clone(credential), false)),
            Some(expiry) if now < *expiry => {
                Some((Arc::clone(credential), now + self.timing.early >= *expiry))
            }
            Some(_) => None,
        }
    }

    fn backing_off(&self) -> Option<String> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (at, message) = state.failed.as_ref()?;
        (at.elapsed() < self.timing.retry_after).then(|| message.clone())
    }

    async fn fetch(&self) -> object_store::Result<Arc<AwsCredential>> {
        let chain = self.chain.clone();
        let timeout = self.timing.timeout;
        let fetched = tokio::time::timeout(
            timeout,
            off_runtime(
                async move { tokio::time::timeout(timeout, chain.provide_credentials()).await },
            ),
        )
        .await;
        let now = SystemTime::now();
        let message = match fetched {
            Ok(Ok(Ok(Ok(fresh)))) if fresh.expiry().is_none_or(|expiry| now < expiry) => {
                let credential = Arc::new(AwsCredential {
                    key_id: fresh.access_key_id().to_owned(),
                    secret_key: fresh.secret_access_key().to_owned(),
                    token: fresh.session_token().map(str::to_owned),
                });
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.current = Some((Arc::clone(&credential), fresh.expiry()));
                state.failed = None;
                return Ok(credential);
            }
            Ok(Ok(Ok(Ok(_)))) => {
                "the provider returned credentials that have already expired".to_owned()
            }
            Ok(Ok(Ok(Err(e)))) => chain_message(&e),
            Ok(Err(e)) => e.to_string(),
            Ok(Ok(Err(_))) | Err(_) => format!("the provider did not answer within {timeout:?}"),
        };
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .failed = Some((Instant::now(), message.clone()));
        Err(unavailable(&message))
    }
}

fn chain_message(e: &dyn std::error::Error) -> String {
    let mut message = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        message = format!("{message}: {cause}");
        source = cause.source();
    }
    message
}

fn unavailable(message: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: format!("AWS credentials are unavailable: {message}").into(),
    }
}

#[async_trait]
impl CredentialProvider for Renewing {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        if let Some((credential, stale)) = self.inner.valid() {
            if stale {
                self.refresh_in_background();
            }
            return Ok(credential);
        }
        let _guard = self.inner.refresh.lock().await;
        if let Some((credential, _)) = self.inner.valid() {
            return Ok(credential);
        }
        if let Some(message) = self.inner.backing_off() {
            return Err(unavailable(&message));
        }
        self.inner.fetch().await
    }
}

/// Runs `work` on a blocking thread: the AWS SDK reads profile, SSO and sign-in files with
/// blocking I/O inside its async providers, which would stall a current-thread runtime.
async fn off_runtime<T: Send + 'static>(
    work: impl Future<Output = T> + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(work)).await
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

    #[test]
    fn a_prefix_outside_the_plain_character_set_is_refused_by_name() {
        for bad in [
            "mirror dev",
            "mirror+dev",
            "mirror/caf\u{e9}",
            "mirror/./dev",
            "mirror/../dev",
            "mirror/.hidden",
            ".mirror/dev",
            "mirror//dev",
            "mirror%20dev",
            "mirror'dev",
            "mirror*",
        ] {
            let Err(e) =
                S3Store::with_client(Arc::new(object_store::memory::InMemory::new()), "b", bad)
            else {
                panic!("{bad:?} was accepted");
            };
            let message = e.to_string();
            assert!(message.contains(&format!("{bad:?}")), "{message}");
        }
        assert_eq!(
            store("/Mirror_1/dev-2.v3/").url(),
            "s3://b/Mirror_1/dev-2.v3/"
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

    async fn mock_s3(issued: Issued) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use std::collections::HashMap;
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let objects = Arc::new(std::sync::Mutex::new(HashMap::<String, Vec<u8>>::new()));
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&requests);
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let issued = Arc::clone(&issued);
                let objects = Arc::clone(&objects);
                let requests = Arc::clone(&counted);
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
                        requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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
        (endpoint, requests)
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
        let store = s3_at(&mock_s3(issued).await.0, Arc::new(fixed));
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
            &mock_s3(Arc::clone(&issued)).await.0,
            Arc::new(Renewing::new(
                chain,
                Timing {
                    early: Duration::from_secs(1),
                    ..TIMING
                },
            )),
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

    #[derive(Debug, Clone, Copy)]
    enum Outcome {
        Lasting(Duration),
        Expired,
        Failure,
    }

    #[derive(Debug)]
    struct Scripted {
        steps: std::sync::Mutex<std::collections::VecDeque<(Duration, Outcome)>>,
        calls: Arc<std::sync::atomic::AtomicUsize>,
        issued: Issued,
    }

    impl aws_credential_types::provider::ProvideCredentials for Scripted {
        fn provide_credentials<'a>(
            &'a self,
        ) -> aws_credential_types::provider::future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let (after, outcome) = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or((Duration::ZERO, Outcome::Failure));
            aws_credential_types::provider::future::ProvideCredentials::new(async move {
                tokio::time::sleep(after).await;
                let expiry = match outcome {
                    Outcome::Lasting(lifetime) => SystemTime::now() + lifetime,
                    Outcome::Expired => SystemTime::now() - Duration::from_secs(1),
                    Outcome::Failure => {
                        return Err(
                            aws_credential_types::provider::error::CredentialsError::provider_error(
                                "scripted failure",
                            ),
                        );
                    }
                };
                let mut issued = self.issued.lock().unwrap();
                let key = format!("KEY{}", issued.len());
                issued.push((key.clone(), Some(expiry)));
                Ok(aws_credential_types::Credentials::new(
                    key,
                    "secret",
                    None,
                    Some(expiry),
                    "test",
                ))
            })
        }
    }

    const SCRIPTED: Timing = Timing {
        early: Duration::from_millis(900),
        timeout: Duration::from_secs(2),
        retry_after: Duration::from_millis(500),
    };

    struct Scenario {
        store: S3Store,
        requests: Arc<std::sync::atomic::AtomicUsize>,
        calls: Arc<std::sync::atomic::AtomicUsize>,
        started: std::time::Instant,
    }

    impl Scenario {
        async fn new(timing: Timing, steps: &[(Duration, Outcome)]) -> Self {
            let issued = Issued::default();
            let calls = Arc::default();
            let chain = SharedCredentialsProvider::new(Scripted {
                steps: std::sync::Mutex::new(steps.iter().copied().collect()),
                calls: Arc::clone(&calls),
                issued: Arc::clone(&issued),
            });
            let (endpoint, requests) = mock_s3(issued).await;
            Self {
                store: s3_at(&endpoint, Arc::new(Renewing::new(chain, timing))),
                requests,
                calls,
                started: std::time::Instant::now(),
            }
        }

        async fn put_at(&self, at: Duration) -> (Result<ETag, StoreError>, Duration) {
            tokio::time::sleep(at.saturating_sub(self.started.elapsed())).await;
            let began = std::time::Instant::now();
            let path = ObjectPath("a".into());
            let put = self.store.put(&path, b"1".to_vec(), PutMode::Overwrite);
            let result = tokio::time::timeout(Duration::from_secs(5), put)
                .await
                .expect("a put waited more than 5 s");
            (result, began.elapsed())
        }

        fn sent(&self) -> usize {
            self.requests.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    #[tokio::test]
    async fn a_refresh_failing_after_expiry_sends_nothing_and_is_retried() {
        let scenario = Scenario::new(
            SCRIPTED,
            &[
                (Duration::ZERO, Outcome::Lasting(ms(1000))),
                (ms(1200), Outcome::Failure),
                (Duration::ZERO, Outcome::Lasting(ms(1000))),
            ],
        )
        .await;
        scenario.put_at(Duration::ZERO).await.0.unwrap();
        scenario.put_at(ms(200)).await.0.unwrap();
        let error = scenario.put_at(ms(1600)).await.0.unwrap_err().to_string();
        assert!(error.contains("scripted failure"), "{error}");
        assert_eq!(scenario.sent(), 2);
        scenario.put_at(ms(2200)).await.0.unwrap();
        assert_eq!((scenario.sent(), scenario.calls()), (3, 3));
    }

    #[tokio::test]
    async fn an_already_expired_replacement_sends_nothing() {
        let scenario = Scenario::new(
            SCRIPTED,
            &[
                (Duration::ZERO, Outcome::Lasting(ms(1000))),
                (ms(1200), Outcome::Expired),
            ],
        )
        .await;
        scenario.put_at(Duration::ZERO).await.0.unwrap();
        scenario.put_at(ms(200)).await.0.unwrap();
        let error = scenario.put_at(ms(1600)).await.0.unwrap_err().to_string();
        assert!(error.contains("already expired"), "{error}");
        assert_eq!(scenario.sent(), 2);
    }

    #[tokio::test]
    async fn a_refresh_that_never_answers_delays_nothing_and_ends_in_an_error() {
        let timeout = ms(300);
        let hang = (Duration::from_secs(3600), Outcome::Lasting(ms(1000)));
        let scenario = Scenario::new(
            Timing {
                timeout,
                ..SCRIPTED
            },
            &[(Duration::ZERO, Outcome::Lasting(ms(1000))), hang, hang],
        )
        .await;
        scenario.put_at(Duration::ZERO).await.0.unwrap();
        let (put, waited) = scenario.put_at(ms(200)).await;
        put.unwrap();
        assert!(waited < ms(150), "{waited:?}");
        let (put, waited) = scenario.put_at(ms(1200)).await;
        let error = put.unwrap_err().to_string();
        assert!(error.contains("did not answer"), "{error}");
        assert!(waited <= timeout + ms(150), "{waited:?}");
        assert_eq!((scenario.sent(), scenario.calls()), (2, 3));
    }

    #[tokio::test]
    async fn concurrent_callers_share_one_failed_refresh_and_back_off() {
        let scenario = Arc::new(
            Scenario::new(
                SCRIPTED,
                &[
                    (Duration::ZERO, Outcome::Lasting(Duration::from_secs(60))),
                    (ms(100), Outcome::Failure),
                ],
            )
            .await,
        );
        scenario.put_at(Duration::ZERO).await.0.unwrap();
        let mut puts = tokio::task::JoinSet::new();
        for round in 0..8 {
            for _ in 0..4 {
                let scenario = Arc::clone(&scenario);
                puts.spawn(async move {
                    scenario.put_at(ms(100 * round)).await.0.unwrap();
                });
            }
        }
        puts.join_all().await;
        assert_eq!(scenario.sent(), 33);
        assert!(scenario.calls() <= 3, "{} provider calls", scenario.calls());
    }

    #[test]
    fn a_profile_file_that_is_slow_to_read_does_not_stall_the_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("config");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let writer = {
            let fifo = fifo.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(800));
                std::fs::write(&fifo, "[default]\nregion = us-west-2\n").unwrap();
            })
        };
        let files = aws_runtime::env_config::file::EnvConfigFiles::builder()
            .with_file(
                aws_runtime::env_config::file::EnvConfigFileKind::Config,
                &fifo,
            )
            .build();
        let loader = aws_config::defaults(BehaviorVersion::latest()).profile_files(files);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let started = std::time::Instant::now();
        let (store, ticked) = runtime.block_on(async {
            tokio::join!(S3Store::configured(loader, "b", "p"), async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                started.elapsed()
            })
        });
        writer.join().unwrap();
        store.unwrap();
        assert!(ticked < Duration::from_millis(400), "{ticked:?}");
    }

    #[tokio::test]
    async fn credentials_without_an_expiry_are_fetched_once() {
        let (chain, issued) = issuer(None);
        let renewing = Renewing::new(chain, TIMING);
        for _ in 0..3 {
            assert_eq!(renewing.get_credential().await.unwrap().key_id, "KEY0");
        }
        assert_eq!(issued.lock().unwrap().len(), 1);
    }
}
