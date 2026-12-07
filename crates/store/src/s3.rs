use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use aws_config::environment::EnvironmentVariableCredentialsProvider;
use aws_config::meta::credentials::CredentialsProviderChain;
use aws_config::meta::region::RegionProviderChain;
use aws_config::profile::ProfileFileCredentialsProvider;
use aws_config::provider_config::ProviderConfig;
use aws_config::{BehaviorVersion, ConfigLoader, Region};
use aws_credential_types::Credentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider, future};
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use futures_util::StreamExt as _;
use futures_util::TryStreamExt;
use object_store::CredentialProvider;
use object_store::WriteMultipart;
use object_store::aws::{AmazonS3Builder, AwsCredential};
use object_store::{
    GetOptions, GetRange, ObjectStore as _, ObjectStoreExt as _, PutOptions, UpdateVersion,
};
use superheavy_core::{
    ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError, Suffix, check_size, size_mismatch,
};

const PART_SIZE: usize = 8 * 1024 * 1024;
const PARTS_IN_FLIGHT: usize = 2;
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
        let process = off_runtime(credential_process(
            EnvConfigFiles::builder()
                .include_default_config_file(true)
                .include_default_credentials_file(true),
            aws_types::os_shim_internal::Env::real(),
        ))
        .await
        .map_err(|e| StoreError::Other(Box::new(e)))?;
        Self::configured(
            aws_config::defaults(BehaviorVersion::latest()),
            process,
            name,
            prefix,
        )
        .await
    }

    async fn configured(
        loader: ConfigLoader,
        process: Option<Process>,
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
            let environment = CredentialsProviderChain::first_try(
                "Environment",
                EnvironmentVariableCredentialsProvider::new(),
            );
            let chain = match process {
                Some(Process::Direct(command)) => SharedCredentialsProvider::new(
                    environment.or_else("CredentialProcess", CredentialProcess(command)),
                ),
                Some(Process::Source {
                    profile,
                    files,
                    command,
                }) => {
                    let mut provider_config = ProviderConfig::default()
                        .with_region(config.region().cloned())
                        .with_use_fips(config.use_fips())
                        .with_use_dual_stack(config.use_dual_stack())
                        .with_behavior_version(config.behavior_version());
                    if let Some(retry) = config.retry_config() {
                        provider_config = provider_config.with_retry_config(retry.clone());
                    }
                    if let Some(timeout) = config.timeout_config() {
                        provider_config = provider_config.with_timeout_config(timeout.clone());
                    }
                    let roles = assumed(&provider_config, profile, files, command);
                    SharedCredentialsProvider::new(OffRuntime(SharedCredentialsProvider::new(
                        environment.or_else("Profile", roles),
                    )))
                }
                None => SharedCredentialsProvider::new(OffRuntime(chain)),
            };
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
        let timeout = self.timing.timeout;
        let fetched = tokio::time::timeout(timeout, self.chain.provide_credentials()).await;
        let now = SystemTime::now();
        let message = match fetched {
            Ok(Ok(fresh)) if fresh.expiry().is_none_or(|expiry| now < expiry) => {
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
            Ok(Ok(_)) => "the provider returned credentials that have already expired".to_owned(),
            Ok(Err(e)) => chain_message(&e),
            Err(_) => format!("the provider did not answer within {timeout:?}"),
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

static AWS_RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("aws-credentials")
        .enable_all()
        .build()
        .expect("the AWS credentials runtime starts")
});

async fn off_runtime<T: Send + 'static>(
    work: impl Future<Output = T> + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);
    impl<T> Drop for AbortOnDrop<T> {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let mut task = AbortOnDrop(AWS_RUNTIME.spawn(work));
    (&mut task.0).await
}

#[derive(Debug)]
struct OffRuntime(SharedCredentialsProvider);

impl ProvideCredentials for OffRuntime {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let chain = self.0.clone();
        future::ProvideCredentials::new(Helpers::owning(|helpers| async move {
            off_runtime(HELPERS.scope(helpers, async move { chain.provide_credentials().await }))
                .await
                .map_err(CredentialsError::provider_error)?
        }))
    }
}

enum Process {
    Direct(String),
    Source {
        profile: String,
        files: EnvConfigFiles,
        command: String,
    },
}

const MANAGED_SOURCE: &str = "SuperheavyCredentialProcess";

fn assumed(
    provider_config: &ProviderConfig,
    profile: String,
    files: EnvConfigFiles,
    command: String,
) -> ProfileFileCredentialsProvider {
    ProfileFileCredentialsProvider::builder()
        .configure(provider_config)
        .profile_files(files)
        .profile_name(profile)
        .with_custom_provider(MANAGED_SOURCE, CredentialProcess(command))
        .build()
}

async fn credential_process(
    files: aws_runtime::env_config::file::Builder,
    env: aws_types::os_shim_internal::Env,
) -> Option<Process> {
    let fs = aws_types::os_shim_internal::Fs::real();
    let profiles = aws_config::profile::load(&fs, &env, &files.clone().build(), None)
        .await
        .ok()?;
    let mut name = profiles.selected_profile();
    let mut visited = Vec::new();
    let mut assumer = None;
    let base = loop {
        let profile = profiles.get_profile(name)?;
        if visited.contains(&name) {
            return None;
        }
        visited.push(name);
        if visited.len() > 1
            && profile.get("aws_access_key_id").is_some()
            && profile.get("aws_secret_access_key").is_some()
        {
            return None;
        }
        if profile.get("role_arn").is_none() || profile.get("web_identity_token_file").is_some() {
            break profile;
        }
        let (Some(source), None) = (
            profile.get("source_profile"),
            profile.get("credential_source"),
        ) else {
            return None;
        };
        assumer = Some(name);
        if source == name {
            break profile;
        }
        name = source;
    };
    let preceding = [
        "credential_source",
        "web_identity_token_file",
        "sso_account_id",
        "sso_region",
        "sso_role_name",
        "sso_start_url",
        "sso_session",
        "login_session",
    ];
    if preceding.iter().any(|key| base.get(key).is_some()) {
        return None;
    }
    let command = base.get("credential_process")?.to_owned();
    let Some(assumer) = assumer else {
        return Some(Process::Direct(command));
    };
    let source = (0..)
        .map(|n| format!("superheavy-credential-process-{n}"))
        .find(|name| profiles.get_profile(name).is_none())?;
    let files = files
        .with_contents(
            EnvConfigFileKind::Credentials,
            format!(
                "[{assumer}]\nsource_profile = {source}\n[{source}]\ncredential_source = {MANAGED_SOURCE}\n"
            ),
        )
        .build();
    let rerouted = aws_config::profile::load(&fs, &env, &files, None)
        .await
        .ok()?;
    let replaced = rerouted.get_profile(assumer)?.get("source_profile") == Some(source.as_str())
        && rerouted.get_profile(&source)?.get("credential_source") == Some(MANAGED_SOURCE);
    replaced.then(|| Process::Source {
        profile: profiles.selected_profile().to_owned(),
        files,
        command,
    })
}

tokio::task_local! {
    static HELPERS: Arc<Helpers>;
}

#[derive(Debug, Default)]
struct Helpers(std::sync::Mutex<Started>);

#[derive(Debug, Default)]
struct Started {
    ended: bool,
    leaders: Vec<std::process::Child>,
}

impl Helpers {
    fn started(&self) -> std::sync::MutexGuard<'_, Started> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn owning<T, F: Future<Output = T>>(work: impl FnOnce(Arc<Helpers>) -> F) -> T {
        struct Owner(Arc<Helpers>);
        impl Drop for Owner {
            fn drop(&mut self) {
                self.0.end(true);
            }
        }
        let owner = Owner(Arc::default());
        let done = work(Arc::clone(&owner.0)).await;
        owner.0.end(false);
        done
    }

    fn spawn(
        &self,
        command: &str,
    ) -> Result<(u32, std::process::ChildStdout, std::process::ChildStderr), String> {
        use std::os::unix::process::CommandExt as _;
        let mut started = self.started();
        if started.ended {
            return Err("credential_process was not started: its fetch has ended".to_owned());
        }
        let mut child = std::process::Command::new("sh")
            .args(["-c", command])
            .process_group(0)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| format!("credential_process could not start: {e}"))?;
        let pipes = child.stdout.take().zip(child.stderr.take());
        let id = child.id();
        started.leaders.push(child);
        pipes
            .map(|(stdout, stderr)| (id, stdout, stderr))
            .ok_or_else(|| "credential_process has no output pipes".to_owned())
    }

    fn end(&self, kill: bool) {
        let mut started = self.started();
        started.ended = true;
        for mut leader in std::mem::take(&mut started.leaders) {
            if let Ok(status) = exited(leader.id())
                && (kill || status.is_none())
                && let Some(pid) = i32::try_from(leader.id())
                    .ok()
                    .and_then(rustix::process::Pid::from_raw)
            {
                let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
                let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
            }
            let _ = leader.wait();
        }
    }
}

fn keep_exited_children_waitable() -> std::io::Result<()> {
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child()).map(drop)
}

fn exited(id: u32) -> std::io::Result<Option<rustix::process::WaitIdStatus>> {
    use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};
    let pid = i32::try_from(id)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or_else(|| std::io::Error::other(format!("no process {id}")))?;
    Ok(waitid(
        WaitId::Pid(pid),
        WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
    )?)
}

#[derive(Debug)]
struct CredentialProcess(String);

impl CredentialProcess {
    async fn run(&self, helpers: &Helpers) -> Result<Credentials, String> {
        use tokio::io::AsyncReadExt as _;
        keep_exited_children_waitable()
            .map_err(|e| format!("credential_process was not started: {e}"))?;
        let (id, stdout, stderr) = helpers.spawn(&self.0)?;
        let read = |pipe: std::os::fd::OwnedFd| async move {
            let mut output = Vec::new();
            tokio::net::unix::pipe::Receiver::from_owned_fd(pipe)?
                .read_to_end(&mut output)
                .await?;
            Ok::<_, std::io::Error>(output)
        };
        let (stdout, stderr) = tokio::try_join!(read(stdout.into()), read(stderr.into()))
            .map_err(|e| format!("credential_process could not be read: {e}"))?;
        let mut pause = Duration::from_millis(1);
        let status = loop {
            if let Some(status) =
                exited(id).map_err(|e| format!("credential_process could not be waited on: {e}"))?
            {
                break status;
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(100));
        };
        if status.exit_status() != Some(0) || !status.exited() {
            let how = match (status.exit_status(), status.terminating_signal()) {
                (Some(code), _) if status.exited() => format!("exit status: {code}"),
                (_, Some(signal)) => format!("signal: {signal}"),
                _ => format!("{status:?}"),
            };
            return Err(format!(
                "credential_process failed with {how}: {}",
                String::from_utf8_lossy(&stderr).trim()
            ));
        }
        process_credentials(&stdout)
    }
}

impl ProvideCredentials for CredentialProcess {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(async move {
            match HELPERS.try_with(Arc::clone) {
                Ok(helpers) => self.run(&helpers).await,
                Err(_) => Helpers::owning(|helpers| async move { self.run(&helpers).await }).await,
            }
            .map_err(CredentialsError::provider_error)
        })
    }
}

struct Printed(Vec<(String, serde_json::Value)>);

impl<'de> serde::Deserialize<'de> for Printed {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Entries;
        impl<'de> serde::de::Visitor<'de> for Entries {
            type Value = Printed;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Printed, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    entries.push(entry);
                }
                Ok(Printed(entries))
            }
        }
        deserializer.deserialize_map(Entries)
    }
}

impl Printed {
    fn get(&self, name: &str) -> Option<&serde_json::Value> {
        self.0
            .iter()
            .rev()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    }

    fn text(&self, name: &str) -> Option<String> {
        self.get(name)?.as_str().map(str::to_owned)
    }
}

fn process_credentials(stdout: &[u8]) -> Result<Credentials, String> {
    let printed: Printed = serde_json::from_slice(stdout)
        .map_err(|e| format!("credential_process did not print a JSON object: {e}"))?;
    if printed.get("Version").and_then(serde_json::Value::as_f64) != Some(1.0) {
        return Err("credential_process must print \"Version\": 1".to_owned());
    }
    let required = |name: &str| {
        printed
            .text(name)
            .ok_or_else(|| format!("credential_process printed no {name}"))
    };
    let expiry = printed
        .text("Expiration")
        .map(|at| {
            time::OffsetDateTime::parse(&at, &time::format_description::well_known::Rfc3339)
                .map(SystemTime::from)
                .map_err(|_| {
                    format!("credential_process printed an Expiration {at:?} that is not an RFC 3339 time")
                })
        })
        .transpose()?;
    Ok(Credentials::new(
        required("AccessKeyId")?,
        required("SecretAccessKey")?,
        printed.text("SessionToken"),
        expiry,
        "CredentialProcess",
    ))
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

    async fn get_suffix(&self, path: &ObjectPath, n: u64) -> Result<Suffix, StoreError> {
        let key = self.key(path)?;
        let missing = |e| match e {
            object_store::Error::NotFound { .. } => StoreError::NotFound(path.clone()),
            e => convert(e),
        };
        if n == 0 {
            let meta = self.bucket.head(&key).await.map_err(missing)?;
            return Ok(Suffix {
                bytes: Vec::new(),
                length: meta.size,
            });
        }
        let options = GetOptions::new().with_range(Some(GetRange::Suffix(n)));
        let result = match self.bucket.get_opts(&key, options).await {
            Ok(result) => result,
            Err(e @ object_store::Error::NotFound { .. }) => return Err(missing(e)),
            Err(e) => {
                return match self.bucket.head(&key).await {
                    Ok(meta) if meta.size == 0 => Ok(Suffix {
                        bytes: Vec::new(),
                        length: 0,
                    }),
                    _ => Err(convert(e)),
                };
            }
        };
        let length = result.meta.size;
        let expected = length.saturating_sub(n)..length;
        if result.range != expected {
            return Err(StoreError::Other(
                format!(
                    "{:?} returned bytes {:?} of {length}, not {expected:?}",
                    path.0, result.range
                )
                .into(),
            ));
        }
        let bytes = result.bytes().await.map_err(convert)?;
        if u64::try_from(bytes.len()).ok() != Some(expected.end - expected.start) {
            return Err(StoreError::Other(
                format!(
                    "{:?} returned {} bytes for {expected:?}",
                    path.0,
                    bytes.len()
                )
                .into(),
            ));
        }
        Ok(Suffix {
            bytes: bytes.to_vec(),
            length,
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

    async fn put_chunks(
        &self,
        path: &ObjectPath,
        size: u64,
        chunks: impl futures_util::Stream<Item = Result<Vec<u8>, StoreError>> + Send,
    ) -> Result<(), StoreError> {
        let key = self.key(path)?;
        let mut chunks = std::pin::pin!(chunks);
        if size < PART_SIZE as u64 {
            let mut bytes = Vec::with_capacity(PART_SIZE.min(size as usize));
            while let Some(chunk) = chunks.next().await {
                bytes.extend_from_slice(&chunk?);
                check_size(path, size, bytes.len())?;
            }
            if bytes.len() as u64 != size {
                return Err(size_mismatch(path, size, bytes.len() as u64));
            }
            return self
                .bucket
                .put(&key, bytes.into())
                .await
                .map(drop)
                .map_err(convert);
        }
        let mut upload = WriteMultipart::new_with_chunk_size(
            self.bucket.put_multipart(&key).await.map_err(convert)?,
            PART_SIZE,
        );
        let mut received = 0usize;
        let written = async {
            while let Some(chunk) = chunks.next().await {
                let chunk = chunk?;
                received += chunk.len();
                check_size(path, size, received)?;
                upload
                    .wait_for_capacity(PARTS_IN_FLIGHT)
                    .await
                    .map_err(convert)?;
                upload.write(&chunk);
            }
            if received as u64 != size {
                return Err(size_mismatch(path, size, received as u64));
            }
            Ok(())
        }
        .await;
        match written {
            Ok(()) => upload.finish().await.map(drop).map_err(convert),
            Err(e) => {
                let _ = upload.abort().await;
                Err(e)
            }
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

    fn chunked(
        bytes: &[u8],
        chunk: usize,
    ) -> impl futures_util::Stream<Item = Result<Vec<u8>, StoreError>> + Send + use<> {
        let chunks: Vec<Result<Vec<u8>, StoreError>> =
            bytes.chunks(chunk).map(|c| Ok(c.to_vec())).collect();
        futures_util::stream::iter(chunks)
    }

    #[tokio::test]
    async fn chunks_land_as_one_object_in_parts_or_whole_and_a_wrong_size_changes_nothing() {
        let store = store("mirror");
        let large: Vec<u8> = (0..PART_SIZE * 2 + 12_345)
            .map(|i| (i % 251) as u8)
            .collect();
        for (name, bytes) in [("large", &large[..]), ("small", &large[..1000])] {
            let path = ObjectPath(name.into());
            store
                .put_chunks(&path, bytes.len() as u64, chunked(bytes, 64 * 1024))
                .await
                .unwrap();
            assert_eq!(store.get(&path).await.unwrap().bytes, bytes);
            for claimed in [bytes.len() as u64 - 1, bytes.len() as u64 + 1] {
                let error = store
                    .put_chunks(&path, claimed, chunked(&vec![7; bytes.len()], 64 * 1024))
                    .await
                    .unwrap_err()
                    .to_string();
                assert!(
                    error.contains(&format!("{claimed} it should have")),
                    "{error}"
                );
                assert_eq!(store.get(&path).await.unwrap().bytes, bytes);
            }
            let failing = futures_util::stream::iter([
                Ok(vec![7; PART_SIZE]),
                Err(StoreError::Other("the download broke".into())),
            ]);
            let error = store
                .put_chunks(&path, bytes.len() as u64, failing)
                .await
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("the download broke") || error.contains("it should have"),
                "{error}"
            );
            assert_eq!(store.get(&path).await.unwrap().bytes, bytes);
        }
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
    async fn an_object_s_last_bytes_and_its_length_are_read_by_a_suffix_range() {
        crate::local::tests::suffixes(store("mirror/dev")).await;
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
            tokio::join!(S3Store::configured(loader, None, "b", "p"), async {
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

    #[test]
    fn a_refresh_still_running_when_its_runtime_shuts_down_ends_quietly() {
        static SHUTDOWN_PANICS: std::sync::atomic::AtomicUsize =
            std::sync::atomic::AtomicUsize::new(0);
        static HOOK: std::sync::Once = std::sync::Once::new();
        HOOK.call_once(|| {
            let previous = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                let message = info.payload_as_str().unwrap_or_default();
                if message.contains("shutdown") || message.contains("shut down") {
                    SHUTDOWN_PANICS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                previous(info);
            }));
        });
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sdk = SharedCredentialsProvider::new(Scripted {
            steps: std::sync::Mutex::new(
                [
                    (Duration::ZERO, Outcome::Lasting(Duration::from_secs(60))),
                    (
                        Duration::from_secs(60),
                        Outcome::Lasting(Duration::from_secs(60)),
                    ),
                ]
                .into(),
            ),
            calls: Arc::clone(&calls),
            issued: Issued::default(),
        });
        let renewing = Renewing::new(
            SharedCredentialsProvider::new(OffRuntime(sdk)),
            Timing {
                early: Duration::from_secs(120),
                ..TIMING
            },
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            renewing.get_credential().await.unwrap();
            renewing.get_credential().await.unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while calls.load(std::sync::atomic::Ordering::SeqCst) < 2
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(ms(20)).await;
            }
        });
        let started = std::time::Instant::now();
        drop(runtime);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(SHUTDOWN_PANICS.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    fn alive(pid: &str) -> bool {
        let output = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", pid])
            .output()
            .unwrap();
        let state = String::from_utf8_lossy(&output.stdout);
        !state.trim().is_empty() && !state.trim().starts_with('Z')
    }

    fn pids(dir: &std::path::Path) -> Vec<String> {
        std::fs::read_to_string(dir.join("pids"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    async fn still_running(pids: &[String]) -> Vec<String> {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while pids.iter().any(|pid| alive(pid)) && std::time::Instant::now() < deadline {
            tokio::time::sleep(ms(50)).await;
        }
        pids.iter().filter(|pid| alive(pid)).cloned().collect()
    }

    fn descendants_ignoring_term(dir: &std::path::Path) -> String {
        let pids = dir.join("pids").display().to_string();
        format!(
            "trap '' TERM INT HUP; echo $$ >> '{pids}'; (trap '' TERM INT HUP; sleep 60 & echo $! >> '{pids}'; wait) & echo $! >> '{pids}'; sleep 60 & echo $! >> '{pids}'; wait"
        )
    }

    #[tokio::test]
    async fn a_credential_process_that_times_out_is_killed_with_everything_it_started() {
        let dir = tempfile::tempdir().unwrap();
        let renewing = Renewing::new(
            SharedCredentialsProvider::new(CredentialProcess(descendants_ignoring_term(
                dir.path(),
            ))),
            Timing {
                timeout: ms(700),
                ..TIMING
            },
        );
        let error = renewing.get_credential().await.unwrap_err().to_string();
        assert!(error.contains("did not answer"), "{error}");
        let pids = pids(dir.path());
        assert_eq!(pids.len(), 4, "{pids:?}");
        let running = still_running(&pids).await;
        assert!(running.is_empty(), "still running: {running:?}");
    }

    #[tokio::test]
    async fn a_dropped_credential_process_fetch_kills_everything_it_started() {
        let dir = tempfile::tempdir().unwrap();
        let process = CredentialProcess(descendants_ignoring_term(dir.path()));
        assert!(
            tokio::time::timeout(ms(500), process.provide_credentials())
                .await
                .is_err()
        );
        let pids = pids(dir.path());
        assert_eq!(pids.len(), 4, "{pids:?}");
        let running = still_running(&pids).await;
        assert!(running.is_empty(), "still running: {running:?}");
    }

    fn a_credential_process_ends_with_its_runtime(runtime: tokio::runtime::Runtime) {
        let dir = tempfile::tempdir().unwrap();
        let calls = dir.path().join("calls");
        let command = format!(
            "echo x >> '{calls}'; if [ \"$(wc -l < '{calls}')\" -gt 1 ]; then {hang}; fi; printf '%s' '{{\"Version\":1,\"AccessKeyId\":\"A\",\"SecretAccessKey\":\"s\"}}'",
            calls = calls.display(),
            hang = descendants_ignoring_term(dir.path()),
        );
        let renewing = Renewing::new(
            SharedCredentialsProvider::new(CredentialProcess(command)),
            TIMING,
        );
        runtime.block_on(async {
            renewing.get_credential().await.unwrap();
            renewing
                .inner
                .state
                .lock()
                .unwrap()
                .current
                .as_mut()
                .unwrap()
                .1 = Some(SystemTime::now() + Duration::from_secs(60));
            renewing.get_credential().await.unwrap();
            tokio::time::sleep(ms(500)).await;
        });
        let pids = pids(dir.path());
        assert_eq!(pids.len(), 4, "{pids:?}");
        let started = std::time::Instant::now();
        drop(runtime);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        let running = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(still_running(&pids));
        assert!(running.is_empty(), "still running: {running:?}");
    }

    #[test]
    fn a_credential_process_ends_with_a_current_thread_runtime() {
        a_credential_process_ends_with_its_runtime(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
        );
    }

    #[test]
    fn a_credential_process_ends_with_a_multi_thread_runtime() {
        a_credential_process_ends_with_its_runtime(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap(),
        );
    }

    #[tokio::test]
    async fn credential_process_output_is_read_as_the_aws_sdk_reads_it() {
        let printed = [
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":"t","Expiration":"2030-01-02T03:04:05Z"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":"t","Expiration":"2030-01-02T03:04:05+00:00"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":"t","Expiration":"2030-01-02T03:04:05.123Z"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":"t","Expiration":"2030-01-02T03:04:05-07:00"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":"t","Expiration":"2030-01-02T03:04:05+09:00"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":"t","Expiration":"2030-01-02t03:04:05z"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":"t","Expiration":"2030-01-02 03:04:05Z"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","Expiration":"tomorrow"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":null,"Expiration":null}"#,
            r#"{"version":1,"accesskeyid":"A","secretaccesskey":"s","sessiontoken":"t"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","AccessKeyId":"B"}"#,
            r#"{"Version":1,"AccessKeyId":"A","accesskeyid":"B","SecretAccessKey":"s"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s","SessionToken":""}"#,
            r#"{"Version":1.0,"AccessKeyId":"A","SecretAccessKey":"s"}"#,
            r#"{"Version":2,"AccessKeyId":"A","SecretAccessKey":"s"}"#,
            r#"{"Version":"1","AccessKeyId":"A","SecretAccessKey":"s"}"#,
            r#"{"AccessKeyId":"A","SecretAccessKey":"s"}"#,
            r#"{"Version":1,"SecretAccessKey":"s"}"#,
            r#"{"Version":1,"AccessKeyId":"A","SecretAccessKey":"s"} trailing"#,
            r#"[1]"#,
        ];
        let read = |c: &Credentials| {
            (
                c.access_key_id().to_owned(),
                c.secret_access_key().to_owned(),
                c.session_token().map(str::to_owned),
                c.expiry(),
            )
        };
        for json in printed {
            let command = format!("printf '%s' '{json}'");
            let ours = CredentialProcess(command.clone())
                .provide_credentials()
                .await
                .map(|c| read(&c));
            let sdk = aws_config::credential_process::CredentialProcessProvider::new(command)
                .provide_credentials()
                .await
                .map(|c| read(&c));
            match (&ours, &sdk) {
                (Ok(ours), Ok(sdk)) => assert_eq!(ours, sdk, "{json}"),
                (Err(_), Err(_)) => {}
                _ => panic!("{json}: ours {ours:?}, the AWS SDK {sdk:?}"),
            }
        }
    }

    type Requests = Arc<std::sync::Mutex<Vec<String>>>;

    fn form_value(body: &str, name: &str) -> String {
        let Some(value) = body
            .split('&')
            .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
        else {
            return String::new();
        };
        let mut decoded = Vec::new();
        let mut rest = value.as_bytes();
        while let Some((&byte, tail)) = rest.split_first() {
            rest = tail;
            match byte {
                b'%' => {
                    let (hex, tail) = rest.split_at(2);
                    decoded
                        .push(u8::from_str_radix(std::str::from_utf8(hex).unwrap(), 16).unwrap());
                    rest = tail;
                }
                b'+' => decoded.push(b' '),
                byte => decoded.push(byte),
            }
        }
        String::from_utf8(decoded).unwrap()
    }

    async fn mock_sts() -> (String, Requests) {
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let requests = Requests::default();
        let log = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let log = Arc::clone(&log);
                tokio::spawn(async move {
                    let mut socket = BufReader::new(socket);
                    loop {
                        let mut request = String::new();
                        if socket.read_line(&mut request).await.unwrap_or(0) == 0 {
                            return;
                        }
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
                        let body = String::from_utf8(body).unwrap();
                        let role = form_value(&body, "RoleArn");
                        log.lock().unwrap().push(format!(
                            "{key} {} {role} external_id={:?} session={:?}",
                            form_value(&body, "Action"),
                            form_value(&body, "ExternalId"),
                            form_value(&body, "RoleSessionName")
                                .trim_end_matches(|c: char| c.is_ascii_digit()),
                        ));
                        let issued = format!("AS-{}", role.rsplit('/').next().unwrap_or_default());
                        let body = format!(
                            "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><AssumeRoleResult><Credentials><AccessKeyId>{issued}</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>2030-01-02T03:04:05Z</Expiration></Credentials><AssumedRoleUser><AssumedRoleId>AROAEXAMPLE:s</AssumedRoleId><Arn>arn:aws:sts::123456789012:assumed-role/r/s</Arn></AssumedRoleUser></AssumeRoleResult><ResponseMetadata><RequestId>r</RequestId></ResponseMetadata></AssumeRoleResponse>"
                        );
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/xml\r\nContent-Length: {}\r\n\r\n",
                            body.len()
                        );
                        let socket = socket.get_mut();
                        socket.write_all(head.as_bytes()).await.unwrap();
                        socket.write_all(body.as_bytes()).await.unwrap();
                    }
                });
            }
        });
        (endpoint, requests)
    }

    fn us_east_1() -> ProviderConfig {
        ProviderConfig::default().with_region(Some(Region::from_static("us-east-1")))
    }

    fn profile_files(dir: &std::path::Path) -> aws_runtime::env_config::file::Builder {
        EnvConfigFiles::builder()
            .with_file(EnvConfigFileKind::Config, dir.join("config"))
            .with_file(EnvConfigFileKind::Credentials, dir.join("credentials"))
    }

    #[tokio::test]
    async fn the_credential_process_runs_exactly_when_the_aws_sdk_would_run_it() {
        let role = "role_arn = arn:aws:iam::123456789012:role/app\nendpoint_url = STS\n";
        let hop = "role_arn = arn:aws:iam::123456789012:role/hop\n";
        let process = "[profile proc]\ncredential_process = RUN\n";
        let assumes_proc = format!("[profile app]\n{role}source_profile = proc\n");
        let cases: Vec<(&str, String, &str, &str)> = vec![
            ("default", "[default]\ncredential_process = RUN\n".into(), "", "direct"),
            ("default", "[profile default]\ncredential_process = RUN\n".into(), "", "direct"),
            ("default", "[  default  ]\n  credential_process   =   RUN  \n".into(), "", "sdk"),
            (
                "default",
                "[default]\ncredential_process = RUN\n".into(),
                "[default]\naws_access_key_id = STATIC\naws_secret_access_key = s\n",
                "direct",
            ),
            (
                "default",
                "[default]\naws_access_key_id = STATIC\naws_secret_access_key = s\ncredential_process = RUN\n".into(),
                "",
                "direct",
            ),
            (
                "default",
                "[default]\nsource_profile = other\ncredential_process = RUN\n[profile other]\naws_access_key_id = O\naws_secret_access_key = s\n".into(),
                "",
                "direct",
            ),
            (
                "default",
                "[default]\nsso_session = x\ncredential_process = RUN\n[sso-session x]\nsso_region = us-east-1\nsso_start_url = https://example.invalid/start\n".into(),
                "",
                "sdk",
            ),
            (
                "default",
                "[default]\nlogin_session = arn:aws:sts::123456789012:assumed-role/r/s\ncredential_process = RUN\n".into(),
                "",
                "sdk",
            ),
            ("app", format!("{assumes_proc}{process}"), "", "source"),
            (
                "app",
                format!("{assumes_proc}external_id = ext-1\nrole_session_name = mirror-sync\n{process}"),
                "",
                "source",
            ),
            (
                "app",
                format!("[profile app]\n{role}source_profile = mid\n[profile mid]\n{hop}source_profile = proc\n{process}"),
                "",
                "source",
            ),
            (
                "app",
                format!("[profile app]\n{role}source_profile = app\ncredential_process = RUN\n"),
                "",
                "source",
            ),
            (
                "app",
                assumes_proc.clone(),
                "[proc]\ncredential_process = RUN\n",
                "source",
            ),
            (
                "default",
                format!("[profile default]\n{role}source_profile = proc\n{process}"),
                "",
                "source",
            ),
            (
                "default",
                format!("[default]\n{role}source_profile = proc\n{process}"),
                "",
                "source",
            ),
            (
                "app",
                format!("{assumes_proc}{process}aws_session_token = t\n"),
                "",
                "source",
            ),
            (
                "app",
                format!("{assumes_proc}{process}aws_access_key_id = STATIC\naws_secret_access_key = s\n"),
                "",
                "sdk",
            ),
            (
                "app",
                assumes_proc.clone(),
                "[proc]\naws_access_key_id = STATIC\naws_secret_access_key = s\ncredential_process = RUN\n",
                "sdk",
            ),
            (
                "app",
                format!("{assumes_proc}{process}sso_session = x\n[sso-session x]\nsso_region = us-east-1\nsso_start_url = https://example.invalid/start\n"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("{assumes_proc}{process}sso_region = us-east-1\n"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("{assumes_proc}{process}login_session = arn:aws:sts::123456789012:assumed-role/r/s\n"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("{assumes_proc}{process}{hop}web_identity_token_file = /nonexistent/token\n"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("{assumes_proc}{process}credential_source = Environment\n"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("[profile app]\n{role}credential_source = Environment\ncredential_process = RUN\n"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("{assumes_proc}credential_source = Environment\n{process}"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("[profile app]\n{role}web_identity_token_file = /nonexistent/token\nsource_profile = proc\n{process}"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("[profile app]\n{role}source_profile = mid\n[profile mid]\n{hop}source_profile = app\ncredential_process = RUN\n"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("[profile app]\n{role}source_profile = missing\n{process}"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("[profile app]\n{role}source_profile = mid\n[profile mid]\n{hop}source_profile = proc\naws_access_key_id = STATIC\naws_secret_access_key = s\n{process}"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("{assumes_proc}{process}{hop}"),
                "",
                "sdk",
            ),
            (
                "app",
                format!("{assumes_proc}{process}{hop}source_profile = base\n[profile base]\naws_access_key_id = STATIC\naws_secret_access_key = s\n"),
                "",
                "sdk",
            ),
            (
                "app",
                "[profile app]\nsource_profile = proc\ncredential_process = RUN\n[profile proc]\naws_access_key_id = STATIC\naws_secret_access_key = s\n".into(),
                "",
                "direct",
            ),
        ];
        let (sts, requests) = mock_sts().await;
        let take = || std::mem::take(&mut *requests.lock().unwrap());
        let mut kinds = Vec::new();
        for (selected, config, credentials, expected) in &cases {
            let dir = tempfile::tempdir().unwrap();
            let ran = dir.path().join("ran");
            let command = format!(
                "echo x >> '{}'; printf '%s' '{{\"Version\":1,\"AccessKeyId\":\"PROC\",\"SecretAccessKey\":\"s\"}}'",
                ran.display()
            );
            let fill = |text: &str| text.replace("RUN", &command).replace("STS", &sts);
            std::fs::write(dir.path().join("config"), fill(config)).unwrap();
            std::fs::write(dir.path().join("credentials"), fill(credentials)).unwrap();
            let runs = || {
                std::fs::read_to_string(&ran)
                    .unwrap_or_default()
                    .lines()
                    .count()
            };
            let key = |fetched: Result<Credentials, CredentialsError>| {
                fetched
                    .map(|c| c.access_key_id().to_owned())
                    .map_err(|e| chain_message(&e))
            };
            let sdk = ProfileFileCredentialsProvider::builder()
                .configure(&us_east_1())
                .profile_files(profile_files(dir.path()).build())
                .profile_name(*selected)
                .build();
            let sdk = key(
                tokio::time::timeout(Duration::from_secs(20), sdk.provide_credentials())
                    .await
                    .unwrap(),
            );
            let (sdk_runs, sdk_requests) = (runs(), take());
            let ours = credential_process(
                profile_files(dir.path()),
                aws_types::os_shim_internal::Env::from_slice(&[("AWS_PROFILE", selected)]),
            )
            .await;
            let (kind, fetched) = match ours {
                None => ("sdk", None),
                Some(Process::Direct(ours)) => {
                    assert_eq!(ours, command, "{config}");
                    (
                        "direct",
                        Some(CredentialProcess(ours).provide_credentials().await),
                    )
                }
                Some(Process::Source {
                    profile,
                    files,
                    command: ours,
                }) => {
                    assert_eq!(profile, *selected, "{config}");
                    assert_eq!(ours, command, "{config}");
                    let provider = assumed(&us_east_1(), profile, files, ours);
                    ("source", Some(provider.provide_credentials().await))
                }
            };
            assert_eq!(
                kind, *expected,
                "{config}\n{credentials}\nthe AWS SDK: {sdk:?}"
            );
            assert_eq!(sdk_runs, usize::from(kind != "sdk"), "{config}\n{sdk:?}");
            if kind == "source" {
                assert!(
                    sdk_requests
                        .first()
                        .is_some_and(|first| first.starts_with("PROC AssumeRole ")),
                    "{sdk_requests:?}"
                );
            }
            if let Some(fetched) = fetched {
                assert_eq!(runs(), 2, "{config}");
                assert_eq!(take(), sdk_requests, "{config}");
                assert_eq!(key(fetched), sdk, "{config}");
                assert!(sdk.is_ok(), "{config}\n{sdk:?}");
            }
            kinds.push(kind);
        }
        assert_eq!(kinds.iter().filter(|kind| **kind == "source").count(), 8);
    }

    fn present(pid: &str) -> bool {
        let output = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", pid])
            .output()
            .unwrap();
        !String::from_utf8_lossy(&output.stdout).trim().is_empty()
    }

    async fn left_over(pids: &[String]) -> Vec<String> {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while pids.iter().any(|pid| present(pid)) && std::time::Instant::now() < deadline {
            tokio::time::sleep(ms(50)).await;
        }
        pids.iter()
            .filter(|pid| present(pid))
            .map(|pid| {
                let output = std::process::Command::new("ps")
                    .args(["-o", "stat=,command=", "-p", pid])
                    .output()
                    .unwrap();
                format!("{pid} {}", String::from_utf8_lossy(&output.stdout).trim())
            })
            .collect()
    }

    async fn role_from_process(dir: &std::path::Path, command: &str) -> OffRuntime {
        role_with_sts(dir, command, "http://127.0.0.1:9").await
    }

    async fn role_with_sts(dir: &std::path::Path, command: &str, sts: &str) -> OffRuntime {
        std::fs::write(
            dir.join("config"),
            format!(
                "[profile app]\nrole_arn = arn:aws:iam::123456789012:role/app\nsource_profile = proc\nendpoint_url = {sts}\n[profile proc]\ncredential_process = {command}\n"
            ),
        )
        .unwrap();
        std::fs::write(dir.join("credentials"), "").unwrap();
        let Some(Process::Source {
            profile,
            files,
            command,
        }) = credential_process(
            profile_files(dir),
            aws_types::os_shim_internal::Env::from_slice(&[("AWS_PROFILE", "app")]),
        )
        .await
        else {
            panic!("the role's credential_process is not run by Superheavy");
        };
        OffRuntime(SharedCredentialsProvider::new(assumed(
            &us_east_1(),
            profile,
            files,
            command,
        )))
    }

    #[tokio::test]
    async fn a_dropped_role_fetch_kills_what_its_finished_credential_process_left_running() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sts = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(tokio::sync::Notify::new());
        tokio::spawn({
            let asked = Arc::clone(&asked);
            async move {
                let mut unanswered = Vec::new();
                while let Ok((socket, _)) = listener.accept().await {
                    unanswered.push(socket);
                    asked.notify_one();
                }
            }
        });
        let command = format!(
            "sleep 60 </dev/null >/dev/null 2>&1 & echo $! >> '{}'; printf '%s' '{{\"Version\":1,\"AccessKeyId\":\"PROC\",\"SecretAccessKey\":\"s\"}}'",
            dir.path().join("pids").display()
        );
        let chain = role_with_sts(dir.path(), &command, &sts).await;
        let mut fetch = chain.provide_credentials();
        tokio::select! {
            fetched = &mut fetch => panic!("{fetched:?}"),
            () = asked.notified() => {}
        }
        let pids = pids(dir.path());
        assert_eq!(pids.len(), 1, "{pids:?}");
        assert!(present(&pids[0]));
        drop(fetch);
        let left = left_over(&pids).await;
        assert!(left.is_empty(), "left over: {left:?}");
    }

    #[tokio::test]
    async fn a_role_credential_process_that_times_out_is_killed_with_everything_it_started() {
        let dir = tempfile::tempdir().unwrap();
        let chain = role_from_process(dir.path(), &descendants_ignoring_term(dir.path())).await;
        let renewing = Renewing::new(
            SharedCredentialsProvider::new(chain),
            Timing {
                timeout: ms(3000),
                ..TIMING
            },
        );
        let error = renewing.get_credential().await.unwrap_err().to_string();
        assert!(error.contains("did not answer"), "{error}");
        let pids = pids(dir.path());
        assert_eq!(pids.len(), 4, "{pids:?}");
        let left = left_over(&pids).await;
        assert!(left.is_empty(), "left over: {left:?}");
    }

    #[tokio::test]
    async fn a_dropped_role_credential_fetch_kills_everything_it_started() {
        let dir = tempfile::tempdir().unwrap();
        let chain = role_from_process(dir.path(), &descendants_ignoring_term(dir.path())).await;
        let mut fetch = chain.provide_credentials();
        while pids(dir.path()).len() < 4 {
            tokio::select! {
                fetched = &mut fetch => panic!("{fetched:?}"),
                () = tokio::time::sleep(ms(20)) => {}
            }
        }
        drop(fetch);
        let pids = pids(dir.path());
        assert_eq!(pids.len(), 4, "{pids:?}");
        let left = left_over(&pids).await;
        assert!(left.is_empty(), "left over: {left:?}");
    }

    #[tokio::test]
    async fn a_dropped_role_fetch_kills_a_credential_process_that_left_its_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let command = format!(
            "exec perl -e 'setpgrp(0, getpgrp(getppid())) or die; open(F, q(>>), q({})) or die; print F qq($$\\n); close F; sleep 30'",
            dir.path().join("pids").display()
        );
        let chain = role_from_process(dir.path(), &command).await;
        let mut fetch = chain.provide_credentials();
        while pids(dir.path()).is_empty() {
            tokio::select! {
                fetched = &mut fetch => panic!("{fetched:?}"),
                () = tokio::time::sleep(ms(20)) => {}
            }
        }
        let started = std::time::Instant::now();
        drop(fetch);
        let took = started.elapsed();
        let pids = pids(dir.path());
        assert_eq!(pids.len(), 1, "{pids:?}");
        let left = left_over(&pids).await;
        assert!(left.is_empty(), "left over: {left:?}");
        assert!(took < Duration::from_secs(2), "the drop took {took:?}");
    }

    #[tokio::test]
    #[ignore = "runs inside a child process started by an_exited_credential_process_stays_waitable_when_sigchld_is_ignored"]
    async fn ignored_sigchld_child() {
        let dir = std::path::PathBuf::from(std::env::var("HELPER_DIR").unwrap());
        let command = format!(
            "echo $$ >> '{pids}'; sleep 60 & echo $! >> '{pids}'",
            pids = dir.join("pids").display()
        );
        let chain = role_from_process(&dir, &command).await;
        let mut fetch = chain.provide_credentials();
        while pids(&dir).len() < 2 {
            tokio::select! {
                fetched = &mut fetch => panic!("{fetched:?}"),
                () = tokio::time::sleep(ms(20)) => {}
            }
        }
        let leader: u32 = pids(&dir)[0].parse().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            match exited(leader) {
                Ok(Some(_)) => break,
                Ok(None) if std::time::Instant::now() < deadline => tokio::select! {
                    fetched = &mut fetch => panic!("{fetched:?}"),
                    () = tokio::time::sleep(ms(20)) => {}
                },
                other => panic!("the leader {leader} is not waitable after it exits: {other:?}"),
            }
        }
        drop(fetch);
        let left = left_over(&pids(&dir)).await;
        assert!(left.is_empty(), "left over: {left:?}");
        std::process::exit(0);
    }

    #[test]
    fn an_exited_credential_process_stays_waitable_when_sigchld_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let output = std::process::Command::new("perl")
            .args(["-e", "$SIG{CHLD} = 'IGNORE'; exec @ARGV or die", "--"])
            .arg(std::env::current_exe().unwrap())
            .args([
                "s3::tests::ignored_sigchld_child",
                "--exact",
                "--ignored",
                "--test-threads",
                "1",
            ])
            .env("HELPER_DIR", dir.path())
            .output()
            .unwrap();
        if !output.status.success() {
            for pid in pids(dir.path()) {
                let _ = std::process::Command::new("kill")
                    .args(["-KILL", &pid])
                    .stderr(std::process::Stdio::null())
                    .status();
            }
        }
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
    }

    #[tokio::test]
    #[ignore = "runs inside a child process started by a_dropped_role_fetch_kills_its_helpers_while_the_aws_runtime_is_busy"]
    async fn dropped_role_fetch_child() {
        let dir = std::path::PathBuf::from(std::env::var("HELPER_DIR").unwrap());
        let chain = role_from_process(&dir, &descendants_ignoring_term(&dir)).await;
        let mut fetch = chain.provide_credentials();
        while pids(&dir).len() < 4 {
            tokio::select! {
                fetched = &mut fetch => panic!("{fetched:?}"),
                () = tokio::time::sleep(ms(20)) => {}
            }
        }
        let (busy, blocked) = std::sync::mpsc::channel();
        AWS_RUNTIME.spawn(async move {
            busy.send(()).unwrap();
            std::thread::sleep(Duration::from_secs(5));
        });
        blocked.recv().unwrap();
        drop(fetch);
        let leader = &pids(&dir)[0];
        assert!(
            !present(leader),
            "{leader} is still there when the drop returns"
        );
        std::process::exit(0);
    }

    #[tokio::test]
    #[ignore = "runs inside a child process started by a_fetch_dropped_while_it_starts_its_credential_process_leaves_nothing_running"]
    async fn dropped_while_starting_child() {
        let dir = std::path::PathBuf::from(std::env::var("HELPER_DIR").unwrap());
        let mark = std::env::var("HELPER_MARK").unwrap();
        let delay = Duration::from_micros(std::env::var("DROP_AFTER_US").unwrap().parse().unwrap());
        AWS_RUNTIME.spawn(async {}).await.unwrap();
        let chain = role_from_process(&dir, &format!("sleep 777.{mark}")).await;
        let mut fetch = chain.provide_credentials();
        let started = std::time::Instant::now();
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(
                std::pin::Pin::new(&mut fetch).poll(cx).is_pending()
            ))
            .await
        );
        while started.elapsed() < delay {
            std::hint::spin_loop();
        }
        drop(fetch);
        std::thread::sleep(Duration::from_millis(
            std::env::var("LINGER_MS").unwrap().parse().unwrap(),
        ));
        std::process::exit(0);
    }

    #[test]
    fn a_fetch_dropped_while_it_starts_its_credential_process_leaves_nothing_running() {
        let (runs, step) = if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
            (1500, 2)
        } else {
            (300, 10)
        };
        let marked = format!("sleep 777.{}", std::process::id());
        for run in 0..runs {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "s3::tests::dropped_while_starting_child",
                    "--exact",
                    "--ignored",
                    "--test-threads",
                    "1",
                ])
                .env("HELPER_DIR", dir.path())
                .env("HELPER_MARK", format!("{}{run:05}", std::process::id()))
                .env("DROP_AFTER_US", (run / 2 * step).to_string())
                .env("LINGER_MS", if run % 2 == 0 { "0" } else { "20" })
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .unwrap();
            assert!(status.success(), "{status:?}");
        }
        std::thread::sleep(Duration::from_millis(500));
        let listed = std::process::Command::new("ps")
            .args(["-axo", "pid=,command="])
            .output()
            .unwrap();
        let left: Vec<String> = String::from_utf8_lossy(&listed.stdout)
            .lines()
            .filter(|line| line.contains(&marked))
            .map(|line| line.trim().to_owned())
            .collect();
        for line in &left {
            let pid = line.split_whitespace().next().unwrap();
            let _ = std::process::Command::new("kill")
                .args(["-KILL", pid])
                .status();
        }
        assert!(left.is_empty(), "left running: {left:?}");
    }

    #[test]
    fn a_dropped_role_fetch_kills_its_helpers_while_the_aws_runtime_is_busy() {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "s3::tests::dropped_role_fetch_child",
                "--exact",
                "--ignored",
                "--test-threads",
                "1",
            ])
            .env("HELPER_DIR", dir.path())
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(status.success(), "{status:?}");
        let pids = pids(dir.path());
        assert_eq!(pids.len(), 4, "{pids:?}");
        let left = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(left_over(&pids));
        assert!(left.is_empty(), "left over: {left:?}");
    }

    #[test]
    fn a_role_credential_process_ends_with_its_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let chain = runtime.block_on(role_from_process(
            dir.path(),
            &descendants_ignoring_term(dir.path()),
        ));
        let renewing = Arc::new(Renewing::new(SharedCredentialsProvider::new(chain), TIMING));
        runtime.spawn({
            let renewing = Arc::clone(&renewing);
            async move { renewing.get_credential().await }
        });
        runtime.block_on(async {
            while pids(dir.path()).len() < 4 {
                tokio::time::sleep(ms(20)).await;
            }
        });
        drop(runtime);
        let left = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(left_over(&pids(dir.path())));
        assert!(left.is_empty(), "left over: {left:?}");
    }

    #[tokio::test]
    async fn a_credential_process_is_read_as_the_aws_cli_reads_it() {
        let printed = r#"{"version": 1, "accessKeyId": "AKIDPROC", "SecretAccessKey": "s", "SessionToken": "t", "Expiration": "2030-01-02T03:04:05Z"}"#;
        let fresh = CredentialProcess(format!("printf '%s' '{printed}'"))
            .provide_credentials()
            .await
            .unwrap();
        assert_eq!(fresh.access_key_id(), "AKIDPROC");
        assert_eq!(fresh.secret_access_key(), "s");
        assert_eq!(fresh.session_token(), Some("t"));
        assert_eq!(
            fresh.expiry(),
            Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1_893_553_445))
        );
        for (command, expected) in [
            ("exit 3", "failed"),
            (
                "echo '{\"AccessKeyId\": \"A\", \"SecretAccessKey\": \"s\"}'",
                "Version",
            ),
            (
                "echo '{\"Version\": 1, \"SecretAccessKey\": \"s\"}'",
                "AccessKeyId",
            ),
            (
                "echo '{\"Version\": 1, \"AccessKeyId\": \"A\", \"SecretAccessKey\": \"s\", \"Expiration\": \"soon\"}'",
                "Expiration",
            ),
        ] {
            let error = CredentialProcess(command.to_owned())
                .provide_credentials()
                .await
                .unwrap_err();
            let message = chain_message(&error);
            assert!(message.contains(expected), "{command}: {message}");
        }
    }
}
