//! A Postgres wire-protocol listener that answers read-only SELECTs from the mirror, so an
//! application reaches mirrored tables through any Postgres client at the engine's latency.
//! With tenancy configured, each connection presents a signed token as its password and every
//! statement it sends reads only the rows of the tenant the token names.

mod bind;
mod command;
pub mod config;
mod encode;
pub mod jwt;
mod protocol;
mod scope;
mod text;

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use futures_util::TryStreamExt;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use superheavy_core::{Engine, FileCatalog, MirrorTable, SourceId, SourceInstant, TableRef};
use superheavy_engine::{DuckDbEngine, Resources};
use superheavy_frontdoor::serving::MirrorStore;
use superheavy_router::{AppSession, Config as RouterConfig, Router, SourceClock};
use superheavy_store::{DirectoryStore, S3Store};
use superheavy_translate::{Allowlist, OutputColumn};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;

use crate::bind::{Bound, Placeholders};
use crate::command::{Command, Function, SERVER_VERSION, Setting, command};
use crate::config::{Config, Tenancy, Tls};
use crate::encode::{PgType, Row, fields, rows};
use crate::jwt::{Refusal, Verifier};
use crate::protocol::{Field, Frontend, Out, Startup};

const REFRESH_EVERY: Duration = Duration::from_secs(5);

const CACHE_BYTES: u64 = 8 << 30;

const MEMORY_LIMIT_BYTES: u64 = 4 << 30;

const CLOCK_SKEW: Duration = Duration::from_secs(1);

const FLUSH_BYTES: usize = 64 << 10;

const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

const REFUSAL_LINGER: Duration = Duration::from_secs(1);

type MirrorRouter = Router<MirrorStore, Worker, HostClock>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("listening on {0}: {1}")]
    Listen(SocketAddr, std::io::Error),
    #[error(
        "{0} is not a loopback address; serving it needs [tls] and [tenancy], so that every connection is encrypted and scoped to one tenant"
    )]
    Exposed(SocketAddr),
    #[error("TLS: {0}")]
    Tls(String),
    #[error("tenancy: {0}")]
    Tenancy(#[from] jwt::Error),
    #[error("mirror store {0}: {1}")]
    Store(String, String),
    #[error("mirror worker: {0}")]
    Worker(String),
    #[error("mirror: {0}")]
    Config(String),
    #[error("reading the mirror: {0}")]
    Refresh(String),
}

pub struct Server {
    listener: TcpListener,
    connections: Arc<Semaphore>,
    shared: Arc<Shared>,
}

struct Shared {
    router: Arc<MirrorRouter>,
    authentication_timeout: Duration,
    tls: Option<TlsAcceptor>,
    tenancy: Option<Tenants>,
    processes: AtomicI32,
}

struct Tenants {
    verifier: Verifier,
    column: String,
    columns: HashMap<String, String>,
    slots: Option<TenantSlots>,
}

struct TenantSlots {
    limit: usize,
    held: Arc<Mutex<HashMap<String, usize>>>,
}

impl TenantSlots {
    fn claim(&self, tenant: &str) -> Option<TenantSlot> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let count = held.entry(tenant.to_owned()).or_default();
        if *count >= self.limit {
            return None;
        }
        *count += 1;
        Some(TenantSlot {
            held: self.held.clone(),
            tenant: tenant.to_owned(),
        })
    }
}

struct TenantSlot {
    held: Arc<Mutex<HashMap<String, usize>>>,
    tenant: String,
}

impl Drop for TenantSlot {
    fn drop(&mut self) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = held.get_mut(&self.tenant) {
            *count -= 1;
            if *count == 0 {
                held.remove(&self.tenant);
            }
        }
    }
}

impl Tenants {
    fn column(&self, table: &TableRef) -> String {
        self.columns
            .get(&text::display(table))
            .unwrap_or(&self.column)
            .clone()
    }
}

impl Server {
    pub async fn bind(config: Config) -> Result<Self, Error> {
        if !config.listen.ip().is_loopback() && (config.tls.is_none() || config.tenancy.is_none()) {
            return Err(Error::Exposed(config.listen));
        }
        let tls = config.tls.as_ref().map(acceptor).transpose()?;
        let tenancy = config.tenancy.as_ref().map(tenants).transpose()?;
        let router = Arc::new(router(&config.mirror).await?);
        router.refresh().await.map_err(Error::Refresh)?;
        let refreshing = Arc::downgrade(&router);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(REFRESH_EVERY).await;
                let Some(router) = refreshing.upgrade() else {
                    return;
                };
                let _ = router.refresh().await;
            }
        });
        let listener = TcpListener::bind(config.listen)
            .await
            .map_err(|e| Error::Listen(config.listen, e))?;
        Ok(Self {
            listener,
            connections: Arc::new(Semaphore::new(config.max_connections)),
            shared: Arc::new(Shared {
                router,
                authentication_timeout: Duration::from_secs(config.authentication_timeout_seconds),
                tls,
                tenancy,
                processes: AtomicI32::new(1),
            }),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .expect("a bound listener has an address")
    }

    pub async fn serve(self) {
        loop {
            let stream = match self.listener.accept().await {
                Ok((stream, _)) => stream,
                Err(_) => {
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
            };
            let Ok(permit) = self.connections.clone().try_acquire_owned() else {
                tokio::spawn(refuse(stream));
                continue;
            };
            let shared = self.shared.clone();
            tokio::spawn(async move {
                let _ = connection(shared, stream).await;
                drop(permit);
            });
        }
    }
}

fn tenants(tenancy: &Tenancy) -> Result<Tenants, Error> {
    Ok(Tenants {
        verifier: Verifier::load(tenancy)?,
        column: tenancy.column.clone(),
        columns: tenancy
            .columns
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        slots: tenancy.max_connections_per_tenant.map(|limit| TenantSlots {
            limit: limit.get(),
            held: Arc::default(),
        }),
    })
}

fn acceptor(tls: &Tls) -> Result<TlsAcceptor, Error> {
    let error =
        |what: &Path, e: &dyn std::fmt::Display| Error::Tls(format!("{}: {e}", what.display()));
    let chain = CertificateDer::pem_file_iter(&tls.certificate)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|e| error(&tls.certificate, &e))?;
    let key =
        PrivateKeyDer::from_pem_file(&tls.private_key).map_err(|e| error(&tls.private_key, &e))?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| Error::Tls(e.to_string()))?
    .with_no_client_auth()
    .with_single_cert(chain, key)
    .map_err(|e| Error::Tls(e.to_string()))?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

async fn router(mirror: &config::Mirror) -> Result<MirrorRouter, Error> {
    let store = match mirror.store.strip_prefix("s3://") {
        Some(location) => {
            let (bucket, prefix) = location.split_once('/').unwrap_or((location, ""));
            MirrorStore::S3(
                S3Store::new(bucket, prefix)
                    .await
                    .map_err(|e| Error::Store(mirror.store.clone(), e.to_string()))?,
            )
        }
        None => MirrorStore::Directory(
            DirectoryStore::open(Path::new(&mirror.store))
                .map_err(|e| Error::Store(mirror.store.clone(), e.to_string()))?,
        ),
    };
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let engine = DuckDbEngine::open(
        FileCatalog::new(store.clone()),
        store.clone(),
        &Resources {
            local_dir: mirror.work_dir.clone(),
            cache_bytes: CACHE_BYTES,
            memory_limit_bytes: MEMORY_LIMIT_BYTES,
            threads,
        },
    )
    .map_err(|e| Error::Worker(e.to_string()))?;
    let mut config = RouterConfig::new(SourceId(mirror.source.clone()));
    if matches!(store, MirrorStore::Directory(_)) {
        config.state_ttl = Duration::ZERO;
    }
    if let Some(seconds) = mirror.tolerance_seconds {
        config.tolerance = Duration::from_secs(seconds);
    }
    config.tolerances = mirror
        .tolerances
        .iter()
        .map(|(table, seconds)| (table.clone(), Duration::from_secs(*seconds)))
        .collect();
    Router::new(
        store,
        Worker(engine),
        HostClock,
        config,
        Allowlist::shipped(),
    )
    .map_err(|e| Error::Config(e.to_string()))
}

struct Worker(DuckDbEngine<FileCatalog<MirrorStore>, MirrorStore>);

impl superheavy_router::Worker for Worker {
    fn relation(&self, table: &TableRef) -> String {
        superheavy_engine::relation(table)
    }

    async fn run(
        &self,
        time_zone: &str,
        sql: &str,
        pins: &[MirrorTable],
    ) -> Result<Vec<RecordBatch>, String> {
        let batches = self
            .0
            .session(time_zone)
            .execute(sql, pins)
            .await
            .map_err(|e| e.to_string())?;
        batches.try_collect().await.map_err(|e| e.to_string())
    }
}

struct HostClock;

impl HostClock {
    fn host() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_nanos()).ok())
            .unwrap_or(0)
    }
}

impl SourceClock for HostClock {
    fn now(&self) -> Option<SourceInstant> {
        let skew = i64::try_from(CLOCK_SKEW.as_nanos()).ok()?;
        Some(SourceInstant(Self::host().checked_add(skew)?))
    }

    fn earliest(&self) -> Option<SourceInstant> {
        let skew = i64::try_from(CLOCK_SKEW.as_nanos()).ok()?;
        Some(SourceInstant(Self::host().checked_sub(skew)?))
    }
}

async fn refuse(mut stream: TcpStream) {
    let mut out = Out::default();
    out.error("FATAL", "53300", "sorry, too many clients already");
    let _ = tokio::time::timeout(REFUSAL_LINGER, async {
        out.flush(&mut stream).await?;
        stream.shutdown().await?;
        let mut sink = [0; 1024];
        while stream.read(&mut sink).await? > 0 {}
        std::io::Result::Ok(())
    })
    .await;
}

async fn before<T>(
    deadline: Instant,
    step: impl Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
    tokio::time::timeout_at(deadline, step)
        .await
        .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()))
}

async fn connection(shared: Arc<Shared>, mut stream: TcpStream) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    let deadline = Instant::now() + shared.authentication_timeout;
    loop {
        match before(deadline, protocol::read_startup(&mut stream)).await? {
            Startup::Ssl => match &shared.tls {
                Some(acceptor) => {
                    before(deadline, stream.write_all(b"S")).await?;
                    let mut tls = before(deadline, acceptor.accept(stream)).await?;
                    return match before(deadline, protocol::read_startup(&mut tls)).await? {
                        Startup::Start(minor, params) => {
                            Session::start(shared, tls, minor, params, true, deadline).await
                        }
                        _ => Ok(()),
                    };
                }
                None => before(deadline, stream.write_all(b"N")).await?,
            },
            Startup::GssEnc => before(deadline, stream.write_all(b"N")).await?,
            Startup::Start(minor, params) => {
                return Session::start(shared, stream, minor, params, false, deadline).await;
            }
            Startup::Cancel => return Ok(()),
            Startup::Unsupported => {
                let mut out = Out::default();
                out.error("FATAL", "0A000", "unsupported frontend protocol");
                return out.flush(&mut stream).await;
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transaction {
    Idle,
    Open,
    Failed,
}

impl Transaction {
    fn status(self) -> u8 {
        match self {
            Self::Idle => b'I',
            Self::Open => b'T',
            Self::Failed => b'E',
        }
    }
}

type Failure = (&'static str, String);

struct Prepared {
    sql: String,
    command: Command,
    placeholders: Placeholders,
    types: Vec<u32>,
    output: Option<Vec<OutputColumn>>,
    fields: Option<Vec<Field>>,
}

struct Portal {
    statement: Arc<Prepared>,
    values: Vec<Bound>,
    results: Vec<i16>,
    pending: Option<VecDeque<Row>>,
    tag: String,
}

struct Session<S> {
    shared: Arc<Shared>,
    stream: S,
    out: Out,
    token: Option<String>,
    tenant: Option<String>,
    expires: Option<Instant>,
    slot: Option<TenantSlot>,
    user: String,
    database: Option<String>,
    settings: Settings,
    kept: Settings,
    begun: Settings,
    process: i32,
    transaction: Transaction,
    savepoints: Vec<Savepoint>,
    statements: HashMap<String, Arc<Prepared>>,
    portals: HashMap<String, Portal>,
    skipping: bool,
}

#[derive(Clone, Default, PartialEq, Eq)]
struct Settings {
    time_zone: String,
    application_name: String,
    schema: Option<String>,
}

impl Settings {
    fn assign(&mut self, setting: Setting, value: &str) {
        match setting {
            Setting::TimeZone => value.clone_into(&mut self.time_zone),
            Setting::ApplicationName => value.clone_into(&mut self.application_name),
            Setting::SearchPath => self.schema = first_schema(value),
            _ => {}
        }
    }
}

struct Savepoint {
    name: String,
    settings: Settings,
    kept: Settings,
}

fn first_schema(path: &str) -> Option<String> {
    path.split(',')
        .map(|s| s.trim())
        .find(|s| !s.is_empty() && *s != "\"$user\"" && *s != "$user")
        .map(
            |s| match s.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
                Some(quoted) => quoted.to_owned(),
                None => snowflake_name(s),
            },
        )
}

fn snowflake_name(name: &str) -> String {
    let unquoted = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$');
    if unquoted && !name.chars().any(|c| c.is_ascii_uppercase()) {
        name.to_ascii_uppercase()
    } else {
        name.to_owned()
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Session<S> {
    async fn start(
        shared: Arc<Shared>,
        stream: S,
        minor: u16,
        params: std::collections::BTreeMap<String, String>,
        secure: bool,
        deadline: Instant,
    ) -> std::io::Result<()> {
        let process = shared.processes.fetch_add(1, Ordering::Relaxed);
        let mut session = Session {
            shared,
            stream,
            out: Out::default(),
            token: None,
            tenant: None,
            expires: None,
            slot: None,
            user: params.get("user").cloned().unwrap_or_default(),
            database: params.get("database").map(|d| snowflake_name(d)),
            settings: Settings {
                time_zone: "UTC".into(),
                application_name: params.get("application_name").cloned().unwrap_or_default(),
                schema: Some("PUBLIC".into()),
            },
            kept: Settings::default(),
            begun: Settings::default(),
            process,
            transaction: Transaction::Idle,
            savepoints: Vec::new(),
            statements: HashMap::new(),
            portals: HashMap::new(),
            skipping: false,
        };
        if let Some(options) = params.get("options") {
            for option in options.split_whitespace() {
                let option = option.trim_start_matches("-c").trim_start_matches("--");
                if let Some(path) = option.strip_prefix("search_path=") {
                    session.settings.schema = first_schema(path);
                }
            }
        }
        if minor > 0 {
            let unrecognized: Vec<&str> = params
                .keys()
                .filter(|k| k.starts_with("_pq_."))
                .map(String::as_str)
                .collect();
            session.out.negotiate_protocol(0, &unrecognized);
        }
        if !before(deadline, session.authenticate(secure)).await? {
            return Ok(());
        }
        match session.expires {
            Some(expires) => tokio::time::timeout_at(expires + REFUSAL_LINGER, session.run())
                .await
                .unwrap_or(Ok(())),
            None => session.run().await,
        }
    }

    async fn fatal(&mut self, code: &str, message: &str) -> std::io::Result<bool> {
        self.out.error("FATAL", code, message);
        self.out.flush(&mut self.stream).await?;
        Ok(false)
    }

    async fn authenticate(&mut self, secure: bool) -> std::io::Result<bool> {
        if self.shared.tenancy.is_some() {
            if self.shared.tls.is_some() && !secure {
                return self
                    .fatal(
                        "28000",
                        "superheavy: this server requires TLS (sslmode=require)",
                    )
                    .await;
            }
            self.out.authentication(3);
            self.out.flush(&mut self.stream).await?;
            let password = match protocol::read(&mut self.stream).await? {
                Some(Frontend::Password(p)) => p,
                _ => return Ok(false),
            };
            let verified = self
                .shared
                .tenancy
                .as_ref()
                .expect("checked above")
                .verifier
                .verify(&password);
            let slots = &self.shared.tenancy.as_ref().expect("checked above").slots;
            match verified {
                Ok(verified) => {
                    if let Some(slots) = slots {
                        match slots.claim(&verified.tenant) {
                            Some(slot) => self.slot = Some(slot),
                            None => {
                                return self
                                    .fatal(
                                        "53300",
                                        "superheavy: too many connections for this tenant",
                                    )
                                    .await;
                            }
                        }
                    }
                    self.expires = verified.expires.and_then(|at| {
                        Instant::now()
                            .checked_add(at.duration_since(SystemTime::now()).unwrap_or_default())
                    });
                    self.token = Some(password);
                    self.tenant = Some(verified.tenant);
                }
                Err(refusal) => {
                    return self.fatal("28P01", &format!("superheavy: {refusal}")).await;
                }
            }
        }
        self.out.authentication(0);
        let statuses = [
            ("server_version", SERVER_VERSION.to_owned()),
            ("server_encoding", "UTF8".into()),
            ("client_encoding", "UTF8".into()),
            ("DateStyle", "ISO, MDY".into()),
            ("IntervalStyle", "postgres".into()),
            ("TimeZone", self.settings.time_zone.clone()),
            ("integer_datetimes", "on".into()),
            ("standard_conforming_strings", "on".into()),
            ("is_superuser", "off".into()),
            ("default_transaction_read_only", "on".into()),
            ("in_hot_standby", "off".into()),
            ("application_name", self.settings.application_name.clone()),
            ("session_authorization", self.user.clone()),
        ];
        for (name, value) in statuses {
            self.out.parameter_status(name, &value);
        }
        self.out.backend_key(self.process, 0);
        self.out.ready(b'I');
        self.out.flush(&mut self.stream).await?;
        Ok(true)
    }

    async fn run(&mut self) -> std::io::Result<()> {
        loop {
            let read = protocol::read(&mut self.stream);
            let message = match self.expires {
                Some(expires) => tokio::select! {
                    message = read => message?,
                    () = tokio::time::sleep_until(expires) => {
                        self.out
                            .error("FATAL", "28000", &format!("superheavy: {}", Refusal::Expired));
                        let _ = tokio::time::timeout(
                            REFUSAL_LINGER,
                            self.out.flush(&mut self.stream),
                        )
                        .await;
                        return Ok(());
                    }
                },
                None => read.await?,
            };
            let Some(message) = message else {
                return Ok(());
            };
            if self.skipping && !matches!(message, Frontend::Sync | Frontend::Terminate) {
                continue;
            }
            match message {
                Frontend::Query(sql) => {
                    self.portals.remove("");
                    self.statements.remove("");
                    if !self.simple(&sql).await {
                        return self.out.flush(&mut self.stream).await;
                    }
                    self.out.ready(self.transaction.status());
                    self.out.flush(&mut self.stream).await?;
                }
                Frontend::Parse { name, sql, types } => match self.parse(&sql, &types) {
                    Ok(prepared) => {
                        if !name.is_empty() && self.statements.contains_key(&name) {
                            self.fail((
                                "42P05",
                                format!("prepared statement \"{name}\" already exists"),
                            ));
                        } else {
                            self.statements.insert(name, Arc::new(prepared));
                            self.out.parse_complete();
                        }
                    }
                    Err(failure) => self.fail(failure),
                },
                Frontend::Bind {
                    portal,
                    statement,
                    formats,
                    values,
                    results,
                } => match self.bind(&statement, &formats, &values, results) {
                    Ok(bound) => {
                        self.portals.insert(portal, bound);
                        self.out.bind_complete();
                    }
                    Err(failure) => self.fail(failure),
                },
                Frontend::Describe { portal, name } => {
                    if let Err(failure) = self.describe(portal, &name) {
                        self.fail(failure);
                    }
                }
                Frontend::Execute { portal, max_rows } => {
                    match self.execute(&portal, max_rows).await {
                        Ok(true) => {}
                        Ok(false) => return self.out.flush(&mut self.stream).await,
                        Err(failure) => self.fail(failure),
                    }
                }
                Frontend::Close { portal, name } => {
                    if portal {
                        self.portals.remove(&name);
                    } else {
                        self.statements.remove(&name);
                    }
                    self.out.close_complete();
                }
                Frontend::Sync => {
                    self.skipping = false;
                    self.out.ready(self.transaction.status());
                    self.out.flush(&mut self.stream).await?;
                }
                Frontend::Flush => self.out.flush(&mut self.stream).await?,
                Frontend::Terminate => return Ok(()),
                Frontend::Password(_) | Frontend::Other => {
                    self.fatal("08P01", "unexpected message").await?;
                    return Ok(());
                }
            }
            if self.out.len() >= FLUSH_BYTES {
                self.out.flush(&mut self.stream).await?;
            }
        }
    }

    fn fail(&mut self, (code, message): Failure) {
        self.out.error("ERROR", code, &message);
        if self.transaction == Transaction::Open {
            self.transaction = Transaction::Failed;
        }
        self.skipping = true;
    }

    async fn simple(&mut self, sql: &str) -> bool {
        let statements = split(sql);
        if statements.is_empty() {
            self.out.empty_query();
            return true;
        }
        for statement in statements {
            let prepared = match self.parse(statement, &[]) {
                Ok(p) => Arc::new(p),
                Err(failure) => {
                    self.fail(failure);
                    self.skipping = false;
                    return true;
                }
            };
            let mut portal = Portal {
                statement: prepared,
                values: Vec::new(),
                results: Vec::new(),
                pending: None,
                tag: String::new(),
            };
            match self.run_portal(&mut portal).await {
                Ok(()) => {}
                Err(Some(failure)) => {
                    self.fail(failure);
                    self.skipping = false;
                    return true;
                }
                Err(None) => return false,
            }
            if let Some(fields) = &portal.statement.fields {
                self.out.row_description(fields, &[]);
            }
            for row in portal.pending.take().unwrap_or_default() {
                self.out.data_row(&row);
            }
            self.out.command_complete(&portal.tag);
        }
        true
    }

    fn parse(&self, sql: &str, declared: &[u32]) -> Result<Prepared, Failure> {
        let command = command(sql);
        if let Command::Refuse(code, message) = &command {
            return Err((code, message.clone()));
        }
        let placeholders = bind::placeholders(sql).map_err(refused)?;
        let types = if command == Command::Mirror {
            bind::types(sql, &placeholders, declared).map_err(refused)?
        } else if placeholders.count > 0 || !declared.is_empty() {
            return Err(("0A000", "this statement takes no parameters".into()));
        } else {
            Vec::new()
        };
        let output = match &command {
            Command::Mirror => {
                let values: Vec<Bound> = types.iter().map(|t| bind::representative(*t)).collect();
                let bound = bind::bind(sql, &placeholders, &values).map_err(refused)?;
                Some(
                    self.shared
                        .router
                        .prepare(&bound, &self.app_session())
                        .map_err(refused)?,
                )
            }
            _ => None,
        };
        let fields = match &command {
            Command::Mirror => output.as_deref().map(fields),
            Command::Show(setting) => Some(vec![text_field(setting.name())]),
            Command::Functions(functions) => {
                Some(functions.iter().map(|f| text_field(f.column())).collect())
            }
            _ => None,
        };
        Ok(Prepared {
            sql: sql.to_owned(),
            command,
            placeholders,
            types,
            output,
            fields,
        })
    }

    fn bind(
        &self,
        statement: &str,
        formats: &[i16],
        values: &[Option<Vec<u8>>],
        results: Vec<i16>,
    ) -> Result<Portal, Failure> {
        let prepared = self.statements.get(statement).cloned().ok_or_else(|| {
            (
                "26000",
                format!("prepared statement \"{statement}\" does not exist"),
            )
        })?;
        if values.len() != prepared.types.len() {
            return Err((
                "08P01",
                format!(
                    "bind message supplies {} parameters, but the statement requires {}",
                    values.len(),
                    prepared.types.len()
                ),
            ));
        }
        if formats.len() > 1 && formats.len() != values.len() {
            return Err(("08P01", "parameter format count mismatch".into()));
        }
        let columns = prepared.fields.as_ref().map_or(0, Vec::len);
        if results.len() > 1 && results.len() != columns {
            return Err(("08P01", "result format count mismatch".into()));
        }
        let decoded = values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                bind::decode(
                    prepared.types[i],
                    protocol::format_of(formats, i),
                    v.as_deref(),
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| ("22P02", e))?;
        Ok(Portal {
            statement: prepared,
            values: decoded,
            results,
            pending: None,
            tag: String::new(),
        })
    }

    fn describe(&mut self, portal: bool, name: &str) -> Result<(), Failure> {
        let (statement, results) = if portal {
            let p = self
                .portals
                .get(name)
                .ok_or_else(|| ("34000", format!("portal \"{name}\" does not exist")))?;
            (p.statement.clone(), p.results.clone())
        } else {
            let s = self.statements.get(name).cloned().ok_or_else(|| {
                (
                    "26000",
                    format!("prepared statement \"{name}\" does not exist"),
                )
            })?;
            self.out.parameter_description(&s.types);
            (s, Vec::new())
        };
        match &statement.fields {
            Some(fields) => self.out.row_description(fields, &results),
            None => self.out.no_data(),
        }
        Ok(())
    }

    async fn execute(&mut self, name: &str, max_rows: i32) -> Result<bool, Failure> {
        let Some(mut portal) = self.portals.remove(name) else {
            return Err(("34000", format!("portal \"{name}\" does not exist")));
        };
        if portal.pending.is_none() {
            match self.run_portal(&mut portal).await {
                Ok(()) => {}
                Err(Some(failure)) => return Err(failure),
                Err(None) => return Ok(false),
            }
        } else if portal.statement.command == Command::Mirror && !self.authorized() {
            return Ok(false);
        }
        let pending = portal.pending.as_mut().expect("the portal ran");
        let limit = usize::try_from(max_rows).ok().filter(|n| *n > 0);
        let mut sent = 0;
        while limit.is_none_or(|n| sent < n) {
            let Some(row) = pending.pop_front() else {
                break;
            };
            self.out.data_row(&row);
            sent += 1;
            if self.out.len() >= FLUSH_BYTES {
                let _ = self.out.flush(&mut self.stream).await;
            }
        }
        if pending.is_empty() || portal.statement.fields.is_none() {
            let tag = if portal.statement.fields.is_some() && portal.tag.starts_with("SELECT") {
                format!("SELECT {sent}")
            } else {
                portal.tag.clone()
            };
            self.out.command_complete(&tag);
        } else {
            self.out.portal_suspended();
        }
        self.portals.insert(name.to_owned(), portal);
        Ok(true)
    }

    fn app_session(&self) -> AppSession<'_> {
        AppSession {
            database: self.database.as_deref(),
            schema: self.settings.schema.as_deref(),
            time_zone: &self.settings.time_zone,
        }
    }

    fn restore(&mut self, settings: Settings) {
        let before = std::mem::replace(&mut self.settings, settings);
        if before.time_zone != self.settings.time_zone {
            self.out
                .parameter_status(Setting::TimeZone.name(), &self.settings.time_zone);
        }
        if before.application_name != self.settings.application_name {
            self.out.parameter_status(
                Setting::ApplicationName.name(),
                &self.settings.application_name,
            );
        }
    }

    fn authorized(&mut self) -> bool {
        let Some(tenancy) = &self.shared.tenancy else {
            return true;
        };
        match tenancy
            .verifier
            .verify(self.token.as_deref().unwrap_or_default())
        {
            Ok(_) => true,
            Err(refusal) => {
                self.out
                    .error("FATAL", "28000", &format!("superheavy: {refusal}"));
                false
            }
        }
    }

    async fn run_portal(&mut self, portal: &mut Portal) -> Result<(), Option<Failure>> {
        let statement = portal.statement.clone();
        if self.transaction == Transaction::Failed
            && !matches!(
                statement.command,
                Command::Commit | Command::Rollback | Command::RollbackTo(_)
            )
        {
            return Err(Some((
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block"
                    .into(),
            )));
        }
        let mut rows = VecDeque::new();
        let tag = match &statement.command {
            Command::Mirror => {
                if !self.authorized() {
                    return Err(None);
                }
                let bound = bind::bind(&statement.sql, &statement.placeholders, &portal.values)
                    .map_err(|e| Some(refused(e)))?;
                let (output, batches) = self.answer(&bound).await.map_err(Some)?;
                let described = statement.output.as_deref().unwrap_or_default();
                let same = output.len() == described.len()
                    && output
                        .iter()
                        .zip(described)
                        .all(|(a, b)| PgType::of(a.ty) == PgType::of(b.ty));
                if !same {
                    return Err(Some((
                        "0A000",
                        "superheavy: the statement's result types changed since it was described"
                            .into(),
                    )));
                }
                rows = rows_of(&output, &batches, &portal.results)?;
                format!("SELECT {}", rows.len())
            }
            Command::Begin => {
                if self.transaction == Transaction::Idle {
                    self.begun = self.settings.clone();
                    self.kept = self.settings.clone();
                }
                self.transaction = Transaction::Open;
                "BEGIN".into()
            }
            Command::Commit => {
                let (tag, settings) = match self.transaction {
                    Transaction::Idle => ("COMMIT", None),
                    Transaction::Open => ("COMMIT", Some(self.kept.clone())),
                    Transaction::Failed => ("ROLLBACK", Some(self.begun.clone())),
                };
                if let Some(settings) = settings {
                    self.restore(settings);
                }
                self.transaction = Transaction::Idle;
                self.savepoints.clear();
                tag.into()
            }
            Command::Rollback => {
                if self.transaction != Transaction::Idle {
                    self.restore(self.begun.clone());
                }
                self.transaction = Transaction::Idle;
                self.savepoints.clear();
                "ROLLBACK".into()
            }
            Command::Savepoint(name) => {
                if self.transaction == Transaction::Idle {
                    return Err(Some((
                        "25P01",
                        "SAVEPOINT can only be used in transaction blocks".into(),
                    )));
                }
                self.savepoints.push(Savepoint {
                    name: name.clone(),
                    settings: self.settings.clone(),
                    kept: self.kept.clone(),
                });
                "SAVEPOINT".into()
            }
            Command::Release(name) | Command::RollbackTo(name) => {
                let Some(at) = self.savepoints.iter().rposition(|s| s.name == *name) else {
                    return Err(Some((
                        "3B001",
                        format!("savepoint \"{name}\" does not exist"),
                    )));
                };
                if matches!(statement.command, Command::Release(_)) {
                    self.savepoints.truncate(at);
                    "RELEASE".into()
                } else {
                    self.savepoints.truncate(at + 1);
                    let savepoint = &self.savepoints[at];
                    let (settings, kept) = (savepoint.settings.clone(), savepoint.kept.clone());
                    self.kept = kept;
                    self.restore(settings);
                    self.transaction = Transaction::Open;
                    "ROLLBACK".into()
                }
            }
            Command::Set { local, settings } => {
                let applies = !local || self.transaction != Transaction::Idle;
                for (setting, value) in settings.iter().filter(|_| applies) {
                    self.settings.assign(*setting, value);
                    if !local {
                        self.kept.assign(*setting, value);
                    }
                    if setting.reported() {
                        self.out.parameter_status(setting.name(), value);
                    }
                }
                "SET".into()
            }
            Command::Show(setting) => {
                let value = self.setting(*setting);
                rows.push_back(vec![Some(value.into_bytes())]);
                "SHOW".into()
            }
            Command::Functions(functions) => {
                let row = functions
                    .iter()
                    .map(|f| Some(self.function(*f).into_bytes()))
                    .collect();
                rows.push_back(row);
                "SELECT 1".into()
            }
            Command::Discard => {
                self.statements.retain(|name, _| name.is_empty());
                "DISCARD ALL".into()
            }
            Command::Refuse(code, message) => return Err(Some((code, message.clone()))),
        };
        portal.pending = Some(rows);
        portal.tag = tag;
        Ok(())
    }

    async fn answer(&self, sql: &str) -> Result<(Vec<OutputColumn>, Vec<RecordBatch>), Failure> {
        let session = self.app_session();
        let answer = match (&self.shared.tenancy, &self.tenant) {
            (None, _) => {
                self.shared
                    .router
                    .answer(sql, &session, |sql, _| Ok(sql.to_owned()))
                    .await
            }
            (Some(tenancy), Some(tenant)) => {
                self.shared
                    .router
                    .answer(sql, &session, |sql, relations| {
                        scope::scope(sql, relations, |t| tenancy.column(t), tenant)
                    })
                    .await
            }
            (Some(_), None) => Err("tenant_unknown".into()),
        }
        .map_err(refused)?;
        Ok((answer.output, answer.batches))
    }

    fn setting(&self, setting: Setting) -> String {
        match setting {
            Setting::ApplicationName => self.settings.application_name.clone(),
            Setting::ClientEncoding | Setting::ServerEncoding => "UTF8".into(),
            Setting::DateStyle => "ISO, MDY".into(),
            Setting::ExtraFloatDigits => "1".into(),
            Setting::IntervalStyle => "postgres".into(),
            Setting::TimeZone => self.settings.time_zone.clone(),
            Setting::SearchPath => self.settings.schema.clone().unwrap_or_default(),
            Setting::StandardConformingStrings | Setting::IntegerDatetimes => "on".into(),
            Setting::StatementTimeout
            | Setting::LockTimeout
            | Setting::IdleInTransactionTimeout => "0".into(),
            Setting::ByteaOutput => "hex".into(),
            Setting::TransactionIsolation => "read committed".into(),
            Setting::TransactionReadOnly => "on".into(),
            Setting::ServerVersion => SERVER_VERSION.into(),
            Setting::IsSuperuser => "off".into(),
            Setting::MaxIdentifierLength => "63".into(),
        }
    }

    fn function(&self, function: Function) -> String {
        match function {
            Function::Version => format!("PostgreSQL {SERVER_VERSION} (Superheavy)"),
            Function::CurrentSchema => self.settings.schema.clone().unwrap_or_default(),
            Function::CurrentDatabase => self.database.clone().unwrap_or_default(),
            Function::CurrentUser => self.user.clone(),
            Function::BackendPid => self.process.to_string(),
        }
    }
}

fn rows_of(
    output: &[OutputColumn],
    batches: &[RecordBatch],
    formats: &[i16],
) -> Result<VecDeque<Row>, Option<Failure>> {
    rows(output, batches, formats)
        .map(VecDeque::from)
        .map_err(|e| Some(refused(e)))
}

fn text_field(name: &str) -> Field {
    Field {
        name: name.to_owned(),
        oid: encode::TEXT,
        size: -1,
    }
}

fn refused(reason: String) -> Failure {
    let kind = reason.split(':').next().unwrap_or_default();
    let code = match kind {
        "stale"
        | "write_fence"
        | "policy_unknown"
        | "mirror_unreadable"
        | "mirror_changed"
        | "state_changed"
        | "source_clock_unknown"
        | "unmirrored" => "55000",
        "tenant_column" | "tenant_unknown" | "policy_row_access" | "policy_live"
        | "mirror_columns" => "42501",
        "bind" | "invalid bind value for type 0" => "22P02",
        "engine_error" | "encode" => "XX000",
        "temporal_text" => "22007",
        _ => "0A000",
    };
    (
        code,
        format!("superheavy cannot answer this statement from the mirror: {reason}"),
    )
}

fn split(sql: &str) -> Vec<&str> {
    use sqlparser::tokenizer::{Token, Tokenizer};
    let Ok(tokens) =
        Tokenizer::new(&sqlparser::dialect::SnowflakeDialect {}, sql).tokenize_with_location()
    else {
        return vec![sql.trim()]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect();
    };
    let mut statements = Vec::new();
    let mut start = 0;
    for token in tokens {
        if token.token == Token::SemiColon
            && let Some(at) = text::range(sql, token.span)
        {
            statements.push(&sql[start..at.start]);
            start = at.end;
        }
    }
    statements.push(&sql[start..]);
    statements
        .into_iter()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect()
}
