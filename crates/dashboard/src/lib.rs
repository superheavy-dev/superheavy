//! The front door's read-only dashboard: one page compiled into the binary, and `/api/status`.
//!
//! Nothing it serves carries SQL, literals, credentials, client addresses or store locations:
//! only counts, fallback keys from the fixed list [superheavy_telemetry::fallback] gives,
//! whether the bypass is on, the mirrored tables' names and freshness, and the savings range
//! of the estimate's CSV.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::header::{
    ALLOW, CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, HOST, REFERRER_POLICY,
    X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Empty, Full, Limited};
use hyper::body::Incoming;
use hyper_util::rt::{TokioIo, TokioTimer};
use ipnet::IpNet;
use serde_json::{Value, json};
use superheavy_core::{
    Bypass, Catalog, FileCatalog, ObjectStore, SourceId, SourceInstant, TableRef, TableState,
    Watermark,
};
use superheavy_telemetry::{Fallbacks, fallback_key};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;

/// How long a connection may take from accept to the end of its one response, its request
/// headers included.
pub const DEADLINE: Duration = Duration::from_secs(10);

/// The most connections served at once; later ones are closed on accept.
pub const MAX_CONNECTIONS: usize = 64;

/// How long one reading of the mirror's catalog and the estimate stays in use.
pub const REFRESH: Duration = Duration::from_secs(10);

/// The most fallback keys `/api/status` lists.
pub const TOP_FALLBACKS: usize = 10;

/// How long `/api/status` waits for the DNS answer naming the other servers and for their
/// statuses, together. A server that answers later is left out of that answer.
pub const PEER_DEADLINE: Duration = Duration::from_millis(800);

/// The most addresses one `/api/status` asks for their status. Servers past it still count in
/// the `servers` total, as not reporting.
pub const MAX_PEERS: usize = 64;

const MAX_PEER_BYTES: usize = 1 << 20;
const MAX_OWN_ADDRESSES: usize = 16;

const READ_DEADLINE: Duration = Duration::from_secs(5);
const MAX_ESTIMATE_BYTES: u64 = 4 << 20;
const MAX_TABLES: usize = 1000;

const PAGE: &str = include_str!("page/index.html");
const SCRIPT: &str = include_str!("page/app.js");
const STYLE: &str = include_str!("page/app.css");

const POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

/// The mirror a front door answers from: its catalog and the source its tables are stored
/// under.
pub struct Mirror<S> {
    pub catalog: FileCatalog<S>,
    pub source: SourceId,
    /// While on, every Snowflake query goes live to Snowflake.
    pub bypass: Bypass,
}

/// The servers whose counts `/api/status` adds to this server's: every address a DNS name
/// resolves to, such as a Kubernetes headless Service's, each asked for `/api/status?local=1` on
/// one port. When the name resolves to IPv4 addresses, only those are asked, so a server with an
/// IPv4 and an IPv6 address counts once. It parses from `HOST:PORT`, where HOST is a DNS name,
/// such as `superheavy-peers.default.svc:8086`; addresses, schemes, paths and user names are
/// refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Peers(Lookup);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Lookup {
    Dns { host: String, port: u16 },
    Addresses(Vec<SocketAddr>),
}

impl Peers {
    /// Fixed addresses instead of a DNS name's.
    pub fn addresses(addresses: Vec<SocketAddr>) -> Self {
        Self(Lookup::Addresses(addresses))
    }

    async fn resolve(&self) -> std::io::Result<Vec<SocketAddr>> {
        let found: Vec<SocketAddr> = match &self.0 {
            Lookup::Dns { host, port } => tokio::net::lookup_host((host.as_str(), *port))
                .await?
                .collect(),
            Lookup::Addresses(addresses) => addresses.clone(),
        };
        let found: Vec<SocketAddr> = found.into_iter().map(canonical).collect();
        let v4 = found.iter().any(SocketAddr::is_ipv4);
        let mut addresses: Vec<SocketAddr> = Vec::new();
        for address in found {
            if address.is_ipv4() == v4 && !addresses.contains(&address) {
                addresses.push(address);
            }
        }
        Ok(addresses)
    }
}

fn canonical(address: SocketAddr) -> SocketAddr {
    SocketAddr::new(address.ip().to_canonical(), address.port())
}

fn numeric(label: &str) -> bool {
    match label
        .strip_prefix("0x")
        .or_else(|| label.strip_prefix("0X"))
    {
        Some(hex) => hex.bytes().all(|b| b.is_ascii_hexdigit()),
        None => label.bytes().all(|b| b.is_ascii_digit()),
    }
}

impl FromStr for Peers {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const FORM: &str = "write a DNS name and a port, such as superheavy-peers.default.svc:8086";
        let (host, port) = text.rsplit_once(':').ok_or(FORM)?;
        let port = Some(port)
            .filter(|p| (1..=5).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|p| p.parse::<u16>().ok())
            .filter(|p| *p != 0)
            .ok_or(FORM)?;
        let name = host.strip_suffix('.').unwrap_or(host);
        let label = |label: &str| {
            (1..=63).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        };
        if name.is_empty()
            || name.len() > 253
            || !name.split('.').all(label)
            || name.parse::<Ipv4Addr>().is_ok()
            || name.rsplit('.').next().is_some_and(numeric)
        {
            return Err(FORM);
        }
        Ok(Self(Lookup::Dns {
            host: host.to_owned(),
            port,
        }))
    }
}

pub struct Dashboard<S> {
    fallbacks: Arc<Fallbacks>,
    allow: Vec<IpNet>,
    mirror: Option<Mirror<S>>,
    estimate: Option<PathBuf>,
    peers: Option<Peers>,
    instance: String,
    reached_at: std::sync::Mutex<Vec<SocketAddr>>,
    started: Instant,
    cached: Mutex<Option<(Instant, Arc<Slow>)>>,
}

struct Counts {
    instance: Option<String>,
    uptime_seconds: u64,
    statements: Option<(u64, u64)>,
    fallbacks: Vec<(&'static str, u64)>,
    bypass: Option<bool>,
}

impl Counts {
    fn read(status: &Value) -> Option<Self> {
        let count = |value: &Value, key: &str| value.get(key).and_then(Value::as_u64);
        let statements = match status.get("statements")? {
            Value::Null => None,
            counts => Some((count(counts, "superheavy")?, count(counts, "snowflake")?)),
        };
        let fallbacks = match status.get("fallbacks")? {
            Value::Null => Vec::new(),
            Value::Array(list) => list
                .iter()
                .map(|f| {
                    Some((
                        fallback_key(f.get("reason")?.as_str()?)?,
                        count(f, "count")?,
                    ))
                })
                .collect::<Option<_>>()?,
            _ => return None,
        };
        let bypass = match status.get("bypass")? {
            Value::Null => None,
            on => Some(on.as_bool()?),
        };
        Some(Self {
            instance: status
                .get("instance")
                .and_then(Value::as_str)
                .map(str::to_owned),
            uptime_seconds: count(status, "uptime_seconds")?,
            statements,
            fallbacks,
            bypass,
        })
    }
}

struct Asked {
    found: Vec<SocketAddr>,
    answers: Vec<Counts>,
}

struct Slow {
    tables: Result<Vec<Value>, &'static str>,
    savings: Value,
}

impl<S: ObjectStore + Send + Sync + 'static> Dashboard<S> {
    /// A dashboard over a front door's counts that admits loopback peers and peers in ALLOW,
    /// with the tables of MIRROR, if any, and the savings range of the CSV at ESTIMATE, if any.
    pub fn new(
        fallbacks: Arc<Fallbacks>,
        allow: Vec<IpNet>,
        mirror: Option<Mirror<S>>,
        estimate: Option<PathBuf>,
    ) -> Self {
        Self {
            fallbacks,
            allow,
            mirror,
            estimate,
            peers: None,
            instance: instance(),
            reached_at: std::sync::Mutex::new(Vec::new()),
            started: Instant::now(),
            cached: Mutex::new(None),
        }
    }

    /// The same dashboard, whose `/api/status` adds the counts of the servers at PEERS to its
    /// own. Each peer must admit this server's address. `/api/status?local=1` still answers with
    /// this server's counts alone, every fallback key and an `instance` id, and asks no peer.
    /// `/api/status` asks every peer for that within [PEER_DEADLINE] and adds up the answers:
    /// statements and fallback keys summed, the bypass on when it is on at any server, the
    /// uptime of the longest-running server, and `servers`, how many servers answered of how
    /// many were found (`total` is null when the name did not resolve). Tables and savings stay
    /// this server's: every server reads the same catalog and estimate.
    pub fn with_peers(mut self, peers: Peers) -> Self {
        self.peers = Some(peers);
        self
    }

    /// Whether a peer at IP may connect: loopback, or inside a network of ALLOW.
    pub fn admits(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        ip.is_loopback() || self.allow.iter().any(|net| net.contains(&ip))
    }

    /// This server's status. `statements` and `fallbacks` count the driver statements
    /// Superheavy routed since start, and are null without a `[copy]` table, when nothing is
    /// routed.
    pub async fn status(&self) -> Value {
        self.report(TOP_FALLBACKS).await
    }

    async fn api_status(&self, local: bool) -> Value {
        match (&self.peers, local) {
            (_, true) => {
                let mut status = self.counts(usize::MAX).await;
                status["instance"] = json!(self.instance);
                status
            }
            (None, false) => self.status().await,
            (Some(peers), false) => self.combined(peers).await,
        }
    }

    async fn combined(&self, peers: &Peers) -> Value {
        let (mut status, asked) =
            tokio::join!(self.report(usize::MAX), ask(peers, self.addresses()));
        let mut mine = Counts::read(&status).expect("a server reads its own status");
        mine.instance = Some(self.instance.clone());
        let mut servers = vec![mine];
        let (found, answers) = match asked {
            Some(asked) => (Some(asked.found), asked.answers),
            None => (None, Vec::new()),
        };
        for counts in answers {
            let Some(id) = &counts.instance else {
                continue;
            };
            if *id != self.instance && !servers.iter().any(|s| s.instance.as_ref() == Some(id)) {
                servers.push(counts);
            }
        }
        let own = self.addresses();
        let counted = servers.iter().any(|s| s.statements.is_some());
        let (served, live) = servers
            .iter()
            .filter_map(|s| s.statements)
            .fold((0u64, 0u64), |(served, live), (s, l)| {
                (served.saturating_add(s), live.saturating_add(l))
            });
        let mut reasons: BTreeMap<&'static str, u64> = BTreeMap::new();
        for &(key, count) in servers.iter().flat_map(|s| &s.fallbacks) {
            let sum = reasons.entry(key).or_default();
            *sum = sum.saturating_add(count);
        }
        let mut reasons: Vec<(&'static str, u64)> = reasons.into_iter().collect();
        reasons.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        status["uptime_seconds"] = json!(servers.iter().map(|s| s.uptime_seconds).max());
        status["statements"] = statements(counted, served, live);
        status["fallbacks"] = fallback_list(counted, &reasons, TOP_FALLBACKS);
        status["bypass"] = json!(
            servers
                .iter()
                .filter_map(|s| s.bypass)
                .reduce(|a, b| a || b)
        );
        status["servers"] = json!({
            "reporting": servers.len(),
            "total": found.map(|found| {
                let others = found.iter().filter(|a| !own.contains(a)).count();
                let unseen_self = others == found.len() && others > MAX_PEERS;
                others + usize::from(!unseen_self)
            }),
        });
        status
    }

    async fn report(&self, top: usize) -> Value {
        let (mut status, slow) = tokio::join!(self.counts(top), self.slow());
        status["savings"] = slow.savings.clone();
        status["tables"] = json!(slow.tables.as_ref().ok());
        status["tables_error"] = json!(slow.tables.as_ref().err());
        status
    }

    async fn counts(&self, top: usize) -> Value {
        let totals = self.fallbacks.totals();
        let bypass = self.mirror.as_ref().map(|mirror| mirror.bypass.is_on());
        let counted = self.mirror.is_some();
        json!({
            "version": env!("CARGO_PKG_VERSION"),
            "uptime_seconds": self.started.elapsed().as_secs(),
            "statements": statements(counted, totals.served, totals.live),
            "fallbacks": fallback_list(counted, &totals.fallbacks, top),
            "bypass": bypass,
        })
    }

    fn reached(&self, address: SocketAddr) {
        let address = canonical(address);
        let mut reached = self
            .reached_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !reached.contains(&address) && reached.len() < MAX_OWN_ADDRESSES {
            reached.push(address);
        }
    }

    fn addresses(&self) -> Vec<SocketAddr> {
        self.reached_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    async fn slow(&self) -> Arc<Slow> {
        let mut cached = self.cached.lock().await;
        if let Some((at, slow)) = cached.as_ref()
            && at.elapsed() < REFRESH
        {
            return slow.clone();
        }
        let tables = match &self.mirror {
            None => Ok(Vec::new()),
            Some(mirror) => tokio::time::timeout(READ_DEADLINE, tables(mirror))
                .await
                .unwrap_or(Err("reading the copy's catalog took longer than 5 s")),
        };
        let savings = match &self.estimate {
            None => Value::Null,
            Some(path) => savings(path).await,
        };
        let slow = Arc::new(Slow { tables, savings });
        *cached = Some((Instant::now(), slow.clone()));
        slow
    }
}

fn statements(counted: bool, served: u64, live: u64) -> Value {
    let routed = served as f64 + live as f64;
    json!(counted.then(|| json!({
        "superheavy": served,
        "snowflake": live,
        "hit_rate": (routed > 0.0).then(|| served as f64 / routed),
    })))
}

fn fallback_list(counted: bool, fallbacks: &[(&'static str, u64)], top: usize) -> Value {
    json!(counted.then(|| {
        fallbacks
            .iter()
            .take(top)
            .map(|(reason, count)| json!({ "reason": reason, "count": count }))
            .collect::<Vec<_>>()
    }))
}

fn instance() -> String {
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u32(std::process::id());
    format!("{:016x}", hasher.finish())
}

async fn ask(peers: &Peers, own: Vec<SocketAddr>) -> Option<Asked> {
    let deadline = Instant::now() + PEER_DEADLINE;
    let found = tokio::time::timeout_at(deadline, peers.resolve())
        .await
        .ok()?
        .ok()?;
    let mut asking = JoinSet::new();
    for &address in found
        .iter()
        .filter(|address| !own.contains(address))
        .take(MAX_PEERS)
    {
        asking.spawn(ask_one(address));
    }
    let mut answers = Vec::new();
    while let Ok(Some(answer)) = tokio::time::timeout_at(deadline, asking.join_next()).await {
        if let Ok(Some(counts)) = answer {
            answers.push(counts);
        }
    }
    Some(Asked { found, answers })
}

async fn ask_one(address: SocketAddr) -> Option<Counts> {
    let stream = TcpStream::connect(address).await.ok()?;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake::<_, Empty<Bytes>>(TokioIo::new(stream))
            .await
            .ok()?;
    let request = Request::get("/api/status?local=1")
        .header(HOST, address.to_string())
        .body(Empty::new())
        .ok()?;
    let exchange = async move {
        let response = sender.send_request(request).await.ok()?;
        drop(sender);
        if response.status() != StatusCode::OK {
            return None;
        }
        let body = Limited::new(response.into_body(), MAX_PEER_BYTES)
            .collect()
            .await
            .ok()?
            .to_bytes();
        Counts::read(&serde_json::from_slice(&body).ok()?)
    };
    tokio::join!(connection, exchange).1
}

async fn tables<S: ObjectStore + Send + Sync>(
    mirror: &Mirror<S>,
) -> Result<Vec<Value>, &'static str> {
    const UNREADABLE: &str = "the copy's catalog cannot be read";
    let entries = mirror.catalog.tables().await.map_err(|_| UNREADABLE)?;
    let mut tables: Vec<TableRef> = entries
        .into_iter()
        .filter_map(|(_, table)| table.ok())
        .filter(|table| table.source == mirror.source)
        .collect();
    tables.sort_by(|a, b| a.path.cmp(&b.path));
    tables.truncate(MAX_TABLES);
    let mut out = Vec::with_capacity(tables.len());
    for table in &tables {
        let Some(reading) = mirror
            .catalog
            .reading(table)
            .await
            .map_err(|_| UNREADABLE)?
        else {
            continue;
        };
        out.push(freshness(reading.state(), &reading.watermark()));
    }
    Ok(out)
}

fn instant(at: SourceInstant) -> Option<String> {
    jiff::Timestamp::from_nanosecond(i128::from(at.0))
        .ok()
        .map(|t| t.round(jiff::Unit::Second).unwrap_or(t).to_string())
}

/// What `/api/status` says of one mirrored table: its name, its state, its rows, and the source
/// instants of its copy's read, of the latest read that found the mirror equal to the source,
/// and of the first change seen since.
pub fn freshness(state: &TableState, watermark: &Watermark) -> Value {
    let name = state
        .table
        .path
        .iter()
        .map(|ident| ident.0.as_str())
        .collect::<Vec<_>>()
        .join(".");
    let label = match (&state.copy, &state.copying) {
        (None, Some(_)) => "copying",
        (None, None) => "not_copied",
        (Some(_), _) if state.changed_at.is_some() || state.fenced() => "changed",
        (Some(_), Some(_)) => "copying",
        (Some(_), None) => "confirmed",
    };
    let confirmed_at = match watermark {
        Watermark::Copied { equal_at, .. } => equal_at.last().copied().and_then(instant),
        Watermark::Unknown { .. } => None,
    };
    json!({
        "table": name,
        "state": label,
        "rows": state.copy.as_ref().map(|copy| copy.rows),
        "copied_at": state.copy.as_ref().and_then(|copy| instant(copy.read_at)),
        "confirmed_at": confirmed_at,
        "changed_at": state
            .changed_at
            .into_iter()
            .chain(state.write_fence.filter(|_| state.fenced()))
            .min()
            .and_then(instant),
    })
}

/// The net savings range a month from the CSV `superheavy estimate` writes, and its lookback in
/// days; only those numbers are read from it.
pub fn estimate_savings(csv: &str) -> Value {
    let mut figures = [None; 3];
    for line in csv.lines() {
        let mut fields = line.splitn(4, ',');
        let (Some(section), Some(item), Some(value)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let slot = match (section, item) {
            ("savings", "net_low_usd_per_month") => 0,
            ("savings", "net_high_usd_per_month") => 1,
            ("input", "lookback_days") => 2,
            _ => continue,
        };
        figures[slot] = value.parse::<f64>().ok().filter(|v| v.is_finite());
    }
    match figures {
        [Some(low), Some(high), days] => json!({
            "net_low_usd_per_month": low,
            "net_high_usd_per_month": high,
            "lookback_days": days,
        }),
        _ => Value::Null,
    }
}

async fn savings(path: &PathBuf) -> Value {
    let Ok(file) = tokio::fs::File::open(path).await else {
        return Value::Null;
    };
    let mut text = String::new();
    match file
        .take(MAX_ESTIMATE_BYTES)
        .read_to_string(&mut text)
        .await
    {
        Ok(_) => estimate_savings(&text),
        Err(_) => Value::Null,
    }
}

/// Serves the dashboard on LISTENER until the process ends: one request per connection, each
/// connection closed at [DEADLINE], and at most [MAX_CONNECTIONS] at once.
pub async fn serve<S: ObjectStore + Send + Sync + 'static>(
    listener: TcpListener,
    dashboard: Arc<Dashboard<S>>,
) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let Ok((stream, peer)) = listener.accept().await else {
            continue;
        };
        if let Ok(address) = stream.local_addr() {
            dashboard.reached(address);
        }
        if !dashboard.admits(peer.ip()) {
            continue;
        }
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let dashboard = dashboard.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                let dashboard = dashboard.clone();
                async move { Ok::<_, Infallible>(answer(&request, &dashboard).await) }
            });
            let connection = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(DEADLINE)
                .keep_alive(false)
                .max_buf_size(16 << 10)
                .serve_connection(TokioIo::new(stream), service);
            let _ = tokio::time::timeout(DEADLINE, connection).await;
            drop(slot);
        });
    }
}

async fn answer<S: ObjectStore + Send + Sync + 'static>(
    request: &Request<Incoming>,
    dashboard: &Dashboard<S>,
) -> Response<Full<Bytes>> {
    if request.method() != Method::GET {
        let mut response = reply(
            StatusCode::METHOD_NOT_ALLOWED,
            "text/plain; charset=utf-8",
            Bytes::from_static(b"only GET\n"),
        );
        response
            .headers_mut()
            .insert(ALLOW, http::HeaderValue::from_static("GET"));
        return response;
    }
    if !authority_allowed(request) {
        return reply(
            StatusCode::MISDIRECTED_REQUEST,
            "text/plain; charset=utf-8",
            Bytes::from_static(b"reach the dashboard by IP address or localhost\n"),
        );
    }
    match request.uri().path() {
        "/" => reply(
            StatusCode::OK,
            "text/html; charset=utf-8",
            Bytes::from_static(PAGE.as_bytes()),
        ),
        "/app.js" => reply(
            StatusCode::OK,
            "text/javascript; charset=utf-8",
            Bytes::from_static(SCRIPT.as_bytes()),
        ),
        "/app.css" => reply(
            StatusCode::OK,
            "text/css; charset=utf-8",
            Bytes::from_static(STYLE.as_bytes()),
        ),
        "/api/status" => {
            let local = request
                .uri()
                .query()
                .is_some_and(|query| query.split('&').any(|pair| pair == "local=1"));
            reply(
                StatusCode::OK,
                "application/json",
                Bytes::from(dashboard.api_status(local).await.to_string()),
            )
        }
        _ => reply(
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            Bytes::from_static(b"not found\n"),
        ),
    }
}

fn authority_allowed<B>(request: &Request<B>) -> bool {
    let mut hosts = request.headers().get_all(HOST).iter();
    let (Some(host), None) = (hosts.next(), hosts.next()) else {
        return false;
    };
    let Ok(host) = host.to_str() else {
        return false;
    };
    request
        .uri()
        .authority()
        .is_none_or(|authority| authority.as_str().eq_ignore_ascii_case(host))
        && names_this_host(host)
}

/// Whether an HTTP authority names a host by IP address or as `localhost`, with an optional
/// port. A browser sends any other name when a page under that name reaches the dashboard,
/// such as one whose DNS answer was switched to the dashboard's address.
pub fn names_this_host(authority: &str) -> bool {
    let (named, port) = match authority.strip_prefix('[') {
        Some(rest) => match rest.split_once(']') {
            Some((v6, port)) => (v6.parse::<std::net::Ipv6Addr>().is_ok(), port),
            None => return false,
        },
        None => {
            let (host, port) = authority
                .find(':')
                .map_or((authority, ""), |at| authority.split_at(at));
            (
                host.eq_ignore_ascii_case("localhost")
                    || host.parse::<std::net::Ipv4Addr>().is_ok(),
                port,
            )
        }
    };
    let port_ok = port.is_empty()
        || port.strip_prefix(':').is_some_and(|p| {
            !p.is_empty() && p.len() <= 5 && p.bytes().all(|b| b.is_ascii_digit())
        });
    named && port_ok
}

fn reply(status: StatusCode, content_type: &'static str, body: Bytes) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, content_type)
        .header(CACHE_CONTROL, "no-store")
        .header(CONTENT_SECURITY_POLICY, POLICY)
        .header(X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(X_FRAME_OPTIONS, "DENY")
        .header(REFERRER_POLICY, "no-referrer")
        .body(Full::new(body))
        .expect("a status and static headers make a response")
}
