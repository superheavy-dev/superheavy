//! The front door's read-only dashboard: one page compiled into the binary, and `/api/status`.
//!
//! Nothing it serves carries SQL, literals, credentials, client addresses or store locations:
//! only counts, fallback keys from the fixed list [superheavy_telemetry::fallback] gives,
//! whether the bypass is on, the mirrored tables' names and freshness, and the savings range
//! of the estimate's CSV.

use std::convert::Infallible;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::header::{
    ALLOW, CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, HOST, REFERRER_POLICY,
    X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::rt::{TokioIo, TokioTimer};
use ipnet::IpNet;
use serde_json::{Value, json};
use superheavy_core::{
    Catalog, FileCatalog, ObjectStore, SourceId, SourceInstant, TableRef, TableState, Watermark,
};
use superheavy_telemetry::Fallbacks;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Semaphore};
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
    /// While this file exists, every query goes to Snowflake.
    pub bypass: PathBuf,
}

pub struct Dashboard<S> {
    fallbacks: Arc<Fallbacks>,
    allow: Vec<IpNet>,
    mirror: Option<Mirror<S>>,
    estimate: Option<PathBuf>,
    started: Instant,
    cached: Mutex<Option<(Instant, Arc<Slow>)>>,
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
            started: Instant::now(),
            cached: Mutex::new(None),
        }
    }

    /// Whether a peer at IP may connect: loopback, or inside a network of ALLOW.
    pub fn admits(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        ip.is_loopback() || self.allow.iter().any(|net| net.contains(&ip))
    }

    /// The document `/api/status` answers with. `statements` and `fallbacks` count the driver
    /// statements the mirror's router decided on since start, and are null without a mirror,
    /// when nothing is routed.
    pub async fn status(&self) -> Value {
        let totals = self.fallbacks.totals();
        let routed = totals.served + totals.live;
        let bypass = match &self.mirror {
            Some(mirror) => Some(tokio::fs::try_exists(&mirror.bypass).await.unwrap_or(true)),
            None => None,
        };
        let counted = self.mirror.is_some();
        let slow = self.slow().await;
        json!({
            "version": env!("CARGO_PKG_VERSION"),
            "uptime_seconds": self.started.elapsed().as_secs(),
            "statements": counted.then(|| json!({
                "mirror": totals.served,
                "snowflake": totals.live,
                "hit_rate": (routed > 0).then(|| totals.served as f64 / routed as f64),
            })),
            "fallbacks": counted.then(|| {
                totals
                    .fallbacks
                    .iter()
                    .take(TOP_FALLBACKS)
                    .map(|(reason, count)| json!({ "reason": reason, "count": count }))
                    .collect::<Vec<_>>()
            }),
            "bypass": bypass,
            "savings": slow.savings,
            "tables": slow.tables.as_ref().ok(),
            "tables_error": slow.tables.as_ref().err(),
        })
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
                .unwrap_or(Err("reading the mirror's catalog took longer than 5 s")),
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

async fn tables<S: ObjectStore + Send + Sync>(
    mirror: &Mirror<S>,
) -> Result<Vec<Value>, &'static str> {
    const UNREADABLE: &str = "the mirror's catalog cannot be read";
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
        "/api/status" => reply(
            StatusCode::OK,
            "application/json",
            Bytes::from(dashboard.status().await.to_string()),
        ),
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
