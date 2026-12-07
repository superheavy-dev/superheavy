//! Superheavy's front door. It speaks the Snowflake driver protocol on its own host name,
//! forwards every request to Snowflake unchanged, keeps the session map and writes the audit log.

pub mod audit;
pub mod bind;
pub mod config;
mod edge;
pub mod metrics;
pub mod protocol;
pub mod serving;
pub mod session;
mod stall;
pub mod statement;
pub mod store;
mod tls;

use std::borrow::Cow;
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, DATE, HOST, USER_AGENT};
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use serde_json::{Value as Json, json};
use superheavy_core::Bypass;
use superheavy_router::{Context, Decision, MetadataKey, Route, Upstream, Written};
use superheavy_telemetry::Fallbacks;
use tokio::net::TcpListener;

use crate::audit::{AuditLog, Event, Outcome};
use crate::config::Config;
use crate::edge::Edge;
use crate::protocol::{Endpoint, MAX_BODY_BYTES};
use crate::serving::MirrorRouter;
use crate::session::{Session, SessionId, Sessions, TokenHash};
use crate::stall::WriteDeadline;
use crate::statement::{Kind, SecondaryRoles};
use crate::store::SessionStore;
use superheavy_store::{DirectoryStore, MemoryStore};

type Body = BoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>;

const SLOTS: usize = 3;

const LARGE_BODY_BYTES: usize = 8 << 20;

const SMALL_BODY_BYTES: usize = 512 << 20;

const CLIENT_SMALL_BODY_BYTES: usize = SMALL_BODY_BYTES / 4;

const UPLOAD_DEADLINE: std::time::Duration = std::time::Duration::from_secs(120);

const UPSTREAM_DEADLINE: std::time::Duration = std::time::Duration::from_secs(600);

const MIN_BODY_RATE: usize = 256 << 10;

const RATE_WINDOW: std::time::Duration = std::time::Duration::from_secs(30);

const BODY_IDLE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

const UPLOAD_CHUNK: usize = 256 << 10;

const DRAIN_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

const REFRESH_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

const HANDSHAKE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

const CLIENT_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

const PROXY_DEADLINE: std::time::Duration = std::time::Duration::from_secs(120);

const MAX_CONNECTIONS: usize = 1024;

const MAX_REFUSED: usize = 64;

const REFUSED_PER_CLIENT: usize = 4;

const REFUSED_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

const ACCEPT_BACKOFF: std::time::Duration = std::time::Duration::from_millis(100);

const SOURCE_HEADER: &str = "x-superheavy-source";

// Snowflake: the error code a statement gets when it reads query history the front door
// cannot reproduce. Codes from 390000 make drivers renew their token and retry, so it is not
// one of those.
const HISTORY_CODE: &str = "000709";

const HOP_BY_HOP: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
];

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Edge(#[from] edge::Error),
    #[error("the configuration has no listen address for Snowflake drivers")]
    NoListener,
    #[error("listening on {0}: {1}")]
    Listen(SocketAddr, std::io::Error),
    #[error("opening the audit log: {0}")]
    Audit(std::io::Error),
    #[error("opening the session store: {0}")]
    Store(std::io::Error),
    #[error("TLS client: {0}")]
    Client(std::io::Error),
    #[error(transparent)]
    Mirror(#[from] serving::Error),
    #[error("reading the copy: {0}")]
    Refresh(String),
}

pub struct FrontDoor {
    listener: TcpListener,
    metrics_listener: Option<TcpListener>,
    shared: Arc<Shared>,
}

struct Shared {
    edge: Edge,
    http: Client<HttpsConnector<HttpConnector>, Upload>,
    connector: HttpsConnector<HttpConnector>,
    sessions: Sessions<SessionStore>,
    audit: AuditLog,
    slots: Budget,
    small: Budget,
    router: Option<Arc<MirrorRouter>>,
    bypass: Option<Bypass>,
    fallbacks: Arc<Fallbacks>,
    metrics: Arc<metrics::Metrics>,
}

impl FrontDoor {
    /// Binds the Snowflake server of CONFIG with its own reader of the copy and its own bypass
    /// switch.
    pub async fn bind(config: Config) -> Result<Self, Error> {
        let reader = match &config.copy {
            Some(mirror) => Some(serving::Reader::open(mirror).await?),
            None => None,
        };
        Self::bind_with(&config, reader, Bypass::new(config.bypass)).await
    }

    /// Binds the Snowflake server of CONFIG, answering from READER's copy while BYPASS is off.
    /// Servers in one process share one reader, so they share its cache and memory limit.
    pub async fn bind_with(
        config: &Config,
        reader: Option<serving::Reader>,
        bypass: Bypass,
    ) -> Result<Self, Error> {
        let tls = config.tls.as_ref();
        let config = config.serve.as_ref().ok_or(Error::NoListener)?;
        let edge = Edge::new(config, tls)?;
        let store = match &config.session_store {
            Some(dir) => SessionStore::Directory(DirectoryStore::open(dir).map_err(Error::Store)?),
            None => SessionStore::Memory(MemoryStore::default()),
        };
        let listener = TcpListener::bind(config.listen)
            .await
            .map_err(|e| Error::Listen(config.listen, e))?;
        let instance = format!(
            "{}-{}",
            listener
                .local_addr()
                .map_err(|e| Error::Listen(config.listen, e))?,
            uuid::Uuid::new_v4()
        );
        let metrics_listener = match config.metrics {
            Some(addr) => Some(
                TcpListener::bind(addr)
                    .await
                    .map_err(|e| Error::Listen(addr, e))?,
            ),
            None => None,
        };
        let router = match reader {
            Some(reader) => {
                let router = Arc::new(serving::router(reader)?);
                if let Err(e) = router.refresh().await
                    && !bypass.is_on()
                {
                    return Err(Error::Refresh(e));
                }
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
                Some(router)
            }
            None => None,
        };
        let metrics = Arc::<metrics::Metrics>::default();
        if let Some(tls) = &edge.tls {
            tls.maintain(metrics.clone());
        }
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_provider_and_platform_verifier(rustls::crypto::aws_lc_rs::default_provider())
            .map_err(Error::Client)?
            .https_or_http()
            .enable_http1()
            .build();
        Ok(Self {
            listener,
            metrics_listener,
            shared: Arc::new(Shared {
                edge,
                http: Client::builder(TokioExecutor::new()).build(connector.clone()),
                connector,
                sessions: Sessions::new(store),
                audit: AuditLog::open(&config.audit_log, instance).map_err(Error::Audit)?,
                slots: Budget::new(SLOTS, 1),
                small: Budget::new(SMALL_BODY_BYTES, CLIENT_SMALL_BODY_BYTES),
                bypass: router.is_some().then_some(bypass),
                router,
                fallbacks: Arc::default(),
                metrics,
            }),
        })
    }

    /// The switch that sends every query live to Snowflake while on; None without a copy, when
    /// every query already goes live.
    pub fn bypass(&self) -> Option<Bypass> {
        self.shared.bypass.clone()
    }

    /// The counts of the queries this front door routes, for telemetry.
    pub fn fallbacks(&self) -> Arc<Fallbacks> {
        self.shared.fallbacks.clone()
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .expect("a bound listener has an address")
    }

    /// The address `/metrics` and `/healthz` are served on, when the configuration names one.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_listener.as_ref().map(|listener| {
            listener
                .local_addr()
                .expect("a bound listener has an address")
        })
    }

    /// Serves clients until the process ends. A client that disconnects does not stop the front
    /// door from recording Snowflake's answer to a statement it already forwarded.
    pub async fn serve(self) {
        let mut metrics_server = tokio::task::JoinSet::new();
        if let Some(listener) = self.metrics_listener {
            metrics_server.spawn(metrics::serve(
                listener,
                self.shared.metrics.clone(),
                self.shared.bypass.clone(),
            ));
        }
        let connections = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
        let refusals = Budget::new(MAX_REFUSED, REFUSED_PER_CLIENT);
        loop {
            let (stream, peer) = accept(&self.listener).await;
            let shared = self.shared.clone();
            let refused = shared.edge.refuses(peer.ip());
            let slot: Box<dyn Send> = if refused {
                match refusals.take(holder(peer.ip()), 1) {
                    Some(hold) => Box::new(hold),
                    None => continue,
                }
            } else {
                Box::new(
                    connections
                        .clone()
                        .acquire_owned()
                        .await
                        .expect("the connection semaphore is never closed"),
                )
            };
            tokio::spawn(async move {
                let _slot = slot;
                if refused && let Some(tls) = &shared.edge.tls {
                    let _ = tokio::time::timeout(REFUSED_DEADLINE, tls.validate(stream)).await;
                    return;
                }
                let service = hyper::service::service_fn(|request| {
                    let shared = shared.clone();
                    let handled =
                        tokio::spawn(async move { shared.handle(peer.ip(), request).await });
                    async move {
                        Ok::<_, Infallible>(handled.await.unwrap_or_else(|_| {
                            refuse(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "390500",
                                "Superheavy failed while handling this request.",
                            )
                        }))
                    }
                });
                let deadline = if shared.edge.is_proxy(peer.ip()) {
                    PROXY_DEADLINE
                } else {
                    CLIENT_DEADLINE
                };
                stall::wake_writes_per_128_kib_read(&stream);
                let stream = WriteDeadline::new(stream, deadline);
                let mut builder = hyper::server::conn::http1::Builder::new();
                builder
                    .timer(TokioTimer::new())
                    .header_read_timeout(deadline)
                    .keep_alive(!refused);
                let served = async {
                    match &shared.edge.tls {
                        Some(tls) => {
                            if let Ok(Some(stream)) =
                                tokio::time::timeout(HANDSHAKE_DEADLINE, tls.accept(stream)).await
                            {
                                let _ = builder
                                    .serve_connection(TokioIo::new(stream), service)
                                    .await;
                            }
                        }
                        None => {
                            let _ = builder
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        }
                    }
                };
                if refused {
                    let _ = tokio::time::timeout(deadline, served).await;
                } else {
                    served.await;
                }
            });
        }
    }
}

async fn accept(listener: &TcpListener) -> (tokio::net::TcpStream, SocketAddr) {
    loop {
        match listener.accept().await {
            Ok(accepted) => return accepted,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::Interrupted
                ) => {}
            Err(_) => tokio::time::sleep(ACCEPT_BACKOFF).await,
        }
    }
}

enum Sent {
    Plain,
    Login {
        user: Option<String>,
    },
    Renewal {
        old: TokenHash,
    },
    Statement {
        session: SessionId,
        kind: Kind,
        request_id: Option<String>,
        generation: u64,
        claimed: bool,
        live: Option<String>,
        written: Option<Written>,
        metadata: Option<MetadataKey>,
    },
    SqlApi {
        request_id: Option<String>,
        writes: bool,
    },
    Poll {
        session: SessionId,
        query_id: String,
    },
    SqlApiPoll {
        handle: String,
    },
    RestApi {
        session: Option<SessionId>,
        request_id: Option<String>,
        read_only: bool,
        claimed: bool,
    },
    Close {
        session: Option<SessionId>,
        token: TokenHash,
    },
}

enum Answer {
    Received {
        status: StatusCode,
        json: Option<Json>,
    },
    Lost,
}

impl Shared {
    fn count_live(&self, reason: &str) {
        self.fallbacks.live(reason);
        self.metrics.live(reason);
    }

    async fn read_body(
        mut body: Incoming,
        limit: usize,
        declared: bool,
        mut hold: Hold,
        pool: Option<&Budget>,
        deadline: tokio::time::Instant,
    ) -> Result<Bytes, Response<Body>> {
        let too_slow = || {
            refuse(
                StatusCode::REQUEST_TIMEOUT,
                "390408",
                "Superheavy: the request body did not arrive in time.",
            )
        };
        let window_bytes = MIN_BODY_RATE * RATE_WINDOW.as_secs() as usize;
        let mut bytes = Vec::new();
        let mut idle = tokio::time::Instant::now() + BODY_IDLE_DEADLINE;
        let mut window_end = tokio::time::Instant::now() + RATE_WINDOW;
        let mut in_window = 0;
        loop {
            let next =
                tokio::time::timeout_at(idle.min(window_end).min(deadline), body.frame()).await;
            let now = tokio::time::Instant::now();
            if !matches!(next, Ok(None)) {
                while now >= window_end {
                    if in_window < window_bytes {
                        drain(body);
                        return Err(too_slow());
                    }
                    window_end += RATE_WINDOW;
                    in_window = 0;
                }
            }
            let frame = match next {
                Err(_) if now < idle && now < deadline => continue,
                Err(_) => {
                    drain(body);
                    return Err(too_slow());
                }
                Ok(None) => break,
                Ok(Some(Err(_))) => return Err(unreadable()),
                Ok(Some(Ok(frame))) => frame,
            };
            let Ok(data) = frame.into_data() else {
                continue;
            };
            idle = now + BODY_IDLE_DEADLINE;
            in_window += data.len();
            let needed = bytes.len() + data.len();
            if needed > limit {
                drain(body);
                return Err(unreadable());
            }
            if needed > bytes.capacity() {
                let capacity = if declared && pool.is_none() {
                    limit
                } else {
                    needed.max(2 * bytes.capacity()).min(limit)
                };
                if let Some(pool) = pool
                    && !pool.grow(&mut hold, capacity - bytes.capacity())
                {
                    drain(body);
                    return Err(busy());
                }
                bytes.reserve_exact(capacity - bytes.len());
            }
            bytes.extend_from_slice(&data);
        }
        Ok(Bytes::from_owner(Held { bytes, _hold: hold }))
    }

    async fn send_alone(
        &self,
        mut request: Request<Upload>,
        deadline: tokio::time::Instant,
    ) -> Result<Response<Incoming>, String> {
        use tower_service::Service;
        let held = request.body().bytes.clone();
        let uri = request.uri().clone();
        let mut connector = self.connector.clone();
        std::future::poll_fn(|cx| connector.poll_ready(cx))
            .await
            .map_err(|e| e.to_string())?;
        let io = connector
            .call(uri.clone())
            .await
            .map_err(|e| e.to_string())?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(io)
            .await
            .map_err(|e| e.to_string())?;
        let answered = Arc::new(AtomicBool::new(false));
        let closing = answered.clone();
        tokio::spawn(async move {
            let mut connection = std::pin::pin!(connection);
            if tokio::time::timeout_at(deadline, connection.as_mut())
                .await
                .is_err()
                && closing.load(Ordering::Relaxed)
            {
                let _ = connection.await;
            }
        });
        if let Some(authority) = uri.authority() {
            let host = HeaderValue::from_str(authority.as_str()).map_err(|e| e.to_string())?;
            request.headers_mut().entry(HOST).or_insert(host);
        }
        *request.uri_mut() = uri
            .path_and_query()
            .cloned()
            .unwrap_or_else(|| PathAndQuery::from_static("/"))
            .into();
        let response = sender.send_request(request).await;
        answered.store(true, Ordering::Relaxed);
        drop(held);
        response.map_err(|e| e.to_string())
    }

    async fn handle(&self, peer: IpAddr, request: Request<Incoming>) -> Response<Body> {
        let (parts, body) = request.into_parts();
        let path = parts.uri.path().to_owned();
        let client = match self.edge.client(peer, &parts.headers) {
            Ok(client)
                if self.edge.admits(client) && protocol::driver_path(&parts.method, &path) =>
            {
                client
            }
            identified => {
                let (client_ip, reason) = match identified {
                    Ok(client) if self.edge.admits(client) => {
                        (client, "path is not in the form Snowflake drivers send")
                    }
                    Ok(client) => (client, "client is not on the allowlist"),
                    Err(unidentified) => (peer.to_canonical(), unidentified.reason()),
                };
                drain(body);
                return match self.audit.write(&Event::Refused {
                    client_ip,
                    path: &path,
                    reason,
                }) {
                    Ok(()) => refuse(
                        StatusCode::FORBIDDEN,
                        "390422",
                        &format!("Superheavy refused the request from {client_ip}: {reason}."),
                    ),
                    Err(_) => audit_unavailable(),
                };
            }
        };
        let declared = hyper::body::Body::size_hint(&body).exact();
        let Some(limit) = declared
            .map_or(Some(MAX_BODY_BYTES), |n| usize::try_from(n).ok())
            .filter(|&n| n <= MAX_BODY_BYTES)
        else {
            drain(body);
            return unreadable();
        };
        let deadline = tokio::time::Instant::now() + UPLOAD_DEADLINE;
        let large = declared.is_none_or(|n| n > LARGE_BODY_BYTES as u64);
        let holder = holder(client);
        let (hold, pool) = if large {
            (self.slots.take(holder, 1), None)
        } else {
            (self.small.take(holder, 0), Some(&self.small))
        };
        let Some(hold) = hold else {
            drain(body);
            return busy();
        };
        let body =
            match Self::read_body(body, limit, declared.is_some(), hold, pool, deadline).await {
                Ok(read) => read,
                Err(response) => return response,
            };
        let endpoint = Endpoint::of(&parts.method, &path, parts.uri.query());
        let encoding = parts.headers.get(CONTENT_ENCODING);
        let (budget, _decoding) = match endpoint {
            Endpoint::Login | Endpoint::TokenRenewal | Endpoint::Query | Endpoint::SqlApi => {
                let Some(len) = protocol::decoded_len(encoding, &body) else {
                    return unreadable();
                };
                let slot = large || len > LARGE_BODY_BYTES;
                let hold = match (large, slot) {
                    (true, _) => None,
                    (false, true) => Some(self.slots.take(holder, 1)),
                    (false, false) => Some(self.small.take(holder, 2 * len)),
                };
                if matches!(hold, Some(None)) {
                    return busy();
                }
                let budget = if slot {
                    MAX_BODY_BYTES.saturating_sub(body.len())
                } else {
                    2 * len
                };
                (Some(budget), hold.flatten())
            }
            _ => (None, None),
        };
        let (json, budget) = match budget {
            None => (Cow::Borrowed(&body[..0]), 0),
            Some(mut budget) => match protocol::request_json(encoding, &body, &mut budget) {
                Some(json) => (json, budget),
                None => return unreadable(),
            },
        };
        let sent = match self
            .before(
                &endpoint,
                &parts.method,
                &path,
                client,
                &parts.headers,
                parts.uri.query(),
                &body,
                &json,
                budget,
            )
            .await
        {
            Ok(sent) => sent,
            Err(response) => return response,
        };
        drop(json);

        let path_and_query = parts
            .uri
            .path_and_query()
            .cloned()
            .unwrap_or_else(|| PathAndQuery::from_static("/"));
        let mut upstream = Request::new(Upload::new(body, deadline));
        *upstream.method_mut() = parts.method.clone();
        *upstream.uri_mut() = self.edge.upstream(path_and_query);
        *upstream.headers_mut() = parts.headers;
        strip_hop_by_hop(upstream.headers_mut());
        let source_header = match &sent {
            Sent::Statement {
                live: Some(reason), ..
            } => HeaderValue::from_str(&format!("live; reason={reason}")).ok(),
            _ => None,
        };
        let sent_at = serving::Stamp::now();
        let forwarded = async {
            if large {
                self.send_alone(upstream, deadline).await
            } else {
                self.http.request(upstream).await.map_err(|e| e.to_string())
            }
        };
        let response = match tokio::time::timeout(UPSTREAM_DEADLINE, forwarded).await {
            Ok(Ok(response)) => response,
            Err(_) => {
                let lost = refuse(
                    StatusCode::GATEWAY_TIMEOUT,
                    "390504",
                    "Superheavy: Snowflake did not answer in time.",
                );
                return self
                    .settle(sent, client, Answer::Lost)
                    .await
                    .err()
                    .unwrap_or(lost);
            }
            Ok(Err(e)) => {
                let lost = refuse(
                    StatusCode::BAD_GATEWAY,
                    "390502",
                    &format!("Superheavy could not reach Snowflake: {e}"),
                );
                return self
                    .settle(sent, client, Answer::Lost)
                    .await
                    .err()
                    .unwrap_or(lost);
            }
        };

        let (mut head, body) = response.into_parts();
        strip_hop_by_hop(&mut head.headers);
        if let Some(router) = &self.router {
            router.clock().observe(head.headers.get(DATE), sent_at);
        }
        if let Some(value) = source_header {
            head.headers.insert(SOURCE_HEADER, value);
        }
        let body: Body = if matches!(sent, Sent::Plain | Sent::RestApi { .. }) {
            if matches!(sent, Sent::RestApi { .. }) {
                let answer = Answer::Received {
                    status: head.status,
                    json: None,
                };
                if let Err(response) = self.settle(sent, client, answer).await {
                    return response;
                }
            }
            BodyExt::boxed(body.map_err(|e| Box::new(e) as _))
        } else {
            let bytes = match body.collect().await {
                Ok(body) => body.to_bytes(),
                Err(e) => {
                    let lost = refuse(
                        StatusCode::BAD_GATEWAY,
                        "390502",
                        &format!("Superheavy lost Snowflake's answer: {e}"),
                    );
                    return self
                        .settle(sent, client, Answer::Lost)
                        .await
                        .err()
                        .unwrap_or(lost);
                }
            };
            let json = protocol::json_body::<Json>(head.headers.get(CONTENT_ENCODING), &bytes);
            let answer = Answer::Received {
                status: head.status,
                json,
            };
            if let Err(response) = self.settle(sent, client, answer).await {
                return response;
            }
            full(bytes)
        };
        Response::from_parts(head, body)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "each argument is one part of the request"
    )]
    async fn before(
        &self,
        endpoint: &Endpoint,
        method: &http::Method,
        path: &str,
        client: IpAddr,
        headers: &HeaderMap,
        query: Option<&str>,
        body: &[u8],
        json: &[u8],
        budget: usize,
    ) -> Result<Sent, Response<Body>> {
        let token = protocol::session_token(headers.get(AUTHORIZATION)).map(TokenHash::of);
        let request_id = query.and_then(|q| {
            q.split('&')
                .find_map(|pair| pair.strip_prefix("requestId="))
                .map(str::to_owned)
        });
        let store_error = |e: session::Error| {
            refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "390503",
                &format!("Superheavy cannot record session state: {e}"),
            )
        };
        let unreadable = || {
            refuse(
                StatusCode::BAD_REQUEST,
                "390400",
                "Superheavy could not read the statement in this request.",
            )
        };
        let mut budget = budget;
        let mut text = |raw| protocol::text(raw, &mut budget).map_err(|_| crate::unreadable());
        let no_token = || {
            refuse(
                StatusCode::UNAUTHORIZED,
                "390101",
                "Superheavy could not read the session token in this request.",
            )
        };
        Ok(match (endpoint, token) {
            (Endpoint::Login, _) => {
                let user = match serde_json::from_slice::<protocol::LoginRequest>(json)
                    .ok()
                    .and_then(|r| r.data.login_name)
                {
                    Some(raw) => text(raw)?.map(Cow::into_owned),
                    None => None,
                };
                self.audit
                    .write(&Event::LoginRequest {
                        client_ip: client,
                        user: user.as_deref(),
                    })
                    .map_err(|_| audit_unavailable())?;
                Sent::Login { user }
            }
            (Endpoint::TokenRenewal, _) => {
                let old = match serde_json::from_slice::<protocol::RenewalRequest>(json) {
                    Ok(r) => text(r.old_session_token)?,
                    Err(_) => None,
                };
                match old {
                    Some(old) => Sent::Renewal {
                        old: TokenHash::of(&old),
                    },
                    None => Sent::Plain,
                }
            }
            (
                Endpoint::Query | Endpoint::Poll { .. } | Endpoint::Close | Endpoint::RestApi,
                None,
            ) if !matches!(endpoint, Endpoint::RestApi)
                || protocol::snowflake_scheme(headers.get(AUTHORIZATION)) =>
            {
                self.audit
                    .write(&Event::Refused {
                        client_ip: client,
                        path,
                        reason: "session token cannot be read",
                    })
                    .map_err(|_| audit_unavailable())?;
                return Err(no_token());
            }
            (Endpoint::Query, Some(token)) => {
                let request = serde_json::from_slice::<protocol::QueryRequest>(json)
                    .map_err(|_| unreadable())?;
                let sql_text = text(request.sql_text)?.ok_or_else(unreadable)?;
                let statement = statement::classify(&sql_text);
                let effect = if statement.multiple {
                    Kind::Unknown
                } else {
                    statement.kind.clone()
                };
                let mut claimed = false;
                let session = self
                    .sessions
                    .enter(&token, |s| {
                        s.sent(&statement, request.async_exec);
                        claimed = s.claim();
                    })
                    .await
                    .map_err(store_error)?;
                let mut event = Event::statement(
                    client,
                    request_id.as_deref(),
                    &session,
                    &sql_text,
                    &statement.kind,
                );
                if statement.reads_query_history && session.answered_locally {
                    if let Event::Statement { reason, .. } = &mut event {
                        *reason = Some("query_history");
                    }
                    self.audit.write(&event).map_err(|_| audit_unavailable())?;
                    return Err(answer_error(
                        HISTORY_CODE,
                        "Superheavy answered a statement in this session, or ran one of its own, so \
                         LAST_QUERY_ID and RESULT_SCAN would not name the queries this client ran.",
                    ));
                }
                let written = self.router.as_ref().and_then(|_| match &effect {
                    _ if statement.multiple => Some(Written::Any),
                    Kind::Dml | Kind::Unknown => Some(superheavy_router::written(&sql_text)),
                    Kind::Ddl { .. } | Kind::Procedure | Kind::Commit => Some(Written::Any),
                    _ => None,
                });
                let routed = self.router.is_some() && matches!(effect, Kind::Query);
                let mut live = None;
                let mut metadata = None;
                if let Some(router) = &self.router
                    && matches!(effect, Kind::Query | Kind::Metadata)
                {
                    let secondary = secondary_roles(&session);
                    let cx = context(&session, &secondary);
                    let upstream = OnSession {
                        shared: self,
                        headers,
                    };
                    let bound = match request.bindings() {
                        None => Ok(Cow::Borrowed(&*sql_text)),
                        Some(bindings) => bind::bind(&sql_text, bindings).map(Cow::Owned),
                    };
                    let block = session.serving_block().or_else(|| {
                        (request.async_exec || request.qualified() || bound.is_err())
                            .then_some("request_options")
                    });
                    let sql = bound.as_deref().unwrap_or(&*sql_text);
                    let bypassed = self.bypass.as_ref().is_some_and(Bypass::is_on);
                    let served = match (block, &effect) {
                        _ if bypassed => {
                            live = Some("bypass".to_owned());
                            None
                        }
                        (Some(block), _) => {
                            live = Some(format!("session:{block}"));
                            None
                        }
                        (None, Kind::Query) => {
                            let Decision { route, ran } = router.serve(sql, &cx, &upstream).await;
                            if ran {
                                self.mark_local(&session.id, request_id.as_deref(), "statement")
                                    .await?;
                            }
                            match route {
                                Route::Mirror(served) => Some(served),
                                Route::Live(reason) => {
                                    live = Some(reason);
                                    None
                                }
                            }
                        }
                        (None, _) => {
                            metadata = router.metadata_key(sql, &cx);
                            if let Some(key) = metadata
                                && let Some(body) = router.metadata(key, sql, &upstream).await
                            {
                                self.audit.write(&event).map_err(|_| audit_unavailable())?;
                                self.mark_local(&session.id, request_id.as_deref(), "metadata")
                                    .await?;
                                return Err(answered(body.into(), "metadata"));
                            }
                            None
                        }
                    };
                    if let Some(served) = served {
                        if let Event::Statement { source, .. } = &mut event {
                            *source = audit::Source::Superheavy;
                        }
                        self.audit.write(&event).map_err(|_| audit_unavailable())?;
                        self.audit
                            .write(&Event::Served {
                                request_id: request_id.as_deref(),
                                session: &session.id,
                                query_id: &served.query_id,
                                cached: served.cached,
                                staleness_ms: served.staleness.map(|d| d.as_millis()),
                                snapshots: served
                                    .snapshots
                                    .iter()
                                    .map(|(t, s)| (t.key(), s.0))
                                    .collect(),
                                class_keys: &served.class_keys,
                            })
                            .map_err(|_| audit_unavailable())?;
                        self.mark_local(&session.id, None, "").await?;
                        if routed {
                            self.fallbacks.served();
                            self.metrics.served();
                        }
                        return Err(answered(served.body.into(), "superheavy"));
                    }
                }
                if let Event::Statement { reason, .. } = &mut event {
                    *reason = live.as_deref();
                }
                self.audit.write(&event).map_err(|_| audit_unavailable())?;
                match live.as_deref() {
                    Some(_) if !routed => {}
                    Some("session:request_options") => self.count_live(request.option()),
                    Some(reason) => self.count_live(reason),
                    None => {}
                }
                Sent::Statement {
                    generation: session.generation,
                    session: session.id,
                    kind: effect,
                    request_id,
                    claimed,
                    live,
                    written,
                    metadata,
                }
            }
            (Endpoint::SqlApi, _) => {
                let request = serde_json::from_slice::<protocol::SqlApiRequest>(json)
                    .map_err(|_| unreadable())?;
                let sql_text = text(request.statement)?.ok_or_else(unreadable)?;
                let statement = statement::classify(&sql_text);
                let kind = statement.kind;
                let event =
                    Event::sql_api_statement(client, request_id.as_deref(), &sql_text, &kind);
                self.audit.write(&event).map_err(|_| audit_unavailable())?;
                Sent::SqlApi {
                    request_id,
                    writes: statement.multiple || !matches!(kind, Kind::Query | Kind::Metadata),
                }
            }
            (Endpoint::RestApi, token) => {
                let read_only = method == http::Method::GET;
                let mut claimed = false;
                let session = match token {
                    Some(token) => {
                        let session = self
                            .sessions
                            .enter(&token, |s| {
                                s.rest_api_sent(read_only);
                                claimed = s.claim();
                            })
                            .await
                            .map_err(store_error)?;
                        Some(session.id)
                    }
                    None => None,
                };
                self.audit
                    .write(&Event::RestApi {
                        client_ip: client,
                        request_id: request_id.as_deref(),
                        session: session.as_ref(),
                        method: method.as_str(),
                        path,
                        body_sha256: audit::sha256(body),
                    })
                    .map_err(|_| audit_unavailable())?;
                Sent::RestApi {
                    session,
                    request_id,
                    read_only,
                    claimed,
                }
            }
            (Endpoint::SqlApiPoll { handle }, _) => Sent::SqlApiPoll {
                handle: handle.clone(),
            },
            (Endpoint::Poll { query_id }, Some(token)) => {
                match self.sessions.find(&token).await.map_err(store_error)? {
                    Some(session) => Sent::Poll {
                        session,
                        query_id: query_id.clone(),
                    },
                    None => Sent::Plain,
                }
            }
            (Endpoint::Close, Some(token)) => {
                let session = self.sessions.find(&token).await.map_err(store_error)?;
                Sent::Close { session, token }
            }
            _ => {
                if !body.is_empty() {
                    self.audit
                        .write(&Event::Forwarded {
                            client_ip: client,
                            method: method.as_str(),
                            path,
                            body_sha256: audit::sha256(body),
                        })
                        .map_err(|_| audit_unavailable())?;
                }
                Sent::Plain
            }
        })
    }

    async fn settle(
        &self,
        sent: Sent,
        client: IpAddr,
        answer: Answer,
    ) -> Result<(), Response<Body>> {
        match self.record(sent, client, answer).await {
            Ok(()) | Err(AfterError::Unreadable) => Ok(()),
            Err(AfterError::Audit(_)) => Err(audit_unavailable()),
            Err(AfterError::Session(e)) => Err(refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "390503",
                &format!("Superheavy cannot record session state: {e}"),
            )),
        }
    }

    async fn record(&self, sent: Sent, client: IpAddr, answer: Answer) -> Result<(), AfterError> {
        let (status, json) = match answer {
            Answer::Received { status, json } => (Some(status), json),
            Answer::Lost => (None, None),
        };
        match sent {
            Sent::Plain => {}
            Sent::Login { user } => {
                let outcome = json.ok_or(None).and_then(protocol::login_response);
                let (session, code) = match &outcome {
                    Ok(login) => (Some(&login.session), None),
                    Err(code) => (None, code.as_deref()),
                };
                self.audit.write(&Event::Login {
                    client_ip: client,
                    user: user.as_deref(),
                    session,
                    outcome: match (&outcome, status) {
                        (Ok(_), _) => Outcome::Succeeded,
                        (Err(_), None) => Outcome::Unknown,
                        (Err(_), Some(_)) => Outcome::Failed,
                    },
                    code,
                })?;
                if let Ok(login) = outcome {
                    let token = TokenHash::of(&login.token);
                    let session = Session::from_login(login.session.clone(), user, &login);
                    self.sessions.create(session, token).await?;
                }
            }
            Sent::Renewal { old } => {
                if let Some(new) = json.and_then(protocol::renewed_token) {
                    self.sessions.alias(&old, TokenHash::of(&new)).await?;
                }
            }
            Sent::Statement {
                session,
                kind,
                request_id,
                generation,
                claimed,
                live: _,
                written,
                metadata,
            } => {
                if let Some(router) = &self.router {
                    if let Some(written) = &written {
                        router.wrote(written);
                    }
                    if matches!(
                        kind,
                        Kind::Grant | Kind::UseRole | Kind::UseSecondaryRoles(_)
                    ) {
                        router.privileges_changed();
                    }
                    if let (Some(key), Some(json)) = (metadata, &json) {
                        router.remember_metadata(key, json);
                    }
                }
                let response = json.and_then(protocol::query_response);
                let accepted = response
                    .as_ref()
                    .is_some_and(|r| r.outcome != session::Outcome::Rejected);
                let mut unaccepted = false;
                let audited = self.audit.write(&Event::Result {
                    request_id: request_id.as_deref(),
                    session: Some(&session),
                    query_id: response.as_ref().and_then(|r| r.query_id.as_deref()),
                    outcome: response
                        .as_ref()
                        .map_or(Outcome::Unknown, |r| audit_outcome(r.outcome)),
                    code: response.as_ref().and_then(|r| r.code.as_deref()),
                });
                self.sessions
                    .update(&session, |s| {
                        match &response {
                            Some(response) => s.answered(&kind, response, generation),
                            None => s.unanswered(),
                        }
                        unaccepted = claimed && s.settle(accepted);
                    })
                    .await?;
                if unaccepted {
                    self.sessions.remove_unconfirmed(&session).await?;
                }
                audited?;
                if response.is_none() {
                    return Err(AfterError::Unreadable);
                }
            }
            Sent::SqlApi { request_id, writes } => {
                if let Some(router) = &self.router
                    && writes
                {
                    router.wrote(&Written::Any);
                }
                let (handle, code) = protocol::sql_api_response(json.as_ref());
                let outcome = match (sql_api_outcome(status, json.is_some()), &handle) {
                    (Outcome::Running, None) => Outcome::Rejected,
                    (outcome, _) => outcome,
                };
                self.audit.write(&Event::Result {
                    request_id: request_id.as_deref(),
                    session: None,
                    query_id: handle.as_deref(),
                    outcome,
                    code: code.as_deref(),
                })?;
                if let (Outcome::Running, Some(handle)) = (outcome, &handle) {
                    self.sessions.sql_api_running(handle).await?;
                }
            }
            Sent::SqlApiPoll { handle } => {
                let outcome = sql_api_outcome(status, json.is_some());
                if matches!(outcome, Outcome::Succeeded | Outcome::Failed) {
                    if let Some(router) = &self.router {
                        router.wrote(&Written::Any);
                    }
                    let finished = self.sessions.sql_api_finished(&handle).await;
                    if !matches!(finished, Ok(false)) {
                        let (_, code) = protocol::sql_api_response(json.as_ref());
                        self.audit.write(&Event::Result {
                            request_id: None,
                            session: None,
                            query_id: Some(&handle),
                            outcome,
                            code: code.as_deref(),
                        })?;
                    }
                    finished?;
                }
            }
            Sent::Poll { session, query_id } => {
                let response = json
                    .and_then(protocol::query_response)
                    .ok_or(AfterError::Unreadable)?;
                let mut finished = false;
                let mut pending = None;
                let updated = self
                    .sessions
                    .update(&session, |s| {
                        pending = s.pending.get(&query_id).cloned();
                        finished = s.polled(&query_id, &response);
                    })
                    .await;
                if let Some(router) = &self.router
                    && finished
                    && matches!(
                        pending,
                        Some(Kind::Dml | Kind::Ddl { .. } | Kind::Procedure | Kind::Unknown)
                    )
                {
                    router.wrote(&Written::Any);
                }
                let terminal = matches!(
                    response.outcome,
                    session::Outcome::Succeeded | session::Outcome::Failed
                );
                if finished || (updated.is_err() && terminal) {
                    self.audit.write(&Event::Result {
                        request_id: None,
                        session: Some(&session),
                        query_id: Some(&query_id),
                        outcome: audit_outcome(response.outcome),
                        code: response.code.as_deref(),
                    })?;
                }
                updated?;
            }
            Sent::RestApi {
                session,
                request_id,
                read_only,
                claimed,
            } => {
                let accepted = status.is_some_and(|s| s.is_success());
                let audited = self.audit.write(&Event::Result {
                    request_id: request_id.as_deref(),
                    session: session.as_ref(),
                    query_id: None,
                    outcome: match status {
                        Some(StatusCode::ACCEPTED) => Outcome::Running,
                        Some(s) if s.is_success() => Outcome::Succeeded,
                        Some(_) => Outcome::Failed,
                        None => Outcome::Unknown,
                    },
                    code: None,
                });
                if let Some(session) = &session {
                    let mut unaccepted = false;
                    self.sessions
                        .update(session, |s| {
                            s.rest_api_answered(read_only);
                            unaccepted = claimed && s.settle(accepted);
                        })
                        .await?;
                    if unaccepted {
                        self.sessions.remove_unconfirmed(session).await?;
                    }
                }
                audited?;
            }
            Sent::Close { session, token } => {
                if json.is_some_and(|j| j.get("success") == Some(&Json::Bool(true))) {
                    self.sessions.close(session.as_ref(), &token).await?;
                }
            }
        }
        Ok(())
    }
}

struct OnSession<'a> {
    shared: &'a Shared,
    headers: &'a HeaderMap,
}

impl Upstream for OnSession<'_> {
    async fn describe(&self, sql: &str) -> Option<Json> {
        self.shared.ask(self.headers, sql, true).await
    }

    async fn run(&self, sql: &str) -> Option<Json> {
        self.shared.ask(self.headers, sql, false).await
    }
}

impl Shared {
    async fn ask(&self, headers: &HeaderMap, sql: &str, describe_only: bool) -> Option<Json> {
        let submitted = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let mut body = json!({
            "sqlText": sql,
            "asyncExec": false,
            "sequenceId": 0,
            "querySubmissionTime": submitted,
        });
        if describe_only {
            body["describeOnly"] = Json::Bool(true);
        }
        let bytes = Bytes::from(serde_json::to_vec(&body).ok()?);
        let deadline = tokio::time::Instant::now() + UPLOAD_DEADLINE;
        let mut request = Request::new(Upload::new(bytes, deadline));
        *request.method_mut() = http::Method::POST;
        let path = format!(
            "/queries/v1/query-request?requestId={}",
            uuid::Uuid::new_v4()
        );
        *request.uri_mut() = self.edge.upstream(PathAndQuery::try_from(path).ok()?);
        for name in [AUTHORIZATION, USER_AGENT] {
            if let Some(value) = headers.get(&name) {
                request.headers_mut().insert(name, value.clone());
            }
        }
        request.headers_mut().insert(
            ACCEPT,
            headers
                .get(ACCEPT)
                .cloned()
                .unwrap_or(HeaderValue::from_static("application/snowflake")),
        );
        request
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let sent = serving::Stamp::now();
        let response = tokio::time::timeout(UPSTREAM_DEADLINE, self.http.request(request))
            .await
            .ok()?
            .ok()?;
        let (head, body) = response.into_parts();
        if let Some(router) = &self.router {
            router.clock().observe(head.headers.get(DATE), sent);
        }
        let bytes = body.collect().await.ok()?.to_bytes();
        protocol::json_body(head.headers.get(CONTENT_ENCODING), &bytes)
    }

    async fn mark_local(
        &self,
        session: &SessionId,
        request_id: Option<&str>,
        what: &str,
    ) -> Result<(), Response<Body>> {
        if !what.is_empty() {
            self.audit
                .write(&Event::Local {
                    request_id,
                    session,
                    what,
                })
                .map_err(|_| audit_unavailable())?;
        }
        self.sessions
            .update(session, |s| s.answered_locally = true)
            .await
            .map_err(|e| {
                refuse(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "390503",
                    &format!("Superheavy cannot record session state: {e}"),
                )
            })?;
        Ok(())
    }
}

fn secondary_roles(session: &Session) -> String {
    match &session.secondary_roles {
        None => "default".into(),
        Some(SecondaryRoles::All) => "all".into(),
        Some(SecondaryRoles::None) => "none".into(),
        Some(SecondaryRoles::Roles(roles)) => format!("roles:{}", roles.join(",")),
    }
}

fn context<'a>(session: &'a Session, secondary_roles: &'a str) -> Context<'a> {
    Context {
        session: &session.id.0,
        user: session.user.as_deref(),
        role: session.context.role.as_deref(),
        secondary_roles,
        warehouse: session.context.warehouse.as_deref(),
        database: session.context.database.as_deref(),
        schema: session.context.schema.as_deref(),
        parameters: &session.parameters,
        format: session
            .result_format
            .as_deref()
            .and_then(superheavy_router::Format::from_wire),
    }
}

fn answered(body: Bytes, source: &'static str) -> Response<Body> {
    let mut response = Response::new(full(body));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
        .headers_mut()
        .insert(SOURCE_HEADER, HeaderValue::from_static(source));
    response
}

fn answer_error(code: &str, message: &str) -> Response<Body> {
    let mut response = refuse(StatusCode::OK, code, message);
    response
        .headers_mut()
        .insert(SOURCE_HEADER, HeaderValue::from_static("superheavy"));
    response
}

fn drain(mut body: Incoming) {
    tokio::spawn(tokio::time::timeout(DRAIN_DEADLINE, async move {
        while let Some(Ok(_)) = body.frame().await {}
    }));
}

fn holder(client: IpAddr) -> IpAddr {
    match client.to_canonical() {
        IpAddr::V6(v6) => IpAddr::V6(std::net::Ipv6Addr::from(u128::from(v6) & (u128::MAX << 64))),
        v4 => v4,
    }
}

struct Budget {
    pool: Arc<tokio::sync::Semaphore>,
    share: usize,
    held: Arc<std::sync::Mutex<std::collections::HashMap<IpAddr, usize>>>,
}

impl Budget {
    fn new(total: usize, share: usize) -> Self {
        Self {
            pool: Arc::new(tokio::sync::Semaphore::new(total)),
            share,
            held: Arc::default(),
        }
    }

    fn take(&self, client: IpAddr, amount: usize) -> Option<Hold> {
        let mut held = self.held.lock().expect("lock poisoned");
        let client_held = held.get(&client).copied().unwrap_or(0);
        if client_held + amount > self.share {
            return None;
        }
        let permit = self
            .pool
            .clone()
            .try_acquire_many_owned(u32::try_from(amount).ok()?)
            .ok()?;
        held.insert(client, client_held + amount);
        Some(Hold {
            held: self.held.clone(),
            client,
            amount,
            permit,
        })
    }

    fn grow(&self, hold: &mut Hold, more: usize) -> bool {
        let mut held = self.held.lock().expect("lock poisoned");
        let client_held = held.get(&hold.client).copied().unwrap_or(0);
        if client_held + more > self.share {
            return false;
        }
        let Some(permit) = u32::try_from(more)
            .ok()
            .and_then(|more| self.pool.clone().try_acquire_many_owned(more).ok())
        else {
            return false;
        };
        held.insert(hold.client, client_held + more);
        hold.permit.merge(permit);
        hold.amount += more;
        true
    }
}

struct Hold {
    held: Arc<std::sync::Mutex<std::collections::HashMap<IpAddr, usize>>>,
    client: IpAddr,
    amount: usize,
    permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut held = self.held.lock().expect("lock poisoned");
        if let Some(client_held) = held.get_mut(&self.client) {
            *client_held -= self.amount;
            if *client_held == 0 {
                held.remove(&self.client);
            }
        }
    }
}

struct Held {
    bytes: Vec<u8>,
    _hold: Hold,
}

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

struct Upload {
    bytes: Arc<std::sync::Mutex<Option<Bytes>>>,
    len: usize,
    sent: usize,
    expiry: tokio::task::AbortHandle,
}

impl Upload {
    fn new(bytes: Bytes, deadline: tokio::time::Instant) -> Self {
        let len = bytes.len();
        let bytes = Arc::new(std::sync::Mutex::new(Some(bytes)));
        let held = Arc::downgrade(&bytes);
        let expiry = tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            if let Some(held) = held.upgrade() {
                held.lock().expect("lock poisoned").take();
            }
        })
        .abort_handle();
        Self {
            bytes,
            len,
            sent: 0,
            expiry,
        }
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        self.expiry.abort();
    }
}

impl hyper::body::Body for Upload {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        if this.sent == this.len {
            return std::task::Poll::Ready(None);
        }
        let held = this.bytes.lock().expect("lock poisoned");
        let Some(bytes) = held.as_ref() else {
            return std::task::Poll::Ready(Some(
                Err("the request body passed its deadline".into()),
            ));
        };
        let end = (this.sent + UPLOAD_CHUNK).min(this.len);
        let chunk = Bytes::copy_from_slice(&bytes[this.sent..end]);
        drop(held);
        this.sent = end;
        std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.sent == self.len
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        hyper::body::SizeHint::with_exact((self.len - self.sent) as u64)
    }
}

fn busy() -> Response<Body> {
    refuse(
        StatusCode::SERVICE_UNAVAILABLE,
        "390503",
        "Superheavy is reading as many request bodies as it can hold; retry the request.",
    )
}

fn unreadable() -> Response<Body> {
    refuse(
        StatusCode::PAYLOAD_TOO_LARGE,
        "390400",
        "Superheavy: the request body could not be read.",
    )
}

fn audit_outcome(outcome: session::Outcome) -> Outcome {
    match outcome {
        session::Outcome::Succeeded => Outcome::Succeeded,
        session::Outcome::Failed => Outcome::Failed,
        session::Outcome::Running => Outcome::Running,
        session::Outcome::Rejected => Outcome::Rejected,
    }
}

fn sql_api_outcome(status: Option<StatusCode>, readable: bool) -> Outcome {
    match status {
        Some(StatusCode::OK) if readable => Outcome::Succeeded,
        Some(StatusCode::ACCEPTED | StatusCode::TOO_MANY_REQUESTS) => Outcome::Running,
        Some(StatusCode::UNPROCESSABLE_ENTITY | StatusCode::REQUEST_TIMEOUT) => Outcome::Failed,
        Some(s) if s.is_client_error() => Outcome::Rejected,
        _ => Outcome::Unknown,
    }
}

#[derive(Debug, thiserror::Error)]
enum AfterError {
    #[error("Snowflake's answer is not the expected JSON")]
    Unreadable,
    #[error(transparent)]
    Session(#[from] session::Error),
    #[error("audit log: {0}")]
    Audit(#[from] std::io::Error),
}

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let named: Vec<String> = headers
        .get_all(http::header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect();
    for name in named.iter().map(String::as_str).chain(HOP_BY_HOP) {
        headers.remove(name);
    }
}

fn full(bytes: Bytes) -> Body {
    BodyExt::boxed(Full::new(bytes).map_err(|never| match never {}))
}

fn refuse(status: StatusCode, code: &str, message: &str) -> Response<Body> {
    let mut response = Response::new(full(protocol::error_body(code, message).into()));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn audit_unavailable() -> Response<Body> {
    refuse(
        StatusCode::SERVICE_UNAVAILABLE,
        "390503",
        "Superheavy cannot write its audit log, so it forwards nothing.",
    )
}
