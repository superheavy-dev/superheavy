//! Superheavy's front door. It speaks the Snowflake driver protocol on its own host name,
//! forwards every request to Snowflake unchanged, keeps the session map (DESIGN §6.5) and
//! writes the audit log (DESIGN §6.7).

pub mod audit;
pub mod config;
mod edge;
pub mod protocol;
pub mod session;
pub mod statement;
pub mod store;

use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE};
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::Value as Json;
use tokio::net::TcpListener;

use crate::audit::{AuditLog, Event, Outcome};
use crate::config::Config;
use crate::edge::Edge;
use crate::protocol::{Endpoint, MAX_BODY_BYTES};
use crate::session::{Session, SessionId, Sessions, TokenHash};
use crate::statement::Kind;
use crate::store::{DirectoryStore, MemoryStore, SessionStore};

type Body = BoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>;

/// The most request body bytes the front door holds at once, across all requests. A request
/// whose body does not fit waits for others to finish, so memory stays bounded however many
/// clients send large statements.
const BUFFERED_BYTES: usize = 1 << 30;

/// The most memory all requests together may use at once to decode the statements, logins and
/// token renewals the front door reads.
const DECODING_BYTES: usize = 1 << 30;

/// The memory decoding takes for each byte of JSON: serde_json reads a string into a scratch
/// buffer that grows by doubling, and the statement text is then copied out of it.
const DECODING_FACTOR: usize = 3;

/// How long a request may take to send its whole body.
const BODY_DEADLINE: std::time::Duration = std::time::Duration::from_secs(600);

/// How long Snowflake may take to start answering a request. Snowflake answers a statement that
/// is still running with a handle the driver polls, so only a stalled connection waits this
/// long; it holds the request body until then.
const UPSTREAM_DEADLINE: std::time::Duration = std::time::Duration::from_secs(600);

/// The most request body bytes one client may hold at once, so that no single client can spend
/// the whole budget.
const CLIENT_BUFFERED_BYTES: usize = BUFFERED_BYTES / 4;

/// Request bodies are charged in steps of this many bytes.
const CHARGE_CHUNK: usize = 64 << 10;

/// The slowest average rate, in bytes per second, at which a request body may arrive after its
/// first 30 seconds.
const MIN_BODY_RATE: usize = 256 << 10;

/// How long a request may go without sending any of its body.
const BODY_IDLE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

/// How long the front door keeps reading and discarding the body of a request it refused, so
/// the client receives the refusal instead of a reset connection.
const DRAIN_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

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
    #[error("listening on {0}: {1}")]
    Listen(SocketAddr, std::io::Error),
    #[error("opening the audit log: {0}")]
    Audit(std::io::Error),
    #[error("opening the session store: {0}")]
    Store(std::io::Error),
    #[error("TLS client: {0}")]
    Client(std::io::Error),
}

pub struct FrontDoor {
    listener: TcpListener,
    shared: Arc<Shared>,
}

struct Shared {
    edge: Edge,
    http: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    sessions: Sessions<SessionStore>,
    audit: AuditLog,
    buffered: Arc<tokio::sync::Semaphore>,
    clients: Arc<std::sync::Mutex<std::collections::HashMap<IpAddr, usize>>>,
    decoding: tokio::sync::Semaphore,
}

impl FrontDoor {
    pub async fn bind(config: Config) -> Result<Self, Error> {
        let edge = Edge::new(&config)?;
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
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_provider_and_platform_verifier(rustls::crypto::aws_lc_rs::default_provider())
            .map_err(Error::Client)?
            .https_or_http()
            .enable_http1()
            .build();
        Ok(Self {
            listener,
            shared: Arc::new(Shared {
                edge,
                http: Client::builder(TokioExecutor::new()).build(connector),
                sessions: Sessions::new(store),
                audit: AuditLog::open(&config.audit_log, instance).map_err(Error::Audit)?,
                buffered: Arc::new(tokio::sync::Semaphore::new(BUFFERED_BYTES)),
                clients: Arc::default(),
                decoding: tokio::sync::Semaphore::new(DECODING_BYTES),
            }),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .expect("a bound listener has an address")
    }

    /// Serves clients until the process ends. Each request is handled in its own task, so a
    /// client that disconnects does not stop the front door from recording Snowflake's answer
    /// to a statement it already forwarded.
    pub async fn serve(self) {
        loop {
            let Ok((stream, peer)) = self.listener.accept().await else {
                continue;
            };
            let shared = self.shared.clone();
            tokio::spawn(async move {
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
                let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                let result = match &shared.edge.tls {
                    Some(tls) => match tls.accept(stream).await {
                        Ok(stream) => {
                            builder
                                .serve_connection(TokioIo::new(stream), service)
                                .await
                        }
                        Err(_) => return,
                    },
                    None => {
                        builder
                            .serve_connection(TokioIo::new(stream), service)
                            .await
                    }
                };
                drop(result);
            });
        }
    }
}

/// What the front door noted about a request before forwarding it.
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
        rest_changes: u64,
    },
    SqlApi {
        request_id: Option<String>,
    },
    Poll {
        session: SessionId,
        query_id: String,
        rest_changes: u64,
    },
    SqlApiPoll {
        handle: String,
    },
    RestApi {
        session: Option<SessionId>,
        request_id: Option<String>,
        read_only: bool,
    },
    Close {
        session: SessionId,
    },
}

/// Snowflake's answer, as far as the front door could receive it.
enum Answer {
    Received {
        status: StatusCode,
        json: Option<Json>,
    },
    /// The request may have reached Snowflake, but no complete answer came back.
    Lost,
}

impl Shared {
    /// Reads a request body of at most `limit` bytes. The body is charged to the shared budget
    /// and to its client's share as it arrives, so a request holds budget only for bytes it has
    /// sent. When either is spent the request is refused instead of waiting.
    async fn read_body(
        &self,
        client: IpAddr,
        mut body: Incoming,
        limit: usize,
        declared: bool,
    ) -> Result<Bytes, Response<Body>> {
        let start = tokio::time::Instant::now();
        let mut bytes = Vec::new();
        let mut charge = Charge {
            clients: self.clients.clone(),
            client,
            bytes: 0,
            permit: None,
        };
        loop {
            let idle = tokio::time::Instant::now() + BODY_IDLE_DEADLINE;
            let slowest = start
                + BODY_IDLE_DEADLINE
                + std::time::Duration::from_secs_f64(bytes.len() as f64 / MIN_BODY_RATE as f64);
            let until = idle.min(slowest).min(start + BODY_DEADLINE);
            let frame = match tokio::time::timeout_at(until, body.frame()).await {
                Err(_) => {
                    return Err(refuse(
                        StatusCode::REQUEST_TIMEOUT,
                        "390408",
                        "Superheavy: the request body did not arrive in time.",
                    ));
                }
                Ok(None) => break,
                Ok(Some(Err(_))) => return Err(unreadable()),
                Ok(Some(Ok(frame))) => frame,
            };
            let Ok(data) = frame.into_data() else {
                continue;
            };
            let needed = bytes.len() + data.len();
            if needed > limit {
                drain(body);
                return Err(unreadable());
            }
            let charged = needed.div_ceil(CHARGE_CHUNK) * CHARGE_CHUNK;
            if charged > charge.bytes
                && charge
                    .grow(&self.buffered, charged - charge.bytes)
                    .is_none()
            {
                drain(body);
                return Err(busy());
            }
            if declared && bytes.capacity() == 0 {
                bytes.reserve_exact(limit);
            }
            bytes.extend_from_slice(&data);
        }
        Ok(Bytes::from_owner(Budgeted {
            bytes,
            _charge: charge,
        }))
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
        let body = match self
            .read_body(client, body, limit, declared.is_some())
            .await
        {
            Ok(read) => read,
            Err(response) => return response,
        };
        let endpoint = Endpoint::of(&parts.method, &path, parts.uri.query());
        let sent = match self
            .before(
                &endpoint,
                &parts.method,
                &path,
                client,
                &parts.headers,
                parts.uri.query(),
                &body,
            )
            .await
        {
            Ok(sent) => sent,
            Err(response) => return response,
        };

        let path_and_query = parts
            .uri
            .path_and_query()
            .cloned()
            .unwrap_or_else(|| PathAndQuery::from_static("/"));
        let mut upstream = Request::new(Full::new(body));
        *upstream.method_mut() = parts.method.clone();
        *upstream.uri_mut() = self.edge.upstream(path_and_query);
        *upstream.headers_mut() = parts.headers;
        strip_hop_by_hop(upstream.headers_mut());
        let response =
            match tokio::time::timeout(UPSTREAM_DEADLINE, self.http.request(upstream)).await {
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
    ) -> Result<Sent, Response<Body>> {
        let encoding = headers.get(CONTENT_ENCODING);
        let _decoding = match endpoint {
            Endpoint::Login | Endpoint::TokenRenewal | Endpoint::Query | Endpoint::SqlApi => {
                let len = protocol::decoded_len(encoding, body).ok_or_else(unreadable)?;
                Some(
                    self.decoding
                        .try_acquire_many(
                            u32::try_from(DECODING_FACTOR * len)
                                .expect("the body limit fits in u32"),
                        )
                        .map_err(|_| busy())?,
                )
            }
            _ => None,
        };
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
        let no_token = || {
            refuse(
                StatusCode::UNAUTHORIZED,
                "390101",
                "Superheavy could not read the session token in this request.",
            )
        };
        Ok(match (endpoint, token) {
            (Endpoint::Login, _) => {
                let user = protocol::json_body::<protocol::LoginRequest>(encoding, body)
                    .and_then(|r| r.data.login_name);
                self.audit
                    .write(&Event::LoginRequest {
                        client_ip: client,
                        user: user.as_deref(),
                    })
                    .map_err(|_| audit_unavailable())?;
                Sent::Login { user }
            }
            (Endpoint::TokenRenewal, _) => {
                match protocol::json_body::<protocol::RenewalRequest>(encoding, body) {
                    Some(r) => Sent::Renewal {
                        old: TokenHash::of(&r.old_session_token),
                    },
                    None => Sent::Plain,
                }
            }
            (Endpoint::Query | Endpoint::Poll { .. } | Endpoint::Close, None) => {
                return Err(no_token());
            }
            (Endpoint::Query, Some(token)) => {
                let request = protocol::json_body::<protocol::QueryRequest>(encoding, body)
                    .ok_or_else(unreadable)?;
                let statement = statement::classify(&request.sql_text);
                let effect = if statement.multiple {
                    Kind::Unknown
                } else {
                    statement.kind.clone()
                };
                let id = self.sessions.resolve(&token).await.map_err(store_error)?;
                let session = self
                    .sessions
                    .update(&id, |s| s.sent(&statement, request.async_exec))
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| store_error(session::Error::Vanished(id)))?;
                let event = Event::statement(
                    client,
                    request_id.as_deref(),
                    &session,
                    &request.sql_text,
                    &statement.kind,
                );
                self.audit.write(&event).map_err(|_| audit_unavailable())?;
                Sent::Statement {
                    rest_changes: session.rest_changes,
                    session: session.id,
                    kind: effect,
                    request_id,
                }
            }
            (Endpoint::SqlApi, _) => {
                let request = protocol::json_body::<protocol::SqlApiRequest>(encoding, body)
                    .ok_or_else(unreadable)?;
                let kind = statement::classify(&request.statement).kind;
                let event = Event::sql_api_statement(
                    client,
                    request_id.as_deref(),
                    &request.statement,
                    &kind,
                );
                self.audit.write(&event).map_err(|_| audit_unavailable())?;
                Sent::SqlApi { request_id }
            }
            (Endpoint::RestApi, token) => {
                let read_only = method == http::Method::GET;
                let session = match token {
                    Some(token) => {
                        let id = self.sessions.resolve(&token).await.map_err(store_error)?;
                        self.sessions
                            .update(&id, |s| s.rest_api(read_only))
                            .await
                            .map_err(store_error)?
                            .ok_or_else(|| store_error(session::Error::Vanished(id.clone())))?;
                        Some(id)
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
                }
            }
            (Endpoint::SqlApiPoll { handle }, _) => Sent::SqlApiPoll {
                handle: handle.clone(),
            },
            (Endpoint::Poll { query_id }, Some(token)) => {
                let session = match self.sessions.find(&token).await.map_err(store_error)? {
                    Some(id) => self.sessions.get(&id).await.map_err(store_error)?,
                    None => None,
                };
                match session {
                    Some(session) => Sent::Poll {
                        rest_changes: session.rest_changes,
                        session: session.id,
                        query_id: query_id.clone(),
                    },
                    None => Sent::Plain,
                }
            }
            (Endpoint::Close, Some(token)) => {
                match self.sessions.find(&token).await.map_err(store_error)? {
                    Some(session) => Sent::Close { session },
                    None => Sent::Plain,
                }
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

    /// Records Snowflake's answer. A login whose outcome cannot be audited is not handed to the
    /// client; a statement's answer always is, because its record was written before it ran.
    async fn settle(
        &self,
        sent: Sent,
        client: IpAddr,
        answer: Answer,
    ) -> Result<(), Response<Body>> {
        let login = matches!(sent, Sent::Login { .. });
        match self.record(sent, client, answer).await {
            Ok(()) => Ok(()),
            Err(AfterError::Audit(_)) if login => Err(audit_unavailable()),
            Err(e) => {
                eprintln!("front door: {e}");
                Ok(())
            }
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
                rest_changes,
            } => {
                let response = json.and_then(protocol::query_response);
                self.audit.write(&Event::Result {
                    request_id: request_id.as_deref(),
                    session: Some(&session),
                    query_id: response.as_ref().and_then(|r| r.query_id.as_deref()),
                    outcome: response
                        .as_ref()
                        .map_or(Outcome::Unknown, |r| audit_outcome(r.outcome)),
                    code: response.as_ref().and_then(|r| r.code.as_deref()),
                })?;
                self.sessions
                    .update(&session, |s| {
                        match &response {
                            Some(response) => s.answered(&kind, response),
                            None => s.unanswered(),
                        }
                        s.answered_since(rest_changes);
                    })
                    .await?;
                if response.is_none() {
                    return Err(AfterError::Unreadable);
                }
            }
            Sent::SqlApi { request_id } => {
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
            Sent::Poll {
                session,
                query_id,
                rest_changes,
            } => {
                let response = json
                    .and_then(protocol::query_response)
                    .ok_or(AfterError::Unreadable)?;
                let mut finished = false;
                let updated = self
                    .sessions
                    .update(&session, |s| {
                        finished = s.polled(&query_id, &response);
                        s.answered_since(rest_changes);
                    })
                    .await;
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
            } => {
                self.audit.write(&Event::Result {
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
                })?;
                if let Some(session) = &session {
                    self.sessions
                        .update(session, |s| s.rest_api(read_only))
                        .await?;
                }
            }
            Sent::Close { session } => {
                if json.is_some_and(|j| j.get("success") == Some(&Json::Bool(true))) {
                    self.sessions.remove(&session).await?;
                }
            }
        }
        Ok(())
    }
}

/// Reads and discards the rest of a refused request's body for a while, without holding it.
fn drain(mut body: Incoming) {
    tokio::spawn(tokio::time::timeout(DRAIN_DEADLINE, async move {
        while let Some(Ok(_)) = body.frame().await {}
    }));
}

/// A request body, which holds its share of the body budget until the last copy of it is gone.
struct Budgeted {
    bytes: Vec<u8>,
    _charge: Charge,
}

/// The bytes one request body is charged, to the shared budget and to its client's share.
struct Charge {
    clients: Arc<std::sync::Mutex<std::collections::HashMap<IpAddr, usize>>>,
    client: IpAddr,
    bytes: usize,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Charge {
    fn grow(&mut self, budget: &Arc<tokio::sync::Semaphore>, more: usize) -> Option<()> {
        let mut clients = self.clients.lock().expect("lock poisoned");
        let held = clients.entry(self.client).or_default();
        if *held + more > CLIENT_BUFFERED_BYTES {
            return None;
        }
        let permit = budget
            .clone()
            .try_acquire_many_owned(u32::try_from(more).expect("the body limit fits in u32"))
            .ok()?;
        *held += more;
        match &mut self.permit {
            Some(held) => held.merge(permit),
            None => self.permit = Some(permit),
        }
        self.bytes += more;
        Some(())
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        let mut clients = self.clients.lock().expect("lock poisoned");
        if let Some(held) = clients.get_mut(&self.client) {
            *held -= self.bytes;
            if *held == 0 {
                clients.remove(&self.client);
            }
        }
    }
}

impl AsRef<[u8]> for Budgeted {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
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

/// Snowflake's SQL API answers 202 or 429 for a statement still running, 422 for one that
/// failed, 408 for one cancelled at its timeout, and other client errors, such as an expired
/// token, for a request it refused without running anything.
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

/// Removes the headers that describe one connection rather than the message: the fixed
/// hop-by-hop set and every header the Connection header names (RFC 9110 §7.6.1).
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
