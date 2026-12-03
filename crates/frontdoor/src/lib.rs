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
use futures_util::TryStreamExt;
use http::header::{AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, Limited, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::Value as Json;
use tokio::net::TcpListener;

use crate::audit::{AuditLog, Event};
use crate::config::Config;
use crate::edge::Edge;
use crate::protocol::Endpoint;
use crate::session::{Session, SessionId, Sessions, TokenHash};
use crate::statement::Kind;
use crate::store::{DirectoryStore, MemoryStore, SessionStore};

type Body = BoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>;

/// The largest request body the front door reads. Snowflake limits statement text to 1 MB;
/// the rest of this allows for bind values.
const MAX_REQUEST_BYTES: usize = 64 << 20;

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
    #[error("HTTP client: {0}")]
    Client(#[from] reqwest::Error),
}

pub struct FrontDoor {
    listener: TcpListener,
    shared: Arc<Shared>,
}

struct Shared {
    edge: Edge,
    http: reqwest::Client,
    sessions: Sessions<SessionStore>,
    audit: AuditLog,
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
        let http = reqwest::Client::builder()
            .no_gzip()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            listener,
            shared: Arc::new(Shared {
                edge,
                http,
                sessions: Sessions::new(store),
                audit: AuditLog::open(&config.audit_log, instance).map_err(Error::Audit)?,
            }),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .expect("a bound listener has an address")
    }

    /// Serves clients until the process ends.
    pub async fn serve(self) {
        loop {
            let Ok((stream, peer)) = self.listener.accept().await else {
                continue;
            };
            let shared = self.shared.clone();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|request| {
                    let shared = shared.clone();
                    async move { Ok::<_, Infallible>(shared.handle(peer.ip(), request).await) }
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
    },
    Poll {
        session: SessionId,
        query_id: String,
    },
    Close {
        session: SessionId,
    },
}

impl Shared {
    async fn handle(&self, peer: IpAddr, request: Request<Incoming>) -> Response<Body> {
        let client = self.edge.client(peer, request.headers());
        let (parts, body) = request.into_parts();
        let path = parts.uri.path().to_owned();
        if !self.edge.admits(client) {
            return match self.audit.write(&Event::Refused {
                client_ip: client,
                path: &path,
            }) {
                Ok(()) => refuse(
                    StatusCode::FORBIDDEN,
                    "390422",
                    &format!(
                        "Superheavy: client address {client} is not on the front door's allowlist."
                    ),
                ),
                Err(_) => audit_unavailable(),
            };
        }
        let body = match Limited::new(body, MAX_REQUEST_BYTES).collect().await {
            Ok(body) => body.to_bytes(),
            Err(_) => {
                return refuse(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "390400",
                    "Superheavy: the request body could not be read.",
                );
            }
        };
        let endpoint = Endpoint::of(&parts.method, &path, parts.uri.query());
        let sent = match self
            .before(&endpoint, client, &parts.headers, parts.uri.query(), &body)
            .await
        {
            Ok(sent) => sent,
            Err(response) => return response,
        };

        let path_and_query = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let mut upstream = self
            .http
            .request(parts.method.clone(), self.edge.upstream(path_and_query))
            .body(body);
        for (name, value) in &parts.headers {
            if !HOP_BY_HOP.contains(&name.as_str()) && name != http::header::CONTENT_LENGTH {
                upstream = upstream.header(name, value);
            }
        }
        let response = match upstream.send().await {
            Ok(response) => response,
            Err(e) => {
                return refuse(
                    StatusCode::BAD_GATEWAY,
                    "390502",
                    &format!("Superheavy could not reach Snowflake: {e}"),
                );
            }
        };

        let status = response.status();
        let mut headers = response.headers().clone();
        for name in HOP_BY_HOP {
            headers.remove(name);
        }
        let body: Body = if matches!(sent, Sent::Plain) {
            BodyExt::boxed(StreamBody::new(
                response
                    .bytes_stream()
                    .map_ok(Frame::data)
                    .map_err(|e| Box::new(e) as _),
            ))
        } else {
            let bytes = match response.bytes().await {
                Ok(bytes) => bytes,
                Err(e) => {
                    return refuse(
                        StatusCode::BAD_GATEWAY,
                        "390502",
                        &format!("Superheavy lost Snowflake's response: {e}"),
                    );
                }
            };
            let json = protocol::json_body::<Json>(headers.get(CONTENT_ENCODING), &bytes);
            if let Err(e) = self.after(sent, client, json).await {
                eprintln!("front door: session map not updated for {path}: {e}");
            }
            full(bytes)
        };
        let mut out = Response::new(body);
        *out.status_mut() = status;
        *out.headers_mut() = headers;
        out
    }

    async fn before(
        &self,
        endpoint: &Endpoint,
        client: IpAddr,
        headers: &HeaderMap,
        query: Option<&str>,
        body: &[u8],
    ) -> Result<Sent, Response<Body>> {
        let encoding = headers.get(CONTENT_ENCODING);
        let token = protocol::session_token(headers.get(AUTHORIZATION)).map(TokenHash::of);
        let store_error = |e: session::Error| {
            refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "390503",
                &format!("Superheavy cannot record session state: {e}"),
            )
        };
        Ok(match (endpoint, token) {
            (Endpoint::Login, _) => Sent::Login {
                user: protocol::json_body::<protocol::LoginRequest>(encoding, body)
                    .and_then(|r| r.data.login_name),
            },
            (Endpoint::TokenRenewal, _) => {
                match protocol::json_body::<protocol::RenewalRequest>(encoding, body) {
                    Some(r) => Sent::Renewal {
                        old: TokenHash::of(&r.old_session_token),
                    },
                    None => Sent::Plain,
                }
            }
            (Endpoint::Query, Some(token)) => {
                let Some(request) = protocol::json_body::<protocol::QueryRequest>(encoding, body)
                else {
                    return Err(refuse(
                        StatusCode::BAD_REQUEST,
                        "390400",
                        "Superheavy could not read the statement in this request.",
                    ));
                };
                let statement = statement::classify(&request.sql_text);
                let id = self.sessions.resolve(&token).await.map_err(store_error)?;
                let session = self
                    .sessions
                    .update(&id, |s| s.sent(&statement, request.async_exec))
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| store_error(session::Error::Vanished(id.clone())))?;
                let request_id = query.and_then(|q| {
                    q.split('&')
                        .find_map(|pair| pair.strip_prefix("requestId="))
                        .map(str::to_owned)
                });
                let event = Event::statement(
                    client,
                    request_id.as_deref(),
                    &session,
                    &request.sql_text,
                    &statement.kind,
                );
                self.audit.write(&event).map_err(|_| audit_unavailable())?;
                Sent::Statement {
                    session: id,
                    kind: statement.kind,
                    request_id,
                }
            }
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
                match self.sessions.find(&token).await.map_err(store_error)? {
                    Some(session) => Sent::Close { session },
                    None => Sent::Plain,
                }
            }
            _ => Sent::Plain,
        })
    }

    async fn after(
        &self,
        sent: Sent,
        client: IpAddr,
        json: Option<Json>,
    ) -> Result<(), AfterError> {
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
                    success: outcome.is_ok(),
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
            } => {
                let response = json.and_then(protocol::query_response);
                self.audit.write(&Event::Result {
                    request_id: request_id.as_deref(),
                    session: &session,
                    query_id: response.as_ref().and_then(|r| r.query_id.as_deref()),
                    success: response
                        .as_ref()
                        .is_some_and(|r| r.outcome != session::Outcome::Failed),
                    code: response.as_ref().and_then(|r| r.code.as_deref()),
                })?;
                let response = response.ok_or(AfterError::Unreadable)?;
                self.sessions
                    .update(&session, |s| s.answered(&kind, &response))
                    .await?;
            }
            Sent::Poll { session, query_id } => {
                let response = json
                    .and_then(protocol::query_response)
                    .ok_or(AfterError::Unreadable)?;
                self.sessions
                    .update(&session, |s| s.polled(&query_id, &response))
                    .await?;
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

#[derive(Debug, thiserror::Error)]
enum AfterError {
    #[error("Snowflake's response is not the expected JSON")]
    Unreadable,
    #[error(transparent)]
    Session(#[from] session::Error),
    #[error("audit log: {0}")]
    Audit(#[from] std::io::Error),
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
