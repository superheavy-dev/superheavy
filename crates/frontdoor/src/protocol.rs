//! The parts of Snowflake's driver protocol the front door reads. It never changes what it reads:
//! requests and responses are forwarded byte for byte, and these types are parsed from copies.

use std::collections::BTreeMap;
use std::io::Read;

use serde::Deserialize;
use serde_json::Value as Json;

use crate::session::{Context, Outcome, SessionId};

/// The endpoints whose traffic the session map or the audit log records. Everything else is
/// forwarded untouched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Endpoint {
    Login,
    TokenRenewal,
    Close,
    Query,
    /// A poll for the result of a statement Snowflake is still running.
    Poll {
        query_id: String,
    },
    /// A statement submitted through the SQL API.
    SqlApi,
    /// A request for the status or result of a SQL API statement.
    SqlApiPoll {
        handle: String,
    },
    Other,
}

/// Whether a path is in the plain form Snowflake's drivers send: no dot segments, empty
/// segments (so no trailing slash), percent escapes, semicolons or backslashes. Anything else could reach a Snowflake endpoint
/// under a name the front door does not recognise, after Snowflake normalises it.
pub fn plain_path(path: &str) -> bool {
    path == "/"
        || path.strip_prefix('/').is_some_and(|rest| {
            !path.contains(['%', ';', '\\'])
                && rest
                    .split('/')
                    .all(|segment| !matches!(segment, "" | "." | ".."))
        })
}

impl Endpoint {
    /// The endpoint a request is for. Paths are compared without regard to ASCII case, because
    /// a server may route them that way.
    pub fn of(method: &http::Method, path: &str, query: Option<&str>) -> Self {
        let post = method == http::Method::POST;
        let original = path;
        let lower = path.to_ascii_lowercase();
        let path = lower.as_str();
        let between = |prefix: &str, suffix: &str| {
            path.strip_prefix(prefix)
                .and_then(|rest| rest.strip_suffix(suffix))
                .filter(|id| !id.is_empty() && !id.contains('/'))
                .map(|_| original[prefix.len()..original.len() - suffix.len()].to_owned())
        };
        match path {
            "/session/v1/login-request" if post => Self::Login,
            "/session/token-request" if post => Self::TokenRenewal,
            "/session" if post && has_param(query, "delete", "true") => Self::Close,
            "/queries/v1/query-request" if post => Self::Query,
            "/api/v2/statements" if post => Self::SqlApi,
            _ if method == http::Method::GET => {
                let partition =
                    query.is_some_and(|q| q.split('&').any(|p| p.starts_with("partition=")));
                if let Some(query_id) = between("/queries/", "/result") {
                    Self::Poll { query_id }
                } else if let Some(handle) =
                    between("/api/v2/statements/", "").filter(|_| !partition)
                {
                    Self::SqlApiPoll { handle }
                } else {
                    Self::Other
                }
            }
            _ => Self::Other,
        }
    }
}

fn has_param(query: Option<&str>, name: &str, value: &str) -> bool {
    query.is_some_and(|q| {
        q.split('&')
            .any(|pair| pair.split_once('=') == Some((name, value)))
    })
}

/// The session token from an `Authorization: Snowflake Token="..."` header, read the way
/// Snowflake reads it: the scheme and the parameter name in any case, and the value up to its
/// closing quote. A header with no quoted token has none.
pub fn session_token(authorization: Option<&http::HeaderValue>) -> Option<&str> {
    let value = authorization?.to_str().ok()?.trim();
    let (scheme, params) = value.split_once(char::is_whitespace)?;
    if !scheme.eq_ignore_ascii_case("snowflake") {
        return None;
    }
    let start = params.to_ascii_lowercase().find("token=\"")? + "token=\"".len();
    let (token, _) = params[start..].split_once('"')?;
    (!token.is_empty()).then_some(token)
}

/// Decodes a body as JSON, undoing the gzip that drivers and Snowflake apply.
pub fn json_body<T: for<'de> Deserialize<'de>>(
    content_encoding: Option<&http::HeaderValue>,
    bytes: &[u8],
) -> Option<T> {
    let gzip = content_encoding
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));
    if gzip || bytes.starts_with(&[0x1f, 0x8b]) {
        let mut decoded = Vec::new();
        flate2::read::MultiGzDecoder::new(bytes)
            .read_to_end(&mut decoded)
            .ok()?;
        serde_json::from_slice(&decoded).ok()
    } else {
        serde_json::from_slice(bytes).ok()
    }
}

#[derive(Deserialize)]
pub struct LoginRequest {
    pub data: LoginRequestData,
}

#[derive(Deserialize)]
pub struct LoginRequestData {
    #[serde(rename = "LOGIN_NAME")]
    pub login_name: Option<String>,
}

#[derive(Deserialize)]
struct Envelope<T> {
    #[serde(default)]
    success: bool,
    #[serde(default)]
    code: Option<String>,
    data: Option<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoginData {
    session_id: Option<Json>,
    token: Option<String>,
    #[serde(default)]
    parameters: Vec<Parameter>,
    session_info: Option<SessionInfo>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionInfo {
    database_name: Option<String>,
    schema_name: Option<String>,
    warehouse_name: Option<String>,
    role_name: Option<String>,
}

#[derive(Deserialize)]
struct Parameter {
    name: String,
    value: Json,
}

fn parameters(list: Vec<Parameter>) -> BTreeMap<String, Json> {
    list.into_iter().map(|p| (p.name, p.value)).collect()
}

/// A successful login.
pub struct LoginResponse {
    pub session: SessionId,
    pub token: String,
    pub context: Context,
    pub parameters: BTreeMap<String, Json>,
}

/// The outcome of a login: the session it opened, or Snowflake's error code.
pub fn login_response(json: Json) -> Result<LoginResponse, Option<String>> {
    let envelope: Envelope<LoginData> = serde_json::from_value(json).map_err(|_| None)?;
    let data = envelope
        .data
        .filter(|_| envelope.success)
        .ok_or(envelope.code)?;
    let session = match data.session_id {
        Some(Json::Number(n)) => n.to_string(),
        Some(Json::String(s)) => s,
        _ => return Err(None),
    };
    let info = data.session_info;
    Ok(LoginResponse {
        session: SessionId(session),
        token: data.token.ok_or(None)?,
        context: info.map_or_else(Context::default, |i| Context {
            role: i.role_name,
            warehouse: i.warehouse_name,
            database: i.database_name,
            schema: i.schema_name,
        }),
        parameters: parameters(data.parameters),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryRequest {
    pub sql_text: String,
    #[serde(default)]
    pub async_exec: bool,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct QueryData {
    query_id: Option<String>,
    #[serde(default)]
    parameters: Vec<Parameter>,
    final_database_name: Option<Json>,
    final_schema_name: Option<Json>,
    final_warehouse_name: Option<Json>,
    final_role_name: Option<Json>,
}

/// Snowflake's answer to a statement, or to a poll for one.
pub struct QueryResponse {
    pub outcome: Outcome,
    pub code: Option<String>,
    pub query_id: Option<String>,
    /// The session's context after the statement, when the response reports it.
    pub context: Option<Context>,
    pub parameters: BTreeMap<String, Json>,
}

const RUNNING: [&str; 2] = ["333333", "333334"];

pub fn query_response(json: Json) -> Option<QueryResponse> {
    let envelope: Envelope<QueryData> = serde_json::from_value(json).ok()?;
    let data = envelope.data.unwrap_or_default();
    let name = |v: Option<Json>| match v {
        Some(Json::String(s)) if !s.is_empty() => Some(s),
        _ => None,
    };
    let reports_context = [
        &data.final_database_name,
        &data.final_schema_name,
        &data.final_warehouse_name,
        &data.final_role_name,
    ]
    .iter()
    .any(|v| v.is_some());
    let outcome = match (&envelope.code, envelope.success) {
        (Some(code), true) if RUNNING.contains(&code.as_str()) => Outcome::Running,
        (_, true) => Outcome::Succeeded,
        // Snowflake's 390xxx codes refuse the request itself, such as an expired session
        // token, before any statement runs or finishes; the driver renews and asks again.
        (Some(code), false) if code.starts_with("390") => Outcome::Rejected,
        (_, false) => Outcome::Failed,
    };
    Some(QueryResponse {
        outcome,
        code: envelope.code,
        query_id: data.query_id,
        context: reports_context.then(|| Context {
            role: name(data.final_role_name),
            warehouse: name(data.final_warehouse_name),
            database: name(data.final_database_name),
            schema: name(data.final_schema_name),
        }),
        parameters: parameters(data.parameters),
    })
}

#[derive(Deserialize)]
pub struct SqlApiRequest {
    pub statement: String,
}

/// Snowflake's answer to a SQL API request: the statement handle and code, if it has them.
pub fn sql_api_response(json: Option<&Json>) -> (Option<String>, Option<String>) {
    let field = |name: &str| {
        json.and_then(|j| j.get(name))
            .and_then(Json::as_str)
            .map(str::to_owned)
    };
    (field("statementHandle"), field("code"))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RenewalRequest {
    pub old_session_token: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RenewalData {
    session_token: String,
}

/// The new session token from a successful renewal.
pub fn renewed_token(json: Json) -> Option<String> {
    let envelope: Envelope<RenewalData> = serde_json::from_value(json).ok()?;
    envelope
        .data
        .filter(|_| envelope.success)
        .map(|d| d.session_token)
}

/// The JSON body drivers expect when a request fails, so they show `message` to the user.
pub fn error_body(code: &str, message: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "data": null,
        "code": code,
        "message": message,
        "success": false,
    }))
    .expect("JSON values always serialize")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn endpoints() {
        let post = http::Method::POST;
        let get = http::Method::GET;
        assert_eq!(
            Endpoint::of(&post, "/session/v1/login-request", Some("databaseName=D")),
            Endpoint::Login
        );
        assert_eq!(
            Endpoint::of(&post, "/session", Some("delete=true&request_id=1")),
            Endpoint::Close
        );
        assert_eq!(Endpoint::of(&post, "/session", None), Endpoint::Other);
        assert_eq!(
            Endpoint::of(&post, "/Queries/V1/Query-Request", None),
            Endpoint::Query
        );
        assert_eq!(
            Endpoint::of(&get, "/QUERIES/01AB-2/RESULT", None),
            Endpoint::Poll {
                query_id: "01AB-2".into()
            }
        );
        assert_eq!(
            Endpoint::of(&get, "/queries/01b-2/result", None),
            Endpoint::Poll {
                query_id: "01b-2".into()
            }
        );
        assert_eq!(
            Endpoint::of(&get, "/queries//result", None),
            Endpoint::Other
        );
        assert_eq!(
            Endpoint::of(&post, "/api/v2/statements", Some("requestId=1")),
            Endpoint::SqlApi
        );
        assert_eq!(
            Endpoint::of(&get, "/api/v2/statements/h1", None),
            Endpoint::SqlApiPoll {
                handle: "h1".into()
            }
        );
        assert_eq!(
            Endpoint::of(&get, "/api/v2/statements/h1", Some("partition=2")),
            Endpoint::Other
        );
        assert_eq!(
            Endpoint::of(&post, "/api/v2/statements/h1/cancel", None),
            Endpoint::Other
        );
        assert_eq!(
            Endpoint::of(&post, "/session/heartbeat", None),
            Endpoint::Other
        );
    }

    #[test]
    fn only_plain_paths_pass() {
        for path in ["/", "/queries/v1/query-request", "/queries/01b-2/result"] {
            assert!(plain_path(path), "{path}");
        }
        for path in [
            "",
            "queries",
            "/queries/v1/./query-request",
            "/queries/x/../v1/query-request",
            "/queries/v1/%2e/query-request",
            "/queries/v1/query%2Drequest",
            "/queries//v1/query-request",
            "/session/",
            "/queries/v1/query-request/",
            "//queries/v1/query-request",
            "/queries/v1/query-request;x=1",
            "/queries\\v1",
        ] {
            assert!(!plain_path(path), "{path}");
        }
    }

    #[test]
    fn token_header() {
        let v = http::HeaderValue::from_static("Snowflake Token=\"abc\"");
        assert_eq!(session_token(Some(&v)), Some("abc"));
        for header in [
            "snowflake Token=\"abc\"",
            "Snowflake token=\"abc\"",
            "Snowflake  Token=\"abc\"",
            "Snowflake Token=\"abc\", x=\"y\"",
            "Snowflake x=\"y\", Token=\"abc\"",
            "Snowflake Token=\"abc\" Token=\"other\"",
            "Snowflake Token=\"abc\";",
            "Snowflake Token=\"abc\"x",
        ] {
            let v = http::HeaderValue::from_str(header).unwrap();
            assert_eq!(session_token(Some(&v)), Some("abc"), "{header}");
        }
        for header in [
            "Basic abc",
            "Snowflake",
            "Snowflake Token=\"\"",
            "Snowflake Token=abc",
            "Snowflake Token=\"abc",
            "Bearer Token=\"abc\"",
        ] {
            let v = http::HeaderValue::from_str(header).unwrap();
            assert_eq!(session_token(Some(&v)), None, "{header}");
        }
    }

    #[test]
    fn running_statements_are_not_finished() {
        let r = query_response(json!({
            "data": {"queryId": "q1", "getResultUrl": "/queries/q1/result"},
            "code": "333334", "message": "in progress", "success": true
        }))
        .unwrap();
        assert_eq!(r.outcome, Outcome::Running);
        assert!(r.context.is_none());
    }

    #[test]
    fn null_names_clear_context() {
        let r = query_response(json!({
            "data": {"queryId": "q1", "finalRoleName": "R", "finalSchemaName": null,
                     "finalDatabaseName": "D", "finalWarehouseName": "W"},
            "code": null, "success": true
        }))
        .unwrap();
        assert_eq!(
            r.context,
            Some(Context {
                role: Some("R".into()),
                warehouse: Some("W".into()),
                database: Some("D".into()),
                schema: None
            })
        );
    }
}
