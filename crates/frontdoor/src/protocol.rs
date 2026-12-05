//! The parts of Snowflake's driver protocol the front door reads. It never changes what it reads:
//! requests and responses are forwarded byte for byte, and these types are parsed from copies.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::Read;

use serde::Deserialize;
use serde_json::Value as Json;
use serde_json::value::RawValue;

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
    SqlApi,
    /// A request for the status or result of a SQL API statement.
    SqlApiPoll {
        handle: String,
    },
    /// A request to Snowflake's REST API for an object such as a database, a table or a
    /// procedure.
    RestApi,
    Other,
}

/// Whether a path is in a form Snowflake's drivers send.
pub fn driver_path(method: &http::Method, path: &str) -> bool {
    if plain_path(path) {
        return true;
    }
    // Snowflake: Python connector 5.x asks for a query's status at /monitoring/queries//<query id>.
    if let Some(query_id) = path.strip_prefix("/monitoring/queries//") {
        return method == http::Method::GET
            && !query_id.is_empty()
            && query_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-');
    }
    // Snowflake: the CLI and the Python connector address REST API collections with a trailing
    // slash.
    path.strip_suffix('/')
        .is_some_and(|path| plain_path(path) && rest_api(&path.to_ascii_lowercase()))
}

fn plain_path(path: &str) -> bool {
    path == "/"
        || path.strip_prefix('/').is_some_and(|rest| {
            !path.contains(['%', ';', '\\'])
                && rest
                    .split('/')
                    .all(|segment| !matches!(segment, "" | "." | ".."))
        })
}

impl Endpoint {
    /// Paths are compared without regard to ASCII case.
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
            _ if rest_api(path) => Self::RestApi,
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

fn rest_api(path: &str) -> bool {
    path.strip_prefix("/api/v2/")
        .is_some_and(|rest| rest != "statements" && !rest.starts_with("statements/"))
}

fn has_param(query: Option<&str>, name: &str, value: &str) -> bool {
    query.is_some_and(|q| {
        q.split('&')
            .any(|pair| pair.split_once('=') == Some((name, value)))
    })
}

/// The session token from an `Authorization: Snowflake Token="..."` header, read the way
/// Snowflake reads it: the scheme and the parameter name in any case, the token as the first
/// parameter after a space, and its value up to the closing quote. A header with no quoted token
/// in that place has none.
pub fn session_token(authorization: Option<&http::HeaderValue>) -> Option<&str> {
    const NAME: &str = "token=\"";
    let value = authorization?.to_str().ok()?.trim();
    let (scheme, params) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("snowflake") {
        return None;
    }
    let params = params.trim_start_matches(' ');
    if !params.get(..NAME.len())?.eq_ignore_ascii_case(NAME) {
        return None;
    }
    let (token, _) = params[NAME.len()..].split_once('"')?;
    (!token.is_empty()).then_some(token)
}

/// Whether an `Authorization` header uses the `Snowflake` scheme, whether or not a session
/// token can be read from it. The scheme is the whole first token, compared case-insensitively
/// on the raw header bytes, so `Snowflake-Example` is another scheme.
pub fn snowflake_scheme(authorization: Option<&http::HeaderValue>) -> bool {
    const SCHEME: &[u8] = b"snowflake";
    let Some(value) = authorization.map(|v| v.as_bytes().trim_ascii_start()) else {
        return false;
    };
    value
        .get(..SCHEME.len())
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case(SCHEME))
        && matches!(value.get(SCHEME.len()), None | Some(b' ' | b'\t'))
}

/// The largest request body the front door reads, and the most JSON it decodes from one gzip
/// body.
pub const MAX_BODY_BYTES: usize = 256 << 20;

fn gzip(content_encoding: Option<&http::HeaderValue>, bytes: &[u8]) -> bool {
    content_encoding
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("gzip"))
        || bytes.starts_with(&[0x1f, 0x8b])
}

/// How many bytes of JSON a body holds once its gzip is undone, or None when that is more than
/// the front door reads. A gzip stream that is not valid counts up to where it breaks.
pub fn decoded_len(content_encoding: Option<&http::HeaderValue>, bytes: &[u8]) -> Option<usize> {
    if !gzip(content_encoding, bytes) {
        return Some(bytes.len());
    }
    let mut decoder = flate2::read::MultiGzDecoder::new(bytes).take(MAX_BODY_BYTES as u64 + 1);
    let mut buffer = [0; 64 << 10];
    let mut len = 0;
    while let Ok(n @ 1..) = decoder.read(&mut buffer) {
        len += n;
    }
    (len <= MAX_BODY_BYTES).then_some(len)
}

/// Decodes a body as JSON, undoing the gzip that drivers and Snowflake apply. Gzip is decoded
/// as it is parsed, so no decoded copy of the body is held.
pub fn json_body<T: for<'de> Deserialize<'de>>(
    content_encoding: Option<&http::HeaderValue>,
    bytes: &[u8],
) -> Option<T> {
    json_body_within(content_encoding, bytes, MAX_BODY_BYTES)
}

fn json_body_within<T: for<'de> Deserialize<'de>>(
    content_encoding: Option<&http::HeaderValue>,
    bytes: &[u8],
    limit: usize,
) -> Option<T> {
    if !gzip(content_encoding, bytes) {
        return serde_json::from_slice(bytes).ok();
    }
    let mut decoded =
        std::io::BufReader::new(flate2::read::MultiGzDecoder::new(bytes).take(limit as u64 + 1));
    let mut json = serde_json::Deserializer::from_reader(&mut decoded);
    let value = T::deserialize(&mut json).ok()?;
    json.end().ok()?;
    (decoded.into_inner().limit() > 0).then_some(value)
}

/// A request's JSON, decoded from gzip into memory when it was compressed. The decoded copy is
/// charged to `budget`; None when it does not fit or the gzip is not valid.
pub fn request_json<'a>(
    content_encoding: Option<&http::HeaderValue>,
    bytes: &'a [u8],
    budget: &mut usize,
) -> Option<Cow<'a, [u8]>> {
    if !gzip(content_encoding, bytes) {
        return Some(Cow::Borrowed(bytes));
    }
    let len = decoded_len(content_encoding, bytes).filter(|&len| len <= *budget)?;
    *budget -= len;
    let mut json = Vec::with_capacity(len);
    flate2::read::MultiGzDecoder::new(bytes)
        .take(len as u64)
        .read_to_end(&mut json)
        .ok()?;
    (json.len() == len).then_some(Cow::Owned(json))
}

/// A JSON string in a request needs more memory to unescape than the request has left.
#[derive(Debug)]
pub struct TooLarge;

/// The text of a JSON string in a request, or None for any other JSON value. Text without escapes
/// is borrowed; text with escapes is copied into exactly its size, which is charged to `budget`.
pub fn text<'a>(raw: &'a RawValue, budget: &mut usize) -> Result<Option<Cow<'a, str>>, TooLarge> {
    let Some(inner) = raw
        .get()
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
    else {
        return Ok(None);
    };
    if !inner.contains('\\') {
        return Ok(Some(Cow::Borrowed(inner)));
    }
    if inner.len() > *budget {
        return Err(TooLarge);
    }
    *budget -= inner.len();
    Ok(unescape(inner).map(Cow::Owned))
}

fn unescape(escaped: &str) -> Option<String> {
    fn hex(chars: &mut std::str::Chars<'_>) -> Option<u32> {
        (0..4).try_fold(0, |n, _| Some(n * 16 + chars.next()?.to_digit(16)?))
    }
    let mut text = String::with_capacity(escaped.len());
    let mut chars = escaped.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            text.push(c);
            continue;
        }
        text.push(match chars.next()? {
            '"' => '"',
            '\\' => '\\',
            '/' => '/',
            'b' => '\u{8}',
            'f' => '\u{c}',
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'u' => match hex(&mut chars)? {
                high @ 0xD800..0xDC00 => {
                    if chars.next()? != '\\' || chars.next()? != 'u' {
                        return None;
                    }
                    let low = hex(&mut chars).filter(|n| (0xDC00..0xE000).contains(n))?;
                    char::from_u32(0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00))?
                }
                code => char::from_u32(code)?,
            },
            _ => return None,
        });
    }
    Some(text)
}

#[derive(Deserialize)]
pub struct LoginRequest<'a> {
    #[serde(borrow)]
    pub data: LoginRequestData<'a>,
}

#[derive(Deserialize)]
pub struct LoginRequestData<'a> {
    #[serde(rename = "LOGIN_NAME", borrow)]
    pub login_name: Option<&'a RawValue>,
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
pub struct QueryRequest<'a> {
    #[serde(borrow)]
    pub sql_text: &'a RawValue,
    #[serde(default)]
    pub async_exec: bool,
    #[serde(default)]
    pub describe_only: bool,
    #[serde(default, borrow)]
    pub bindings: Option<&'a RawValue>,
    #[serde(default, borrow)]
    pub parameters: Option<&'a RawValue>,
    #[serde(default)]
    pub bind_stage: Option<String>,
}

impl QueryRequest<'_> {
    /// Whether the request asks for something beyond running its text with its bind values in
    /// place: a stage holding bind values, a describe-only answer, or statement parameters other
    /// than ones in [`RESULT_NEUTRAL`].
    pub fn qualified(&self) -> bool {
        self.describe_only || self.bind_stage.is_some() || self.parameterized()
    }

    /// The bind values sent inline with the statement, when there are any.
    pub fn bindings(&self) -> Option<&RawValue> {
        self.bindings.filter(|raw| given(Some(raw)))
    }

    fn parameterized(&self) -> bool {
        self.parameters.is_some_and(|raw| {
            raw.get().trim() != "null"
                && !serde_json::from_str::<BTreeMap<String, &RawValue>>(raw.get()).is_ok_and(|p| {
                    p.keys()
                        .all(|k| RESULT_NEUTRAL.contains(&k.to_ascii_uppercase().as_str()))
                })
        })
    }

    /// What, beyond its text, keeps the request off the mirror, as telemetry names it: an option
    /// [`QueryRequest::qualified`] reports, or else bind values that could not be put into the text.
    pub fn option(&self) -> &'static str {
        let staged = self.bind_stage.is_some();
        if !staged && self.async_exec {
            "async_exec"
        } else if !staged && self.describe_only {
            "describe_only"
        } else if !staged && self.parameterized() {
            "statement_parameters"
        } else {
            "bind_var"
        }
    }
}

fn given(raw: Option<&RawValue>) -> bool {
    raw.is_some_and(|r| !matches!(r.get().trim(), "null" | "{}" | "[]"))
}

/// Parameters that change no statement's result, its column metadata or how a driver decodes
/// it, whether a client sets them for its session or sends them with one statement
/// (https://docs.snowflake.com/en/sql-reference/parameters): QUERY_TAG labels statements in
/// Snowflake's query history. Snowflake's JDBC driver sends NEW_SQL_FORMAT with every statement; it decides
/// how Snowflake reads bind values staged for the statement, and a statement with staged bind values
/// is never answered from the mirror.
pub const RESULT_NEUTRAL: &[&str] = &["QUERY_TAG", "NEW_SQL_FORMAT"];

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
    query_result_format: Option<String>,
}

/// Snowflake's answer to a statement, or to a poll for one.
pub struct QueryResponse {
    pub outcome: Outcome,
    pub code: Option<String>,
    pub query_id: Option<String>,
    /// The session's context after the statement, when the response reports it.
    pub context: Option<Context>,
    pub parameters: BTreeMap<String, Json>,
    /// The result format the answer carries its rows in, when it carries rows.
    pub result_format: Option<String>,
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
        // Snowflake: 390xxx codes refuse the request itself, such as an expired session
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
        result_format: data.query_result_format,
    })
}

#[derive(Deserialize)]
pub struct SqlApiRequest<'a> {
    #[serde(borrow)]
    pub statement: &'a RawValue,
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
pub struct RenewalRequest<'a> {
    #[serde(borrow)]
    pub old_session_token: &'a RawValue,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RenewalData {
    session_token: String,
}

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
        for (method, path) in [
            (&get, "/api/v2/databases"),
            (&get, "/api/v2/databases/"),
            (&post, "/api/v2/databases/DB/schemas/S/procedures/P:call"),
            (&post, "/api/v2/statements-x"),
        ] {
            assert_eq!(
                Endpoint::of(method, path, None),
                Endpoint::RestApi,
                "{path}"
            );
        }
        assert_eq!(
            Endpoint::of(&get, "/monitoring/queries//01b-2", None),
            Endpoint::Other
        );
    }

    #[test]
    fn only_driver_paths_pass() {
        let get = http::Method::GET;
        let post = http::Method::POST;
        for (method, path) in [
            (&post, "/"),
            (&post, "/queries/v1/query-request"),
            (&get, "/queries/01b-2/result"),
            (
                &get,
                "/monitoring/queries//01c8d35e-0002-78eb-0001-b7c2001088de",
            ),
            (&get, "/api/v2/databases/"),
            (&post, "/api/v2/databases/DB/schemas/"),
        ] {
            assert!(driver_path(method, path), "{method} {path}");
        }
        assert!(!driver_path(&post, "/monitoring/queries//01b-2"));
        for path in [
            "/monitoring/queries//",
            "/monitoring/queries///01b-2",
            "/monitoring//queries/01b-2",
            "/monitoring/queries//01b-2/",
            "/monitoring/queries//01b-2/result",
            "/monitoring/queries//..",
            "/monitoring/queries//%30",
            "/api/v2/",
            "/api/v2/statements/",
            "/api/v2/statements//",
            "/api/v2//statements",
            "/api/v2/statements/h1/",
            "/api/v2/statements/h1/cancel/",
            "/API/V2/STATEMENTS/",
            "/api/v2//databases/",
            "/api/v2/databases//",
            "/api/v2/./databases/",
        ] {
            for method in [&get, &post] {
                assert!(!driver_path(method, path), "{method} {path}");
            }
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
            for method in [&get, &post] {
                assert!(!driver_path(method, path), "{method} {path}");
            }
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
            "Snowflake Token=\"abc\", masterToken=\"other\"",
            "Snowflake TOKEN=\"abc\", Token=\"other\"",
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
            "Snowflake x=\"y\", Token=\"abc\"",
            "Snowflake masterToken=\"other\", Token=\"abc\"",
            "Snowflake xtoken=\"other\", Token=\"abc\"",
            "Snowflake x=\"Token=\\\"other\\\"\", Token=\"abc\"",
            "Snowflake\tToken=\"abc\"",
            "Snowflake,Token=\"abc\"",
            "Snowflake Token =\"abc\"",
            "Snowflake Token= \"abc\"",
        ] {
            let v = http::HeaderValue::from_str(header).unwrap();
            assert_eq!(session_token(Some(&v)), None, "{header}");
        }
    }

    #[test]
    fn snowflake_scheme_ends_where_the_scheme_token_ends() {
        for header in [
            &b"Snowflake Token=\"abc\""[..],
            b"snowflake\tToken=\"abc\"",
            b"Snowflake",
            b"  SNOWFLAKE x=\"y\"",
            b"Snowflake Token=\"abc\", x=\"\xff\"",
        ] {
            let v = http::HeaderValue::from_bytes(header).unwrap();
            assert!(snowflake_scheme(Some(&v)), "{header:?}");
        }
        for header in [
            &b"Snowflake-Example abc"[..],
            b"SnowflakeX abc",
            b"Snowflakes Token=\"abc\"",
            b"Snowflake,Token=\"abc\"",
            b"Bearer abc",
            b"Snow",
        ] {
            let v = http::HeaderValue::from_bytes(header).unwrap();
            assert!(!snowflake_scheme(Some(&v)), "{header:?}");
        }
        assert!(!snowflake_scheme(None));
    }

    #[test]
    fn only_a_bind_stage_describe_only_or_a_result_changing_parameter_qualify_a_request() {
        let qualified = |body: &str| {
            serde_json::from_str::<QueryRequest>(body)
                .unwrap()
                .qualified()
        };
        for plain in [
            r#"{"sqlText": "select 1"}"#,
            r#"{"sqlText": "select 1", "bindings": null, "parameters": {}}"#,
            r#"{"sqlText": "select 1", "bindings": {}, "parameters": null}"#,
            r#"{"sqlText": "select 1", "parameters": {"NEW_SQL_FORMAT": false}}"#,
            r#"{"sqlText": "select 1", "parameters": {"query_tag": "x", "NEW_SQL_FORMAT": false}}"#,
            r#"{"sqlText": "select ?", "bindings": {"1": {"type": "FIXED", "value": "1"}}}"#,
        ] {
            assert!(!qualified(plain), "{plain}");
        }
        for options in [
            r#"{"sqlText": "select 1", "describeOnly": true}"#,
            r#"{"sqlText": "insert into t values (?)", "bindStage": "@stage/b", "parameters": {"NEW_SQL_FORMAT": true}}"#,
            r#"{"sqlText": "select 1", "parameters": {"NEW_SQL_FORMAT": false, "WEEK_START": 1}}"#,
            r#"{"sqlText": "select 1", "parameters": {"TIMEZONE": "UTC"}}"#,
            r#"{"sqlText": "select 1", "parameters": {"USE_CACHED_RESULT": false}}"#,
            r#"{"sqlText": "select 1", "parameters": [["QUERY_TAG", "x"]]}"#,
        ] {
            assert!(qualified(options), "{options}");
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

    #[test]
    fn text_is_unescaped_as_serde_json_does_and_charged_only_when_copied() {
        for json in [
            r#""plain""#,
            r#""quote \" slash \\ \/ \b\f\n\r\t""#,
            r#""\u00e9\u4e2d\ud83d\ude00 tail""#,
            r#""""#,
        ] {
            let raw: Box<RawValue> = serde_json::from_str(json).unwrap();
            let mut budget = json.len();
            let text = text(&raw, &mut budget).unwrap().unwrap();
            assert_eq!(text, serde_json::from_str::<String>(json).unwrap());
            let copied = matches!(text, Cow::Owned(_));
            assert_eq!(budget, if copied { 2 } else { json.len() });
        }
        let raw: Box<RawValue> = serde_json::from_str(r#""a\nb""#).unwrap();
        assert!(text(&raw, &mut 3).is_err());
        let raw: Box<RawValue> = serde_json::from_str("null").unwrap();
        assert!(text(&raw, &mut 0).unwrap().is_none());
    }

    #[test]
    fn gzip_json_must_end_within_the_limit() {
        use std::io::Write;
        let gzip = |text: &[u8]| {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(text).unwrap();
            encoder.finish().unwrap()
        };
        let fits = gzip(br#"{"sqlText":"x"}   "#);
        assert_eq!(decoded_len(None, &fits), Some(18));
        assert_eq!(
            json_body_within::<Json>(None, &fits, 18),
            Some(json!({"sqlText": "x"}))
        );
        assert_eq!(
            json_body_within::<Json>(None, &gzip(br#"{"sqlText":"x"}    "#), 18),
            None
        );
        assert_eq!(
            json_body_within::<Json>(None, &gzip(br#"{"sqlText":"x"}{}"#), 18),
            None
        );
    }
}
