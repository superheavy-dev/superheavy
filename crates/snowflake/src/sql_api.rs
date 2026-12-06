use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use rsa::PrivateKey;
use rsa::pkcs8::{DecodePrivateKey, EncodePublicKey};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};

use crate::Statements;

const FIRST_POLL: Duration = Duration::from_millis(25);
const POLL_INTERVAL: Duration = Duration::from_millis(500);
const TOKEN_LIFETIME_SECS: u64 = 3_540;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("private key: {0}")]
    Key(String),
    #[error("account identifier {0:?} is not of the form <org>-<account>")]
    Account(String),
    #[error("host {0:?} is not a host name under snowflakecomputing.com")]
    Host(String),
    #[error("signing the login token: {0}")]
    Token(#[from] jsonwebtoken::errors::Error),
    #[error("HTTP: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Snowflake error {code} (SQLSTATE {sql_state}): {message}")]
    Statement {
        code: String,
        sql_state: String,
        message: String,
    },
    #[error("unexpected response (HTTP {status}): {body}")]
    Response { status: u16, body: String },
    /// The client's statements were stopped, so it sends no new ones.
    #[error("the client is stopping and sends no new statements")]
    Stopping,
}

#[derive(Clone)]
pub struct KeyPair {
    encoding_key: EncodingKey,
    public_key_fingerprint: String,
}

impl KeyPair {
    /// Reads an unencrypted PKCS#8 PEM private key from a file that only its owner can read.
    pub fn from_pkcs8_pem_file(path: &std::path::Path) -> Result<Self, Error> {
        use std::io::Read;
        let io = |e: std::io::Error| Error::Key(format!("{}: {e}", path.display()));
        let mut file = std::fs::File::open(path).map_err(io)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = file.metadata().map_err(io)?.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(Error::Key(format!(
                    "{} is readable by other users (mode {:o}); run chmod 600 on it",
                    path.display(),
                    mode & 0o777
                )));
            }
        }
        let mut pem = String::new();
        file.read_to_string(&mut pem).map_err(io)?;
        Self::from_pkcs8_pem(&pem)
    }

    /// Reads an unencrypted PKCS#8 PEM private key.
    pub fn from_pkcs8_pem(pem: &str) -> Result<Self, Error> {
        let private = PrivateKey::from_pkcs8_pem(pem).map_err(|e| Error::Key(e.to_string()))?;
        let public_der = private
            .to_public_key()
            .to_public_key_der()
            .map_err(|e| Error::Key(e.to_string()))?;
        let fingerprint =
            base64::engine::general_purpose::STANDARD.encode(Sha256::digest(public_der.as_bytes()));
        Ok(Self {
            encoding_key: EncodingKey::from_rsa_pem(pem.as_bytes())?,
            public_key_fingerprint: format!("SHA256:{fingerprint}"),
        })
    }

    /// The fingerprint Snowflake shows as RSA_PUBLIC_KEY_FP for the user.
    pub fn fingerprint(&self) -> &str {
        &self.public_key_fingerprint
    }
}

/// How the client proves who it is to the SQL API.
#[derive(Clone)]
pub enum Credential {
    /// Signs a short-lived JWT with the user's registered key.
    KeyPair(KeyPair),
    /// An OAuth access token, such as one from a browser sign-in.
    OAuth(String),
    /// A programmatic access token the user created.
    ProgrammaticAccessToken(String),
}

#[derive(Clone)]
pub struct Connection {
    /// The account identifier in organization-account form, such as `myorg-myaccount`.
    pub account: String,
    pub user: String,
    pub role: String,
    pub warehouse: String,
    pub database: String,
    pub schema: Option<String>,
}

/// A statement's result: the column names as Snowflake reports them, and every row as text
/// (`None` for SQL NULL).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    base_url: String,
    connection: Connection,
    credential: Credential,
    query_tag: String,
    statement_timeout: u64,
    statements: Option<Statements>,
}

#[derive(Serialize)]
struct StatementRequest<'a> {
    statement: &'a str,
    timeout: u64,
    database: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<&'a str>,
    warehouse: &'a str,
    role: &'a str,
    bindings: serde_json::Map<String, Json>,
    parameters: Json,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatementResponse {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    sql_state: Option<String>,
    #[serde(default)]
    statement_handle: Option<String>,
    #[serde(default)]
    statement_handles: Option<Vec<String>>,
    #[serde(default)]
    result_set_meta_data: Option<ResultSetMetaData>,
    #[serde(default)]
    data: Vec<Vec<Option<String>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResultSetMetaData {
    #[serde(default)]
    partition_info: Vec<Json>,
    #[serde(default)]
    row_type: Vec<RowType>,
}

#[derive(Deserialize)]
struct RowType {
    name: String,
}

impl Client {
    pub fn new(connection: Connection, key: KeyPair) -> Result<Self, Error> {
        Self::with_credential(connection, Credential::KeyPair(key))
    }

    pub fn with_credential(connection: Connection, credential: Credential) -> Result<Self, Error> {
        Ok(Self {
            http: reqwest::Client::builder()
                .user_agent(concat!("superheavy/", env!("CARGO_PKG_VERSION")))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            base_url: account_url(&connection.account)?,
            connection,
            credential,
            query_tag: "superheavy".to_string(),
            statement_timeout: 600,
            statements: None,
        })
    }

    /// Sets the QUERY_TAG of every statement this client runs, so the source's query history
    /// can attribute them.
    pub fn with_query_tag(mut self, tag: impl Into<String>) -> Self {
        self.query_tag = tag.into();
        self
    }

    /// Has Snowflake cancel each statement this client sends once it has taken `limit`, rounded
    /// up to whole seconds, 600 s unless set. Snowflake counts all the time the statement takes,
    /// queueing and compilation included.
    pub fn with_statement_timeout(mut self, limit: std::time::Duration) -> Self {
        self.statement_timeout = (limit.as_secs() + u64::from(limit.subsec_nanos() > 0)).max(1);
        self
    }

    /// Sends every request to HOST instead of the account's public host, for accounts reached
    /// through a private endpoint such as `myorg-myaccount.privatelink.snowflakecomputing.com`.
    pub fn with_host(mut self, host: &str) -> Result<Self, Error> {
        self.base_url = account_host_url(&self.connection.account, Some(host))?;
        Ok(self)
    }

    #[cfg(any(test, feature = "fake"))]
    pub(crate) fn with_base_url(mut self, base_url: String) -> Self {
        self.base_url = base_url;
        self
    }

    /// Has `statements` track every statement this client and its clones send from now on, so
    /// that once they stop, the client refuses new statements and the ones in flight can be
    /// cancelled. A tracked client submits each statement asynchronously, so Snowflake returns
    /// its handle at once rather than after up to 45 s.
    pub fn tracked_by(mut self, statements: &Statements) -> Self {
        self.statements = Some(statements.clone());
        self
    }

    pub fn user(&self) -> &str {
        &self.connection.user
    }

    /// Runs one statement with `?` placeholders bound to `bindings` as text, in a session with
    /// the UTC time zone, and returns every row of the result as text (`None` for SQL NULL).
    pub async fn query(
        &self,
        sql: &str,
        bindings: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, Error> {
        Ok(self.query_rows(sql, bindings).await?.rows)
    }

    /// Like [`Client::query`], and also returns the result's column names.
    pub async fn query_rows(&self, sql: &str, bindings: &[&str]) -> Result<Rows, Error> {
        let mut results = self.run(sql, bindings, None).await?;
        Ok(results.pop().unwrap_or_default())
    }

    /// Runs `statements` in order as one request, so they share one session, and returns each
    /// statement's result.
    pub async fn query_session(&self, statements: &[&str]) -> Result<Vec<Rows>, Error> {
        let results = self
            .run(&statements.join(";\n"), &[], Some(statements.len()))
            .await?;
        if results.len() != statements.len() {
            return Err(Error::Response {
                status: 200,
                body: format!(
                    "{} results for {} statements",
                    results.len(),
                    statements.len()
                ),
            });
        }
        Ok(results)
    }

    /// Like [`Client::query`], and also returns the statement's handle: its query ID, which
    /// Snowflake's `AT(STATEMENT => ...)` and `END(STATEMENT => ...)` clauses accept to read
    /// tables as this statement read them.
    pub async fn query_handle(
        &self,
        sql: &str,
        bindings: &[&str],
    ) -> Result<(Vec<Vec<Option<String>>>, String), Error> {
        let response = self.submit(sql, bindings, None).await?;
        let handle = statement_handle(&response)?;
        Ok((self.collect(response).await?.rows, handle))
    }

    async fn run(
        &self,
        sql: &str,
        bindings: &[&str],
        statement_count: Option<usize>,
    ) -> Result<Vec<Rows>, Error> {
        let response = self.submit(sql, bindings, statement_count).await?;
        let Some(handles) = statement_count.and(response.statement_handles.clone()) else {
            return Ok(vec![self.collect(response).await?]);
        };
        let mut results = Vec::with_capacity(handles.len());
        for handle in handles {
            let handle = statement_handle(&StatementResponse {
                statement_handle: Some(handle),
                ..StatementResponse::default()
            })?;
            let response = self
                .send(
                    self.http
                        .get(format!("{}/api/v2/statements/{handle}", self.base_url)),
                )
                .await?;
            let response = self.finish(response).await?;
            results.push(self.collect(response).await?);
        }
        Ok(results)
    }

    async fn submit(
        &self,
        sql: &str,
        bindings: &[&str],
        statement_count: Option<usize>,
    ) -> Result<StatementResponse, Error> {
        let mut parameters = json!({ "timezone": "UTC", "query_tag": self.query_tag });
        if let Some(count) = statement_count {
            parameters["MULTI_STATEMENT_COUNT"] = json!(count.to_string());
        }
        let request = StatementRequest {
            statement: sql,
            timeout: self.statement_timeout,
            database: &self.connection.database,
            schema: self.connection.schema.as_deref(),
            warehouse: &self.connection.warehouse,
            role: &self.connection.role,
            bindings: bindings
                .iter()
                .enumerate()
                .map(|(i, value)| {
                    (
                        (i + 1).to_string(),
                        json!({ "type": "TEXT", "value": value }),
                    )
                })
                .collect(),
            parameters,
        };
        let url = format!(
            "{}/api/v2/statements?requestId={}",
            self.base_url,
            uuid::Uuid::new_v4()
        );
        let Some(statements) = &self.statements else {
            let response = self.send(self.http.post(url).json(&request)).await?;
            return self.finish(response).await;
        };
        let ticket = statements.begin(self.untracked(), sql)?;
        let post = self.http.post(format!("{url}&async=true")).json(&request);
        let (client, tracker, id) = (self.untracked(), statements.clone(), ticket.id);
        let sent = tokio::spawn(async move {
            if tracker.is_stopped() {
                tracker.submitted(id, None);
                return Err(Error::Stopping);
            }
            let sent = client.send(post).await;
            let handle = sent.as_ref().ok().and_then(|r| r.statement_handle.clone());
            tracker.submitted(id, handle);
            sent
        })
        .await
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))?;
        let finished = self.finish(sent).await;
        ticket.end();
        finished
    }

    fn untracked(&self) -> Self {
        Self {
            statements: None,
            ..self.clone()
        }
    }

    pub(crate) async fn cancel(&self, handle: &str) -> Result<(), Error> {
        self.send(self.http.post(format!(
            "{}/api/v2/statements/{handle}/cancel",
            self.base_url
        )))
        .await
        .map(drop)
    }

    async fn finish(&self, mut response: StatementResponse) -> Result<StatementResponse, Error> {
        let mut wait = FIRST_POLL;
        while response.result_set_meta_data.is_none() {
            let handle = statement_handle(&response)?;
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(POLL_INTERVAL);
            response = self
                .send(
                    self.http
                        .get(format!("{}/api/v2/statements/{handle}", self.base_url)),
                )
                .await?;
        }
        Ok(response)
    }

    async fn collect(&self, mut response: StatementResponse) -> Result<Rows, Error> {
        let partitions = response
            .result_set_meta_data
            .as_ref()
            .map_or(1, |m| m.partition_info.len().max(1));
        let handle = if partitions > 1 {
            statement_handle(&response)?
        } else {
            String::new()
        };
        let mut rows = std::mem::take(&mut response.data);
        for partition in 1..partitions {
            let page = self
                .send(self.http.get(format!(
                    "{}/api/v2/statements/{handle}?partition={partition}",
                    self.base_url
                )))
                .await?;
            rows.extend(page.data);
        }
        let columns = response
            .result_set_meta_data
            .map(|m| m.row_type.into_iter().map(|c| c.name).collect())
            .unwrap_or_default();
        Ok(Rows { columns, rows })
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<StatementResponse, Error> {
        let (token, kind) = self.token()?;
        let response = request
            .bearer_auth(token)
            .header("X-Snowflake-Authorization-Token-Type", kind)
            .header("Accept", "application/json")
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        let parsed: Option<StatementResponse> = serde_json::from_str(&body).ok();
        match (status.as_u16(), parsed) {
            (200 | 202, Some(parsed)) => Ok(parsed),
            (
                _,
                Some(StatementResponse {
                    code: Some(code),
                    message: Some(message),
                    sql_state,
                    ..
                }),
            ) => Err(Error::Statement {
                code,
                sql_state: sql_state.unwrap_or_default(),
                message,
            }),
            (status, _) => Err(Error::Response { status, body }),
        }
    }

    fn token(&self) -> Result<(String, &'static str), Error> {
        let key = match &self.credential {
            Credential::KeyPair(key) => key,
            Credential::OAuth(token) => return Ok((token.clone(), "OAUTH")),
            Credential::ProgrammaticAccessToken(token) => {
                return Ok((token.clone(), "PROGRAMMATIC_ACCESS_TOKEN"));
            }
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let account = self.connection.account.to_ascii_uppercase();
        let user = self.connection.user.to_ascii_uppercase();
        let claims = json!({
            "iss": format!("{account}.{user}.{}", key.public_key_fingerprint),
            "sub": format!("{account}.{user}"),
            "iat": now,
            "exp": now + TOKEN_LIFETIME_SECS,
        });
        Ok((
            jsonwebtoken::encode(&Header::new(Algorithm::RS256), &claims, &key.encoding_key)?,
            "KEYPAIR_JWT",
        ))
    }
}

pub(crate) fn account_host_url(account: &str, host: Option<&str>) -> Result<String, Error> {
    let Some(host) = host else {
        return account_url(account);
    };
    let host = host.to_ascii_lowercase();
    let valid = host
        .strip_suffix(".snowflakecomputing.com")
        .is_some_and(|name| {
            !name.is_empty()
                && !name.starts_with('.')
                && !name.ends_with('.')
                && !name.contains("..")
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
        });
    if !valid {
        return Err(Error::Host(host));
    }
    Ok(format!("https://{host}"))
}

pub(crate) fn account_url(account: &str) -> Result<String, Error> {
    let valid = !account.is_empty()
        && account
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !valid {
        return Err(Error::Account(account.to_string()));
    }
    Ok(format!(
        "https://{}.snowflakecomputing.com",
        account.to_ascii_lowercase()
    ))
}

fn statement_handle(response: &StatementResponse) -> Result<String, Error> {
    match &response.statement_handle {
        Some(handle)
            if !handle.is_empty() && handle.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') =>
        {
            Ok(handle.clone())
        }
        other => Err(Error::Response {
            status: 202,
            body: format!("missing or malformed statement handle: {other:?}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_account_identifiers_that_stay_on_snowflakecomputing_com() {
        assert_eq!(
            account_url("MyOrg-MyAccount").unwrap(),
            "https://myorg-myaccount.snowflakecomputing.com"
        );
        for bad in [
            "xy12345.ap-northeast-2.aws",
            "",
            ".",
            "a..b",
            "evil.com/x",
            "a@b",
            "a:443",
            "a b",
            "a#",
            "org-acct.",
        ] {
            assert!(
                matches!(account_url(bad), Err(Error::Account(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn a_host_must_stay_under_snowflakecomputing_com() {
        assert_eq!(
            account_host_url("a-b", Some("A-B.privatelink.snowflakecomputing.com")).unwrap(),
            "https://a-b.privatelink.snowflakecomputing.com"
        );
        for host in [
            "evil.com",
            "a.snowflakecomputing.com.evil.com",
            ".snowflakecomputing.com",
            "a..snowflakecomputing.com",
            "a/b.snowflakecomputing.com",
            "a@b.snowflakecomputing.com",
            "a:1.snowflakecomputing.com",
        ] {
            assert!(
                matches!(account_host_url("a-b", Some(host)), Err(Error::Host(_))),
                "{host}"
            );
        }
    }

    #[test]
    fn rejects_statement_handles_that_are_not_uuids() {
        let response = |handle: Option<&str>| StatementResponse {
            code: None,
            message: None,
            sql_state: None,
            statement_handle: handle.map(str::to_string),
            ..StatementResponse::default()
        };
        assert!(statement_handle(&response(Some("01b2c3d4-0000-1111-0000-abcdefabcdef"))).is_ok());
        for bad in [None, Some(""), Some("../x"), Some("a?partition=1")] {
            assert!(statement_handle(&response(bad)).is_err(), "{bad:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn refuses_a_key_file_other_users_can_read() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("superheavy-key-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("key.p8");
        std::fs::write(&path, "not a key").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let open = KeyPair::from_pkcs8_pem_file(&path);
        assert!(
            matches!(&open, Err(Error::Key(m)) if m.contains("readable by other users")),
            "{:?}",
            open.err()
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let parse = KeyPair::from_pkcs8_pem_file(&path);
        assert!(
            matches!(&parse, Err(Error::Key(m)) if !m.contains("readable by other users")),
            "{:?}",
            parse.err()
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
