use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use rsa::PrivateKey;
use rsa::pkcs8::{DecodePrivateKey, EncodePublicKey};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};

const POLL_INTERVAL: Duration = Duration::from_millis(500);
const TOKEN_LIFETIME_SECS: u64 = 3_540;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("private key: {0}")]
    Key(String),
    #[error(
        "account identifier {0:?} is not of the form <org>-<account> or <locator>[.<region>[.<cloud>]]"
    )]
    Account(String),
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
}

/// An RSA key pair registered on a Snowflake user, used for key-pair authentication.
pub struct KeyPair {
    encoding_key: EncodingKey,
    public_key_fingerprint: String,
}

impl KeyPair {
    /// Reads an unencrypted PKCS#8 PEM private key from a file that only its owner can read.
    pub fn from_pkcs8_pem_file(path: &std::path::Path) -> Result<Self, Error> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path)
                .map_err(|e| Error::Key(format!("{}: {e}", path.display())))?
                .permissions()
                .mode();
            if mode & 0o077 != 0 {
                return Err(Error::Key(format!(
                    "{} is readable by other users (mode {:o}); run chmod 600 on it",
                    path.display(),
                    mode & 0o777
                )));
            }
        }
        let pem = std::fs::read_to_string(path)
            .map_err(|e| Error::Key(format!("{}: {e}", path.display())))?;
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

/// Where and as whom statements run.
pub struct Connection {
    /// The account identifier in organization-account form, such as `myorg-myaccount`.
    pub account: String,
    pub user: String,
    pub role: String,
    pub warehouse: String,
    pub database: String,
    /// The schema unqualified names resolve in, if any.
    pub schema: Option<String>,
}

/// A client for Snowflake's SQL API (`/api/v2/statements`).
pub struct Client {
    http: reqwest::Client,
    base_url: String,
    connection: Connection,
    key: KeyPair,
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

#[derive(Deserialize)]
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
    result_set_meta_data: Option<ResultSetMetaData>,
    #[serde(default)]
    data: Vec<Vec<Option<String>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResultSetMetaData {
    #[serde(default)]
    partition_info: Vec<Json>,
}

impl Client {
    pub fn new(connection: Connection, key: KeyPair) -> Result<Self, Error> {
        Ok(Self {
            http: reqwest::Client::builder()
                .user_agent(concat!("superheavy/", env!("CARGO_PKG_VERSION")))
                .build()?,
            base_url: account_url(&connection.account)?,
            connection,
            key,
        })
    }

    /// Runs one statement with `?` placeholders bound to `bindings` as text, in a session with
    /// the UTC time zone, and returns every row of the result as text (`None` for SQL NULL).
    pub async fn query(
        &self,
        sql: &str,
        bindings: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, Error> {
        let request = StatementRequest {
            statement: sql,
            timeout: 600,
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
            parameters: json!({ "timezone": "UTC", "query_tag": "superheavy" }),
        };
        let url = format!(
            "{}/api/v2/statements?requestId={}",
            self.base_url,
            uuid::Uuid::new_v4()
        );
        let mut response = self.send(self.http.post(url).json(&request)).await?;
        while response.result_set_meta_data.is_none() {
            let handle = response
                .statement_handle
                .clone()
                .ok_or_else(|| Error::Response {
                    status: 202,
                    body: "no statement handle while the statement is running".into(),
                })?;
            tokio::time::sleep(POLL_INTERVAL).await;
            response = self
                .send(
                    self.http
                        .get(format!("{}/api/v2/statements/{handle}", self.base_url)),
                )
                .await?;
        }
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
        Ok(rows)
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<StatementResponse, Error> {
        let response = request
            .bearer_auth(self.token()?)
            .header("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT")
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

    fn token(&self) -> Result<String, Error> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let account = self.connection.account.to_ascii_uppercase();
        let user = self.connection.user.to_ascii_uppercase();
        let claims = json!({
            "iss": format!("{account}.{user}.{}", self.key.public_key_fingerprint),
            "sub": format!("{account}.{user}"),
            "iat": now,
            "exp": now + TOKEN_LIFETIME_SECS,
        });
        Ok(jsonwebtoken::encode(
            &Header::new(Algorithm::RS256),
            &claims,
            &self.key.encoding_key,
        )?)
    }
}

fn account_url(account: &str) -> Result<String, Error> {
    let valid = !account.is_empty()
        && account.split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        });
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
        assert_eq!(
            account_url("xy12345.ap-northeast-2.aws").unwrap(),
            "https://xy12345.ap-northeast-2.aws.snowflakecomputing.com"
        );
        for bad in [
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
    fn rejects_statement_handles_that_are_not_uuids() {
        let response = |handle: Option<&str>| StatementResponse {
            code: None,
            message: None,
            sql_state: None,
            statement_handle: handle.map(str::to_string),
            result_set_meta_data: None,
            data: Vec::new(),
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
