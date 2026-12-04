//! The append-only audit log: one JSON line per login, refused request and forwarded statement.
//! Statements are logged by hash, never by text.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Mutex;

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::session::{Session, SessionId};
use crate::statement::{Kind, SecondaryRoles};

pub struct AuditLog {
    instance: String,
    file: Mutex<File>,
}

/// Every record also carries the time and the front door that wrote it.
#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event<'a> {
    /// A request refused before it reached Snowflake, because its client is not allowed or
    /// cannot be identified, or because it names a session without a token Snowflake would
    /// read. `client_ip` is the peer when the client is unknown.
    Refused {
        client_ip: IpAddr,
        path: &'a str,
        reason: &'a str,
    },
    /// A login about to be forwarded.
    LoginRequest {
        client_ip: IpAddr,
        user: Option<&'a str>,
    },
    /// Snowflake's answer to a login.
    Login {
        client_ip: IpAddr,
        user: Option<&'a str>,
        session: Option<&'a SessionId>,
        outcome: Outcome,
        code: Option<&'a str>,
    },
    /// A statement about to be forwarded.
    Statement {
        interface: Interface,
        client_ip: IpAddr,
        request_id: Option<&'a str>,
        session: Option<&'a SessionId>,
        user: Option<&'a str>,
        /// True when the session's role is not known; it is then written as null.
        role_unknown: bool,
        role: Option<&'a str>,
        /// True when the session's secondary roles are not known; they are then written as null.
        secondary_roles_unknown: bool,
        secondary_roles: Option<&'a SecondaryRoles>,
        /// True when the session's warehouse, database and schema are not known, as right
        /// after USE ROLE; they are then written as null.
        names_unknown: bool,
        warehouse: Option<&'a str>,
        database: Option<&'a str>,
        schema: Option<&'a str>,
        statement_sha256: String,
        kind: &'a Kind,
        source: Source,
        /// Why a statement the mirror might have answered went to Snowflake.
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<&'a str>,
    },
    /// A statement answered from the mirror, with every copy it read.
    Served {
        request_id: Option<&'a str>,
        session: &'a SessionId,
        query_id: &'a str,
        cached: bool,
        staleness_ms: Option<u128>,
        snapshots: Vec<(String, i64)>,
        class_keys: &'a [String],
    },
    /// A statement the front door answered itself, or a statement of its own it ran in a
    /// client's session.
    Local {
        request_id: Option<&'a str>,
        session: &'a SessionId,
        what: &'a str,
    },
    RestApi {
        client_ip: IpAddr,
        request_id: Option<&'a str>,
        session: Option<&'a SessionId>,
        method: &'a str,
        path: &'a str,
        body_sha256: String,
    },
    /// A request with a body sent to an endpoint the front door does not read.
    Forwarded {
        client_ip: IpAddr,
        method: &'a str,
        path: &'a str,
        body_sha256: String,
    },
    /// Snowflake's answer to a forwarded statement, or to a poll that finished one.
    Result {
        request_id: Option<&'a str>,
        session: Option<&'a SessionId>,
        query_id: Option<&'a str>,
        outcome: Outcome,
        code: Option<&'a str>,
    },
}

#[derive(Serialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Interface {
    /// The query-request endpoint the drivers use.
    Driver,
    /// Snowflake's SQL API, /api/v2/statements.
    SqlApi,
}

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Succeeded,
    Failed,
    /// Snowflake accepted the statement and the client polls for its result.
    Running,
    /// Snowflake refused the request before the statement ran, for example for an expired
    /// token or too many requests.
    Rejected,
    /// The answer never arrived or could not be read, so the statement may or may not have run.
    Unknown,
}

#[derive(Serialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Snowflake,
    Mirror,
}

pub fn sha256(bytes: impl AsRef<[u8]>) -> String {
    Sha256::digest(bytes.as_ref())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl<'a> Event<'a> {
    /// A driver statement, with the session as the map knew it when the statement was sent.
    pub fn statement(
        client_ip: IpAddr,
        request_id: Option<&'a str>,
        session: &'a Session,
        sql: &str,
        kind: &'a Kind,
    ) -> Self {
        let names = (!session.names_unknown).then_some(&session.context);
        Self::Statement {
            interface: Interface::Driver,
            client_ip,
            request_id,
            session: Some(&session.id),
            user: session.user.as_deref(),
            role_unknown: session.role_unknown,
            role: (!session.role_unknown)
                .then_some(session.context.role.as_deref())
                .flatten(),
            secondary_roles_unknown: session.secondary_roles_unknown,
            secondary_roles: (!session.secondary_roles_unknown)
                .then_some(session.secondary_roles.as_ref())
                .flatten(),
            names_unknown: session.names_unknown,
            warehouse: names.and_then(|c| c.warehouse.as_deref()),
            database: names.and_then(|c| c.database.as_deref()),
            schema: names.and_then(|c| c.schema.as_deref()),
            statement_sha256: sha256(sql),
            kind,
            source: Source::Snowflake,
            reason: None,
        }
    }

    pub fn sql_api_statement(
        client_ip: IpAddr,
        request_id: Option<&'a str>,
        sql: &str,
        kind: &'a Kind,
    ) -> Self {
        Self::Statement {
            interface: Interface::SqlApi,
            client_ip,
            request_id,
            session: None,
            user: None,
            role_unknown: true,
            role: None,
            secondary_roles_unknown: true,
            secondary_roles: None,
            names_unknown: true,
            warehouse: None,
            database: None,
            schema: None,
            statement_sha256: sha256(sql),
            kind,
            source: Source::Snowflake,
            reason: None,
        }
    }
}

#[derive(Serialize)]
struct Record<'a> {
    time: String,
    front_door: &'a str,
    #[serde(flatten)]
    event: &'a Event<'a>,
}

impl AuditLog {
    /// Opens `path` for appending; existing records are never rewritten.
    pub fn open(path: &Path, instance: String) -> std::io::Result<Self> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            instance,
            file: Mutex::new(file),
        })
    }

    pub fn write(&self, event: &Event<'_>) -> std::io::Result<()> {
        let mut line = serde_json::to_vec(&Record {
            time: jiff::Timestamp::now().to_string(),
            front_door: &self.instance,
            event,
        })
        .expect("audit records always serialize");
        line.push(b'\n');
        let mut file = self.file.lock().expect("lock poisoned");
        file.write_all(&line)?;
        file.flush()
    }
}
