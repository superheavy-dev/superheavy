//! The append-only audit log (DESIGN §6.7): one JSON line per login, refused request and
//! forwarded statement. Statements are logged by hash, never by text, because statement text
//! carries literals that may be sensitive.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Mutex;

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::session::{Session, SessionId};
use crate::statement::Kind;

pub struct AuditLog {
    instance: String,
    file: Mutex<File>,
}

/// One audit record. Every record also carries the time and the front door that wrote it.
#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event<'a> {
    /// A request from a client outside the allowlist, refused before it reached Snowflake.
    Refused { client_ip: IpAddr, path: &'a str },
    Login {
        client_ip: IpAddr,
        user: Option<&'a str>,
        session: Option<&'a SessionId>,
        success: bool,
        code: Option<&'a str>,
    },
    /// A statement about to be forwarded to Snowflake.
    Statement {
        client_ip: IpAddr,
        request_id: Option<&'a str>,
        session: &'a SessionId,
        user: Option<&'a str>,
        role: Option<&'a str>,
        secondary_roles: Option<&'a crate::statement::SecondaryRoles>,
        warehouse: Option<&'a str>,
        database: Option<&'a str>,
        schema: Option<&'a str>,
        statement_sha256: String,
        kind: &'a Kind,
        source: Source,
    },
    /// Snowflake's answer to a forwarded statement.
    Result {
        request_id: Option<&'a str>,
        session: &'a SessionId,
        query_id: Option<&'a str>,
        success: bool,
        code: Option<&'a str>,
    },
}

/// Where a statement was answered.
#[derive(Serialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Snowflake,
}

impl<'a> Event<'a> {
    pub fn statement(
        client_ip: IpAddr,
        request_id: Option<&'a str>,
        session: &'a Session,
        sql: &str,
        kind: &'a Kind,
    ) -> Self {
        Self::Statement {
            client_ip,
            request_id,
            session: &session.id,
            user: session.user.as_deref(),
            role: session.context.role.as_deref(),
            secondary_roles: session.secondary_roles.as_ref(),
            warehouse: session.context.warehouse.as_deref(),
            database: session.context.database.as_deref(),
            schema: session.context.schema.as_deref(),
            statement_sha256: Sha256::digest(sql.as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
            kind,
            source: Source::Snowflake,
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

    /// Appends one record. A request whose record cannot be written is not forwarded.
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
