use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use serde::Deserialize;
pub use superheavy_frontdoor::config::{Mirror, Tls};

/// A Postgres listener's configuration, read from a TOML file.
///
/// ```toml
/// listen = "127.0.0.1:5433"
/// # Connections past this many are refused with SQLSTATE 53300.
/// max_connections = 100
/// # A connection that has not authenticated this long after it opened is closed.
/// authentication_timeout_seconds = 60
///
/// # The mirror the sync daemon keeps, as the front door reads it.
/// [mirror]
/// source = "MYORG-MYACCOUNT"
/// store = "mirror"
/// work_dir = "pgwire-worker"
/// tolerance_seconds = 300
///
/// # Required off loopback.
/// [tls]
/// certificate = "pgwire.pem"
/// private_key = "pgwire.key"
///
/// # Required off loopback. Every connection presents a signed token as its password and
/// # reads only the rows of the tenant the token names; a table without the tenant column is
/// # not read.
/// [tenancy]
/// claim = "tenant_id"
/// column = "TENANT_ID"
/// algorithm = "RS256"
/// # HS256: the shared secret. RS256 and ES256: a PEM public key or a JWKS.
/// key = "tenant-tokens.pem"
/// issuer = "https://auth.example.com/"
/// audience = "analytics"
/// # Connections past this many for one tenant are refused with SQLSTATE 53300, so one tenant
/// # cannot hold every connection; it must be below max_connections. Unset, a tenant may hold
/// # up to max_connections.
/// max_connections_per_tenant = 20
/// [tenancy.columns]
/// "SALES.PUBLIC.ACCOUNTS" = "ACCOUNT_ID"
/// ```
///
/// Relative paths are relative to the configuration file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    #[serde(default = "max_connections")]
    pub max_connections: usize,
    #[serde(default = "authentication_timeout_seconds")]
    pub authentication_timeout_seconds: u64,
    pub mirror: Mirror,
    pub tls: Option<Tls>,
    pub tenancy: Option<Tenancy>,
}

fn max_connections() -> usize {
    100
}

fn authentication_timeout_seconds() -> u64 {
    60
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tenancy {
    /// The token claim that names the tenant: a non-empty string or an integer.
    pub claim: String,
    /// The column every table's rows are scoped by.
    pub column: String,
    pub algorithm: Signing,
    pub key: PathBuf,
    pub issuer: Option<String>,
    pub audience: Option<String>,
    /// The most connections one tenant holds at once; unset, only `max_connections` applies.
    pub max_connections_per_tenant: Option<NonZeroUsize>,
    /// The tenant column of a table, by `DATABASE.SCHEMA.TABLE`, where it differs from
    /// [`Tenancy::column`].
    #[serde(default)]
    pub columns: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum Signing {
    HS256,
    RS256,
    ES256,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("reading {0}: {1}")]
    Read(PathBuf, std::io::Error),
    #[error("{0}: {1}")]
    Parse(PathBuf, toml::de::Error),
    #[error("{0}: {1}")]
    Invalid(PathBuf, String),
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, Error> {
        let text = std::fs::read_to_string(path).map_err(|e| Error::Read(path.to_owned(), e))?;
        let mut config: Self =
            toml::from_str(&text).map_err(|e| Error::Parse(path.to_owned(), e))?;
        if let Some(cap) = config
            .tenancy
            .as_ref()
            .and_then(|t| t.max_connections_per_tenant)
            && cap.get() >= config.max_connections
        {
            return Err(Error::Invalid(
                path.to_owned(),
                format!(
                    "max_connections_per_tenant ({cap}) must be below max_connections ({}), or one tenant can still hold every connection",
                    config.max_connections
                ),
            ));
        }
        let base = path.parent().unwrap_or(Path::new("."));
        let resolve = |p: &mut PathBuf| *p = base.join(&*p);
        resolve(&mut config.mirror.work_dir);
        if !config.mirror.store.starts_with("s3://") {
            config.mirror.store = base
                .join(&config.mirror.store)
                .to_string_lossy()
                .into_owned();
        }
        if let Some(tls) = &mut config.tls {
            resolve(&mut tls.certificate);
            resolve(&mut tls.private_key);
        }
        if let Some(tenancy) = &mut config.tenancy {
            resolve(&mut tenancy.key);
        }
        Ok(config)
    }
}
