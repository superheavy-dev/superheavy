//! The front door's configuration file.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use ipnet::IpNet;
use serde::Deserialize;

/// A front door's configuration, read from a TOML file.
///
/// `@toml
/// listen = "127.0.0.1:8085"
/// snowflake = "https://myorg-myaccount.snowflakecomputing.com"
/// audit_log = "audit.jsonl"
/// # Optional: a directory shared by every front door on this host that serves the same clients.
/// session_store = "sessions"
///
/// [clients]
/// allow = ["127.0.0.1/32", "::1/128"]
/// # Optional: load balancers whose X-Forwarded-For header names the client.
/// trusted_proxies = []
///
/// # Optional on a loopback address or behind a trusted proxy that terminates TLS.
/// [tls]
/// certificate = "front-door.pem"
/// private_key = "front-door.key"
/// `@
///
/// Relative paths are relative to the configuration file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    /// The Snowflake account URL every request is forwarded to.
    pub snowflake: url::Url,
    pub audit_log: PathBuf,
    pub session_store: Option<PathBuf>,
    pub clients: Clients,
    pub tls: Option<Tls>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Clients {
    /// Client networks allowed to reach Snowflake through this front door.
    pub allow: Vec<IpNet>,
    /// Load balancers whose X-Forwarded-For header names the client. A request from one of
    /// them must name a client outside this list in X-Forwarded-For, or it is refused; the
    /// Forwarded header is not read. On a plain-HTTP listener off loopback, only these peers
    /// may connect.
    #[serde(default)]
    pub trusted_proxies: Vec<IpNet>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    /// PEM certificate chain for the front door's host name, leaf first.
    pub certificate: PathBuf,
    /// PEM private key of the leaf certificate.
    pub private_key: PathBuf,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("reading {0}: {1}")]
    Read(PathBuf, std::io::Error),
    #[error("{0}: {1}")]
    Parse(PathBuf, toml::de::Error),
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, Error> {
        let text = std::fs::read_to_string(path).map_err(|e| Error::Read(path.to_owned(), e))?;
        let mut config: Self =
            toml::from_str(&text).map_err(|e| Error::Parse(path.to_owned(), e))?;
        let base = path.parent().unwrap_or(Path::new("."));
        let resolve = |p: &mut PathBuf| *p = base.join(&*p);
        resolve(&mut config.audit_log);
        config.session_store.as_mut().map(resolve);
        if let Some(tls) = &mut config.tls {
            resolve(&mut tls.certificate);
            resolve(&mut tls.private_key);
        }
        Ok(config)
    }
}
