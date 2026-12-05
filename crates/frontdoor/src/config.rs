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
/// # Optional: serve /metrics and /healthz over plain HTTP on this address.
/// metrics = "0.0.0.0:9090"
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
///
/// # Optional: answer eligible SELECTs from the mirror the sync daemon keeps.
/// [mirror]
/// source = "MYORG-MYACCOUNT"
/// # A directory, or s3://bucket/prefix.
/// store = "mirror"
/// # Local disk for cached data files and spill, NVMe where the machine has it.
/// work_dir = "worker"
/// # How far behind Snowflake an answer may be, in seconds: at least 60, 300 by default.
/// tolerance_seconds = 300
/// [mirror.tolerances]
/// "SALES.PUBLIC.ORDERS" = 120
///
/// # Optional: a read-only dashboard over plain HTTP, for loopback and [clients] allow.
/// [ui]
/// listen = "127.0.0.1:8086"
/// # Optional: the CSV `superheavy estimate` wrote, for its savings range.
/// estimate = "superheavy-estimate.csv"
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
    /// Where to serve Prometheus metrics at `/metrics` and a health check at `/healthz`, over
    /// plain HTTP to any peer. Neither answer carries names, SQL, data or credentials: only the
    /// counts in [crate::metrics::Metrics] and whether the bypass is on.
    pub metrics: Option<SocketAddr>,
    pub clients: Clients,
    pub tls: Option<Tls>,
    pub mirror: Option<Mirror>,
    pub ui: Option<Ui>,
}

/// The dashboard: a page and `/api/status`, which carry counts, reason keys from a fixed list,
/// whether the bypass is on, the mirrored tables' freshness and the estimate's savings range,
/// and never SQL, literals, credentials or client addresses.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ui {
    pub listen: SocketAddr,
    pub estimate: Option<PathBuf>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mirror {
    /// The source id the sync daemon stores the mirror's tables under.
    pub source: String,
    /// The mirror's object store: a directory, or `s3://bucket/prefix`.
    pub store: String,
    pub work_dir: PathBuf,
    pub tolerance_seconds: Option<u64>,
    /// Freshness tolerances in seconds by `DATABASE.SCHEMA.TABLE`.
    #[serde(default)]
    pub tolerances: std::collections::BTreeMap<String, u64>,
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

impl Mirror {
    /// While this file exists, the front door sends every query live to Snowflake and records
    /// `bypass` as the reason. It is read before each statement, so creating or removing it
    /// takes effect from the next statement, with no restart and no client change. A file whose
    /// presence cannot be checked counts as present. While it exists, a front door starts even
    /// when its first read of the mirror fails.
    pub fn bypass_file(&self) -> PathBuf {
        self.work_dir.join("bypass")
    }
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
        if let Some(ui) = &mut config.ui {
            ui.estimate.as_mut().map(resolve);
        }
        if let Some(tls) = &mut config.tls {
            resolve(&mut tls.certificate);
            resolve(&mut tls.private_key);
        }
        if let Some(mirror) = &mut config.mirror {
            resolve(&mut mirror.work_dir);
            if !mirror.store.starts_with("s3://") {
                mirror.store = base.join(&mirror.store).to_string_lossy().into_owned();
            }
        }
        Ok(config)
    }
}
