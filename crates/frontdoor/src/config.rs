use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use ipnet::IpNet;
use serde::Deserialize;

/// `superheavy.toml`: the configuration `superheavy serve` reads.
///
/// ```toml
/// # The Snowflake server. Optional when [pgwire] is set.
/// listen = "127.0.0.1:8085"
/// snowflake = "https://myorg-myaccount.snowflakecomputing.com"
/// audit_log = "audit.jsonl"
/// # Optional: a directory shared by every server on this host that serves the same clients.
/// session_store = "sessions"
/// # Optional: serve /metrics and /healthz over plain HTTP on this address.
/// metrics = "0.0.0.0:9090"
/// # Send every Snowflake query live to Snowflake. Reread while the server runs.
/// bypass = false
/// # Send anonymous usage telemetry. SUPERHEAVY_TELEMETRY=off and DO_NOT_TRACK=1 turn it off.
/// telemetry = true
///
/// [clients]
/// allow = ["127.0.0.1/32", "::1/128"]
/// # Optional: load balancers whose X-Forwarded-For header names the client.
/// trusted_proxies = []
///
/// # Optional on a loopback address or behind a trusted proxy that terminates TLS. Either a
/// # certificate Superheavy obtains and renews from Let's Encrypt for the names clients use,
/// # which needs the listener on port 443 reachable from the internet:
/// [tls]
/// acme = ["myorg-myaccount.snowflake.example.com"]
/// # or certificate files, re-read when they change:
/// # certificate = "superheavy.pem"
/// # private_key = "superheavy.key"
///
/// # Optional for the Snowflake server, required for [pgwire]: the copy the sync daemon keeps.
/// [copy]
/// source = "MYORG-MYACCOUNT"
/// # A directory, or s3://bucket/prefix.
/// store = "copy"
/// # Local disk for cached data files and spill, NVMe where the machine has it.
/// work_dir = "worker"
/// # How far behind Snowflake an answer may be, in seconds: at least 60, 300 by default.
/// tolerance_seconds = 300
/// [copy.tolerances]
/// "SALES.PUBLIC.ORDERS" = 120
///
/// # Optional: a Postgres listener that answers from the same copy.
/// [pgwire]
/// listen = "127.0.0.1:5433"
/// # Connections past this many are refused with SQLSTATE 53300.
/// max_connections = 100
/// # A connection that has not authenticated this long after it opened is closed.
/// authentication_timeout_seconds = 60
/// # Optional: [pgwire.tls] with certificate and private_key; otherwise the certificate files
/// # of the top-level [tls]. An acme certificate serves only Snowflake drivers.
/// # Required off loopback. Every connection presents a signed token as its password and
/// # reads only the rows of the tenant the token names; a table without the tenant column is
/// # not read.
/// [pgwire.tenancy]
/// claim = "tenant_id"
/// column = "TENANT_ID"
/// algorithm = "RS256"
/// # HS256: the shared secret. RS256 and ES256: a PEM public key or a JWKS.
/// key = "tenant-tokens.pem"
/// issuer = "https://auth.example.com/"
/// audience = "analytics"
/// # Below max_connections; unset, a tenant may hold up to max_connections.
/// max_connections_per_tenant = 20
/// [pgwire.tenancy.columns]
/// "SALES.PUBLIC.ACCOUNTS" = "ACCOUNT_ID"
///
/// # Optional: the sync daemon that keeps the copy. It picks the tables in these databases
/// # and schemas whose reads save more than their copies cost, within the daily cap.
/// [sync]
/// databases = ["SALES"]
/// schemas = ["ANALYTICS.PUBLIC"]
/// # Tables always copied, and tables, schemas or databases never copied.
/// include = ["SALES.PUBLIC.REGIONS"]
/// exclude = ["SALES.PII"]
/// # Copy tables under masking or row access policies when the copy can keep the policies.
/// protected = false
/// max_usd_per_day = 5.0
/// # Your price per Snowflake credit in US dollars.
/// credit_price = 3.0
/// account = "myorg-myaccount"
/// user = "SUPERHEAVY_SYNC"
/// role = "SUPERHEAVY_SYNC"
/// warehouse = "SUPERHEAVY_WH"
/// # The database and schema of the stage copies unload to.
/// database = "SUPERHEAVY"
/// schema = "SYNC"
/// # SNOWFLAKE_PRIVATE_KEY_PATH when unset.
/// private_key_path = "rsa_key.p8"
/// # Optional: unload straight to the s3:// store instead of through an internal stage.
/// storage_integration = "SUPERHEAVY_S3"
/// # Optional: a role that reads policies and the tables sharing a creation time.
/// policy_role = "SUPERHEAVY_POLICY"
/// # Optional: roles whose sessions may read tables under role-only row access policies.
/// serve_as_roles = ["BI_READER"]
///
/// # Optional: a read-only dashboard over plain HTTP, for loopback and [clients] allow.
/// [ui]
/// listen = "127.0.0.1:8086"
/// # Optional: the CSV `superheavy estimate` wrote, for its savings range.
/// estimate = "superheavy-estimate.csv"
/// # Optional: a DNS name and port that resolve to every server's dashboard, such as a
/// # Kubernetes headless Service's, to show the counts of all of them.
/// peers_dns = "superheavy-peers.default.svc:8086"
/// ```
///
/// Relative paths are relative to the configuration file.
#[derive(Debug)]
pub struct Config {
    /// The Snowflake server, set by a top-level `listen`.
    pub serve: Option<Serve>,
    pub pgwire: Option<Pgwire>,
    pub tls: Option<Tls>,
    pub copy: Option<Mirror>,
    pub sync: Option<Sync>,
    pub ui: Option<Ui>,
    /// While on, the Snowflake server sends every query live to Snowflake and records `bypass`
    /// as the reason. While on at startup, the server starts even when its first read of the
    /// copy fails.
    pub bypass: bool,
    pub telemetry: bool,
}

/// The Snowflake server: what Snowflake drivers connect to.
#[derive(Debug)]
pub struct Serve {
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
}

/// The Postgres listener. Its `tls` is `[pgwire.tls]`, or the certificate files of the
/// top-level `[tls]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pgwire {
    pub listen: SocketAddr,
    #[serde(default = "max_connections")]
    pub max_connections: usize,
    #[serde(default = "authentication_timeout_seconds")]
    pub authentication_timeout_seconds: u64,
    pub tls: Option<CertificateFiles>,
    pub tenancy: Option<Tenancy>,
}

fn max_connections() -> usize {
    100
}

fn authentication_timeout_seconds() -> u64 {
    60
}

#[derive(Debug, Clone, Deserialize)]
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

/// The dashboard: a page and `/api/status`, which carry counts, reason keys from a fixed list,
/// whether the bypass is on, the copied tables' freshness and the estimate's savings range,
/// and never SQL, literals, credentials or client addresses.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ui {
    pub listen: SocketAddr,
    pub estimate: Option<PathBuf>,
    /// `HOST:PORT`, a DNS name that resolves to every server's dashboard address, such as a
    /// Kubernetes headless Service's, and their dashboard port. `/api/status` then adds up the
    /// counts of every server that answers. Each server must admit the others under [clients]
    /// allow. Empty or absent: this server's counts only.
    pub peers_dns: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mirror {
    /// The source id the sync daemon stores the copy's tables under.
    pub source: String,
    /// The copy's object store: a directory, or `s3://bucket/prefix`.
    pub store: String,
    pub work_dir: PathBuf,
    pub tolerance_seconds: Option<u64>,
    /// Freshness tolerances in seconds by `DATABASE.SCHEMA.TABLE`.
    #[serde(default)]
    pub tolerances: BTreeMap<String, u64>,
}

/// `[sync]`: what the sync daemon copies and how it reaches Snowflake. Names are checked
/// against Snowflake's rules when the daemon starts.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sync {
    /// Databases whose tables may be copied.
    #[serde(default)]
    pub databases: Vec<String>,
    /// Schemas, as `DATABASE.SCHEMA`, whose tables may be copied.
    #[serde(default)]
    pub schemas: Vec<String>,
    /// Tables copied whenever they are eligible, even past the daily cap.
    #[serde(default)]
    pub include: Vec<String>,
    /// Tables, schemas and databases never copied.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Whether tables under masking, projection or row access policies may be copied when the
    /// copy can keep their policies.
    #[serde(default)]
    pub protected: bool,
    /// The most sync may spend on copies per day, in US dollars.
    pub max_usd_per_day: f64,
    /// The price of one Snowflake credit, in US dollars.
    pub credit_price: f64,
    pub account: String,
    pub user: String,
    pub role: String,
    pub warehouse: String,
    /// The database of the stage copies unload to.
    pub database: String,
    /// The schema of the stage copies unload to.
    pub schema: String,
    /// The sync user's PKCS #8 private key; `SNOWFLAKE_PRIVATE_KEY_PATH` when unset.
    pub private_key_path: Option<PathBuf>,
    /// A storage integration for the `s3://` store: copies then unload straight into it
    /// instead of through an internal stage.
    pub storage_integration: Option<String>,
    /// The role policies and same-creation-time tables are read in; `role` when unset.
    pub policy_role: Option<String>,
    /// Roles whose sessions may read tables under a role-only row access policy from the copy.
    #[serde(default)]
    pub serve_as_roles: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Clients {
    /// Client networks allowed to reach Snowflake through this server.
    pub allow: Vec<IpNet>,
    /// Load balancers whose X-Forwarded-For header names the client. A request from one of
    /// them must name a client outside this list in X-Forwarded-For, or it is refused; the
    /// Forwarded header is not read. On a plain-HTTP listener off loopback, only these peers
    /// may connect.
    #[serde(default)]
    pub trusted_proxies: Vec<IpNet>,
}

/// Where the TLS certificate comes from: files it re-reads when they change, or an
/// ACME certificate authority it obtains and renews a certificate from by itself.
#[derive(Debug, Deserialize)]
#[serde(try_from = "RawTls")]
pub enum Tls {
    Files(CertificateFiles),
    Acme(Acme),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CertificateFiles {
    /// PEM certificate chain for the host name, leaf first.
    pub certificate: PathBuf,
    /// PEM private key of the leaf certificate.
    pub private_key: PathBuf,
}

/// An ACME certificate for the names and IP addresses clients connect to, validated with
/// TLS-ALPN-01 on the listener itself, which must therefore be reachable on port 443
/// from the certificate authority.
#[derive(Debug, Clone)]
pub struct Acme {
    pub identifiers: Vec<AcmeIdentifier>,
    /// The directory for the ACME account, certificate and key.
    pub state: PathBuf,
    /// The certificate authority's ACME directory URL; Let's Encrypt unless set.
    pub directory: url::Url,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AcmeIdentifier {
    Dns(String),
    Ip(std::net::IpAddr),
}

impl std::fmt::Display for AcmeIdentifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dns(name) => f.write_str(name),
            Self::Ip(ip) => write!(f, "{ip}"),
        }
    }
}

pub const LETS_ENCRYPT: &str = "https://acme-v02.api.letsencrypt.org/directory";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTls {
    certificate: Option<PathBuf>,
    private_key: Option<PathBuf>,
    acme: Option<Vec<String>>,
    acme_state: Option<PathBuf>,
    acme_directory: Option<url::Url>,
}

impl TryFrom<RawTls> for Tls {
    type Error = String;

    fn try_from(raw: RawTls) -> Result<Self, String> {
        match raw {
            RawTls {
                certificate: Some(certificate),
                private_key: Some(private_key),
                acme: None,
                acme_state: None,
                acme_directory: None,
            } => Ok(Self::Files(CertificateFiles {
                certificate,
                private_key,
            })),
            RawTls {
                certificate: None,
                private_key: None,
                acme: Some(names),
                acme_state,
                acme_directory,
            } => {
                if names.is_empty() {
                    return Err("tls.acme needs at least one host name or IP address".into());
                }
                let mut identifiers = names
                    .iter()
                    .map(|name| identifier(name))
                    .collect::<Result<Vec<_>, _>>()?;
                identifiers.sort();
                identifiers.dedup();
                let directory = match acme_directory {
                    Some(url) if url.scheme() == "https" => url,
                    Some(url) => return Err(format!("tls.acme_directory {url} is not https")),
                    None => LETS_ENCRYPT.parse().expect("a valid URL"),
                };
                Ok(Self::Acme(Acme {
                    identifiers,
                    state: acme_state.unwrap_or_else(|| PathBuf::from("acme")),
                    directory,
                }))
            }
            _ => Err(
                "tls takes either certificate and private_key, or acme with optional acme_state and acme_directory"
                    .into(),
            ),
        }
    }
}

fn identifier(name: &str) -> Result<AcmeIdentifier, String> {
    if let Ok(ip) = name.parse::<std::net::IpAddr>() {
        return Ok(AcmeIdentifier::Ip(ip));
    }
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    let valid = !name.is_empty()
        && name.len() <= 253
        && name.contains('.')
        && name.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        });
    if valid {
        Ok(AcmeIdentifier::Dns(name))
    } else {
        Err(format!(
            "tls.acme: {name:?} is neither an IP address nor a host name; Let's Encrypt validates wildcards only through DNS"
        ))
    }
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    listen: Option<SocketAddr>,
    snowflake: Option<url::Url>,
    audit_log: Option<PathBuf>,
    session_store: Option<PathBuf>,
    metrics: Option<SocketAddr>,
    #[serde(default)]
    bypass: bool,
    #[serde(default = "on")]
    telemetry: bool,
    clients: Option<Clients>,
    tls: Option<Tls>,
    copy: Option<Mirror>,
    pgwire: Option<Pgwire>,
    sync: Option<Sync>,
    ui: Option<Ui>,
}

fn on() -> bool {
    true
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, Error> {
        let text = std::fs::read_to_string(path).map_err(|e| Error::Read(path.to_owned(), e))?;
        let file: File = toml::from_str(&text).map_err(|e| Error::Parse(path.to_owned(), e))?;
        let invalid = |message: &str| Error::Invalid(path.to_owned(), message.to_owned());
        let serve = match file.listen {
            Some(listen) => Some(Serve {
                listen,
                snowflake: file
                    .snowflake
                    .ok_or_else(|| invalid("listen needs snowflake, the account URL"))?,
                audit_log: file
                    .audit_log
                    .ok_or_else(|| invalid("listen needs audit_log"))?,
                session_store: file.session_store,
                metrics: file.metrics,
                clients: file
                    .clients
                    .ok_or_else(|| invalid("listen needs [clients]"))?,
            }),
            None => {
                let orphans = [
                    ("snowflake", file.snowflake.is_some()),
                    ("audit_log", file.audit_log.is_some()),
                    ("session_store", file.session_store.is_some()),
                    ("metrics", file.metrics.is_some()),
                    ("[clients]", file.clients.is_some()),
                    ("[ui]", file.ui.is_some()),
                ];
                if let Some((key, _)) = orphans.iter().find(|(_, set)| *set) {
                    return Err(invalid(&format!(
                        "{key} applies to the Snowflake server, which runs only when listen is set"
                    )));
                }
                None
            }
        };
        if serve.is_none() && file.pgwire.is_none() && file.sync.is_none() {
            return Err(invalid(
                "nothing to run: set listen for Snowflake drivers, [pgwire] for Postgres clients or [sync] to keep the copy",
            ));
        }
        if let Some(sync) = &file.sync {
            if file.copy.is_none() {
                return Err(invalid(
                    "[sync] needs [copy]: sync writes the copy to its store",
                ));
            }
            if sync.databases.is_empty() && sync.schemas.is_empty() {
                return Err(invalid(
                    "[sync] needs databases or schemas: the tables sync may copy",
                ));
            }
            for (key, value) in [
                ("max_usd_per_day", sync.max_usd_per_day),
                ("credit_price", sync.credit_price),
            ] {
                if !(value.is_finite() && value > 0.0) {
                    return Err(invalid(&format!(
                        "[sync] {key} must be a positive number of US dollars, not {value}"
                    )));
                }
            }
            for (key, value) in [
                ("account", &sync.account),
                ("user", &sync.user),
                ("role", &sync.role),
                ("warehouse", &sync.warehouse),
                ("database", &sync.database),
                ("schema", &sync.schema),
            ] {
                if value.trim().is_empty() {
                    return Err(invalid(&format!("[sync] {key} is empty")));
                }
            }
            if sync.storage_integration.is_some()
                && !file
                    .copy
                    .as_ref()
                    .is_some_and(|copy| copy.store.starts_with("s3://"))
            {
                return Err(invalid(
                    "[sync] storage_integration needs an s3:// store in [copy]",
                ));
            }
        }
        if let Some(pgwire) = &file.pgwire {
            let most = tokio::sync::Semaphore::MAX_PERMITS;
            if !(1..=most).contains(&pgwire.max_connections) {
                return Err(invalid(&format!(
                    "[pgwire] max_connections must be between 1 and {most}"
                )));
            }
            if file.copy.is_none() {
                return Err(invalid(
                    "[pgwire] needs [copy]: Postgres clients are answered only from the copy",
                ));
            }
            if pgwire.tls.is_none()
                && matches!(file.tls, Some(Tls::Acme(_)))
                && !pgwire.listen.ip().is_loopback()
            {
                return Err(invalid(
                    "[pgwire] off loopback needs [pgwire.tls] with certificate and private_key: the acme certificate in [tls] serves only Snowflake drivers",
                ));
            }
            if let Some(cap) = pgwire
                .tenancy
                .as_ref()
                .and_then(|t| t.max_connections_per_tenant)
                && cap.get() >= pgwire.max_connections
            {
                return Err(invalid(&format!(
                    "max_connections_per_tenant ({cap}) must be below max_connections ({}), or one tenant can still hold every connection",
                    pgwire.max_connections
                )));
            }
        }
        let mut config = Config {
            serve,
            pgwire: file.pgwire,
            tls: file.tls,
            copy: file.copy,
            sync: file.sync,
            ui: file.ui,
            bypass: file.bypass,
            telemetry: file.telemetry,
        };
        config.resolve(path.parent().unwrap_or(Path::new(".")));
        Ok(config)
    }

    fn resolve(&mut self, base: &Path) {
        let resolve = |p: &mut PathBuf| *p = base.join(&*p);
        let resolve_files = |files: &mut CertificateFiles| {
            resolve(&mut files.certificate);
            resolve(&mut files.private_key);
        };
        if let Some(serve) = &mut self.serve {
            resolve(&mut serve.audit_log);
            serve.session_store.as_mut().map(resolve);
        }
        if let Some(ui) = &mut self.ui {
            ui.estimate.as_mut().map(resolve);
        }
        if let Some(sync) = &mut self.sync {
            sync.private_key_path.as_mut().map(resolve);
        }
        match &mut self.tls {
            Some(Tls::Files(files)) => resolve_files(files),
            Some(Tls::Acme(acme)) => resolve(&mut acme.state),
            None => {}
        }
        if let Some(pgwire) = &mut self.pgwire {
            match &mut pgwire.tls {
                Some(files) => resolve_files(files),
                None => {
                    if let Some(Tls::Files(files)) = &self.tls {
                        pgwire.tls = Some(files.clone());
                    }
                }
            }
            if let Some(tenancy) = &mut pgwire.tenancy {
                resolve(&mut tenancy.key);
            }
        }
        if let Some(copy) = &mut self.copy {
            resolve(&mut copy.work_dir);
            if !copy.store.starts_with("s3://") {
                copy.store = base.join(&copy.store).to_string_lossy().into_owned();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tls(table: &str) -> Result<Tls, String> {
        #[derive(Deserialize)]
        struct Wrapper {
            tls: Tls,
        }
        toml::from_str::<Wrapper>(&format!("[tls]\n{table}"))
            .map(|w| w.tls)
            .map_err(|e| e.to_string())
    }

    #[test]
    fn acme_names_and_ip_addresses_parse_with_lets_encrypt_by_default() {
        let Ok(Tls::Acme(acme)) = tls(
            r#"acme = ["MyOrg-MyAccount.Snowflake.Example.com.", "203.0.113.7", "2001:db8::1"]"#,
        ) else {
            panic!("an ACME table");
        };
        assert_eq!(
            acme.identifiers,
            vec![
                AcmeIdentifier::Dns("myorg-myaccount.snowflake.example.com".into()),
                AcmeIdentifier::Ip("203.0.113.7".parse().unwrap()),
                AcmeIdentifier::Ip("2001:db8::1".parse().unwrap()),
            ]
        );
        assert_eq!(acme.state, PathBuf::from("acme"));
        assert_eq!(
            acme.directory.as_str(),
            "https://acme-v02.api.letsencrypt.org/directory"
        );
    }

    #[test]
    fn tls_takes_files_or_acme_but_not_both_or_neither() {
        assert!(matches!(
            tls("certificate = \"a.pem\"\nprivate_key = \"a.key\""),
            Ok(Tls::Files(_))
        ));
        for table in [
            "",
            "certificate = \"a.pem\"",
            "acme = [\"a.example.com\"]\ncertificate = \"a.pem\"\nprivate_key = \"a.key\"",
            "certificate = \"a.pem\"\nprivate_key = \"a.key\"\nacme_state = \"s\"",
            "acme = []",
            "acme = [\"*.example.com\"]",
            "acme = [\"localhost\"]",
            "acme = [\"-a.example.com\"]",
            "acme = [\"a.example.com\"]\nacme_directory = \"http://ca.example/directory\"",
            "acme = [\"a.example.com\"]\nunknown = 1",
        ] {
            assert!(tls(table).is_err(), "{table:?} parsed");
        }
    }
}
