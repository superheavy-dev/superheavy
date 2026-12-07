use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use ipnet::IpNet;
use serde::Deserialize;

/// The configuration of a server `superheavy serve` runs, read from a TOML file.
///
/// `@toml
/// listen = "127.0.0.1:8085"
/// snowflake = "https://myorg-myaccount.snowflakecomputing.com"
/// audit_log = "audit.jsonl"
/// # Optional: a directory shared by every server on this host that serves the same clients.
/// session_store = "sessions"
/// # Optional: serve /metrics and /healthz over plain HTTP on this address.
/// metrics = "0.0.0.0:9090"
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
/// # Optional: answer eligible SELECTs from the copy the sync daemon keeps.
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
    pub copy: Option<Mirror>,
    pub ui: Option<Ui>,
}

/// The dashboard: a page and `/api/status`, which carry counts, reason keys from a fixed list,
/// whether the bypass is on, the copied tables' freshness and the estimate's savings range,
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
    /// The source id the sync daemon stores the copy's tables under.
    pub source: String,
    /// The copy's object store: a directory, or `s3://bucket/prefix`.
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
}

impl Mirror {
    /// While this file exists, the server sends every query live to Snowflake and records
    /// `bypass` as the reason. It is read before each statement, so creating or removing it
    /// takes effect from the next statement, with no restart and no client change. A file whose
    /// presence cannot be checked counts as present. While it exists, a server starts even
    /// when its first read of the copy fails.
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
        match &mut config.tls {
            Some(Tls::Files(files)) => {
                resolve(&mut files.certificate);
                resolve(&mut files.private_key);
            }
            Some(Tls::Acme(acme)) => resolve(&mut acme.state),
            None => {}
        }
        if let Some(copy) = &mut config.copy {
            resolve(&mut copy.work_dir);
            if !copy.store.starts_with("s3://") {
                copy.store = base.join(&copy.store).to_string_lossy().into_owned();
            }
        }
        Ok(config)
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
