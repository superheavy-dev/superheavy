use std::net::SocketAddr;
use std::path::{Path, PathBuf};

pub use superheavy_frontdoor::config::{CertificateFiles as Tls, Mirror, Pgwire, Signing, Tenancy};

/// The Postgres listener of a `superheavy.toml`: its `[pgwire]` section, with the top-level
/// `[tls]` when it sets none, and the `[copy]` it answers from.
#[derive(Debug, Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub max_connections: usize,
    pub authentication_timeout_seconds: u64,
    pub copy: Mirror,
    pub tls: Option<Tls>,
    pub tenancy: Option<Tenancy>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Load(#[from] superheavy_frontdoor::config::Error),
    #[error("{0} has no [pgwire] section")]
    Missing(PathBuf),
}

impl Config {
    /// The Postgres listener of a loaded configuration, None without `[pgwire]`.
    pub fn of(file: &superheavy_frontdoor::config::Config) -> Option<Self> {
        let pgwire = file.pgwire.clone()?;
        Some(Self {
            listen: pgwire.listen,
            max_connections: pgwire.max_connections,
            authentication_timeout_seconds: pgwire.authentication_timeout_seconds,
            copy: file.copy.clone()?,
            tls: pgwire.tls,
            tenancy: pgwire.tenancy,
        })
    }

    /// The Postgres listener of the `superheavy.toml` at PATH.
    pub fn load(path: &Path) -> Result<Self, Error> {
        let file = superheavy_frontdoor::config::Config::load(path)?;
        Self::of(&file).ok_or_else(|| Error::Missing(path.to_owned()))
    }
}
