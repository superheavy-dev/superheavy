//! Everything about how clients reach the front door and how the front door reaches Snowflake:
//! listening, TLS, which client a request comes from, and the upstream URL.

use std::net::IpAddr;
use std::sync::Arc;

use ipnet::IpNet;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;

use crate::config::{Clients, Config, Tls};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "{0} serves plain HTTP on a non-loopback address; add [tls] or a trusted proxy that terminates TLS"
    )]
    PlainHttp(std::net::SocketAddr),
    #[error("the Snowflake URL {0} must use https unless it points at this host")]
    PlainUpstream(url::Url),
    #[error("TLS: {0}")]
    Tls(String),
}

pub struct Edge {
    pub tls: Option<TlsAcceptor>,
    allow: Vec<IpNet>,
    trusted_proxies: Vec<IpNet>,
    upstream: url::Url,
}

impl Edge {
    pub fn new(config: &Config) -> Result<Self, Error> {
        let Clients {
            allow,
            trusted_proxies,
        } = &config.clients;
        if config.tls.is_none() && !config.listen.ip().is_loopback() && trusted_proxies.is_empty() {
            return Err(Error::PlainHttp(config.listen));
        }
        let loopback = match config.snowflake.host() {
            Some(url::Host::Domain(d)) => d == "localhost",
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            None => false,
        };
        if config.snowflake.scheme() != "https" && !loopback {
            return Err(Error::PlainUpstream(config.snowflake.clone()));
        }
        Ok(Self {
            tls: config.tls.as_ref().map(acceptor).transpose()?,
            allow: allow.clone(),
            trusted_proxies: trusted_proxies.clone(),
            upstream: config.snowflake.clone(),
        })
    }

    /// The client a request came from: the peer, or, when the peer is a trusted proxy, the
    /// nearest address in X-Forwarded-For that is not one.
    pub fn client(&self, peer: IpAddr, headers: &http::HeaderMap) -> IpAddr {
        let peer = peer.to_canonical();
        let trusted = |ip: &IpAddr| self.trusted_proxies.iter().any(|n| n.contains(ip));
        if !trusted(&peer) {
            return peer;
        }
        let forwarded: Vec<IpAddr> = headers
            .get_all("x-forwarded-for")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .map(|ip| ip.trim().parse::<IpAddr>().map(|ip| ip.to_canonical()))
            .collect::<Result<_, _>>()
            .unwrap_or_default();
        forwarded
            .into_iter()
            .rev()
            .find(|ip| !trusted(ip))
            .unwrap_or(peer)
    }

    pub fn admits(&self, client: IpAddr) -> bool {
        self.allow.iter().any(|n| n.contains(&client))
    }

    /// The Snowflake URL for a request the client sent to `path_and_query`.
    pub fn upstream(&self, path_and_query: &str) -> String {
        format!(
            "{}{}",
            self.upstream.as_str().trim_end_matches('/'),
            path_and_query
        )
    }
}

fn acceptor(tls: &Tls) -> Result<TlsAcceptor, Error> {
    let error = |what: &std::path::Path, e: &dyn std::fmt::Display| {
        Error::Tls(format!("{}: {e}", what.display()))
    };
    let chain = CertificateDer::pem_file_iter(&tls.certificate)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|e| error(&tls.certificate, &e))?;
    let key =
        PrivateKeyDer::from_pem_file(&tls.private_key).map_err(|e| error(&tls.private_key, &e))?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| Error::Tls(e.to_string()))?
    .with_no_client_auth()
    .with_single_cert(chain, key)
    .map_err(|e| Error::Tls(e.to_string()))?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edge(trusted: &[&str]) -> Edge {
        Edge {
            tls: None,
            allow: vec!["10.0.0.0/8".parse().unwrap(), "::1/128".parse().unwrap()],
            trusted_proxies: trusted.iter().map(|n| n.parse().unwrap()).collect(),
            upstream: "https://a-b.snowflakecomputing.com/".parse().unwrap(),
        }
    }

    fn headers(xff: &[&str]) -> http::HeaderMap {
        let mut h = http::HeaderMap::new();
        for v in xff {
            h.append("x-forwarded-for", v.parse().unwrap());
        }
        h
    }

    #[test]
    fn untrusted_peers_cannot_claim_another_address() {
        let e = edge(&[]);
        let peer: IpAddr = "192.0.2.1".parse().unwrap();
        assert_eq!(e.client(peer, &headers(&["10.0.0.1"])), peer);
        assert!(!e.admits(peer));
    }

    #[test]
    fn trusted_proxies_name_the_nearest_untrusted_client() {
        let e = edge(&["172.16.0.0/12"]);
        let peer: IpAddr = "172.16.0.5".parse().unwrap();
        assert_eq!(
            e.client(peer, &headers(&["10.1.1.1, 192.0.2.7", "172.16.0.9"])),
            "192.0.2.7".parse::<IpAddr>().unwrap()
        );
        assert_eq!(e.client(peer, &headers(&[])), peer);
        assert_eq!(e.client(peer, &headers(&["not an ip"])), peer);
    }

    #[test]
    fn mapped_addresses_match_their_ipv4_networks() {
        let e = edge(&[]);
        let client = e.client("::ffff:10.2.3.4".parse().unwrap(), &headers(&[]));
        assert!(e.admits(client));
    }

    #[test]
    fn upstream_keeps_path_and_query() {
        assert_eq!(
            edge(&[]).upstream("/session/v1/login-request?databaseName=D&roleName=R"),
            "https://a-b.snowflakecomputing.com/session/v1/login-request?databaseName=D&roleName=R"
        );
    }
}
