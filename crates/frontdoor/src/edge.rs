//! Everything about how clients reach the front door and how the front door reaches Snowflake:
//! listening, TLS, which client a request comes from, and the upstream address.

use std::net::IpAddr;
use std::sync::Arc;

use http::Uri;
use http::uri::{Authority, PathAndQuery, Scheme};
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
    #[error("the Snowflake URL {0} must be a scheme and host with no path or query")]
    UpstreamPath(url::Url),
    #[error("TLS: {0}")]
    Tls(String),
}

/// Why a request's client could not be identified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unidentified {
    /// The listener serves plain HTTP for a TLS-terminating proxy, and the peer is not one.
    NotAProxy,
    /// A trusted proxy sent no X-Forwarded-For address outside the trusted proxies.
    NoForwardedClient,
}

impl Unidentified {
    pub fn reason(self) -> &'static str {
        match self {
            Self::NotAProxy => "plain-HTTP listener accepts only its trusted proxies",
            Self::NoForwardedClient => "trusted proxy named no client in X-Forwarded-For",
        }
    }
}

pub struct Edge {
    pub tls: Option<TlsAcceptor>,
    allow: Vec<IpNet>,
    trusted_proxies: Vec<IpNet>,
    /// The listener serves plain HTTP off loopback, so only trusted proxies may connect.
    proxies_only: bool,
    upstream: (Scheme, Authority),
}

impl Edge {
    pub fn new(config: &Config) -> Result<Self, Error> {
        let Clients {
            allow,
            trusted_proxies,
        } = &config.clients;
        let proxies_only = config.tls.is_none() && !config.listen.ip().is_loopback();
        if proxies_only && trusted_proxies.is_empty() {
            return Err(Error::PlainHttp(config.listen));
        }
        let url = &config.snowflake;
        let loopback = match url.host() {
            Some(url::Host::Domain(d)) => d == "localhost",
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            None => false,
        };
        if url.scheme() != "https" && !loopback {
            return Err(Error::PlainUpstream(url.clone()));
        }
        if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
            return Err(Error::UpstreamPath(url.clone()));
        }
        let upstream: Uri = url
            .as_str()
            .parse()
            .map_err(|_| Error::UpstreamPath(url.clone()))?;
        let upstream = upstream
            .scheme()
            .cloned()
            .zip(upstream.authority().cloned())
            .ok_or_else(|| Error::UpstreamPath(url.clone()))?;
        Ok(Self {
            tls: config.tls.as_ref().map(acceptor).transpose()?,
            allow: allow.clone(),
            trusted_proxies: trusted_proxies.clone(),
            proxies_only,
            upstream,
        })
    }

    fn trusted(&self, ip: &IpAddr) -> bool {
        self.trusted_proxies.iter().any(|n| n.contains(ip))
    }

    /// The client a request came from: the peer, or, when the peer is a trusted proxy, the
    /// nearest address in X-Forwarded-For that is not one.
    pub fn client(&self, peer: IpAddr, headers: &http::HeaderMap) -> Result<IpAddr, Unidentified> {
        let peer = peer.to_canonical();
        if !self.trusted(&peer) {
            return if self.proxies_only {
                Err(Unidentified::NotAProxy)
            } else {
                Ok(peer)
            };
        }
        let forwarded: Vec<IpAddr> = headers
            .get_all("x-forwarded-for")
            .iter()
            .map(|v| v.to_str().map_err(drop))
            .collect::<Result<Vec<_>, _>>()
            .and_then(|values| {
                values
                    .iter()
                    .flat_map(|v| v.split(','))
                    .map(|ip| {
                        ip.trim()
                            .parse::<IpAddr>()
                            .map(|ip| ip.to_canonical())
                            .map_err(drop)
                    })
                    .collect()
            })
            .map_err(|()| Unidentified::NoForwardedClient)?;
        forwarded
            .into_iter()
            .rev()
            .find(|ip| !self.trusted(ip))
            .ok_or(Unidentified::NoForwardedClient)
    }

    pub fn admits(&self, client: IpAddr) -> bool {
        self.allow.iter().any(|n| n.contains(&client))
    }

    /// The Snowflake address for a request the client sent to `path_and_query`, which is kept
    /// exactly as received.
    pub fn upstream(&self, path_and_query: PathAndQuery) -> Uri {
        Uri::builder()
            .scheme(self.upstream.0.clone())
            .authority(self.upstream.1.clone())
            .path_and_query(path_and_query)
            .build()
            .expect("a scheme, an authority and a parsed path always form a URI")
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

    fn edge(trusted: &[&str], proxies_only: bool) -> Edge {
        Edge {
            tls: None,
            allow: vec!["10.0.0.0/8".parse().unwrap(), "::1/128".parse().unwrap()],
            trusted_proxies: trusted.iter().map(|n| n.parse().unwrap()).collect(),
            proxies_only,
            upstream: (
                Scheme::HTTPS,
                Authority::from_static("a-b.snowflakecomputing.com"),
            ),
        }
    }

    fn headers(xff: &[&str]) -> http::HeaderMap {
        let mut h = http::HeaderMap::new();
        for v in xff {
            h.append("x-forwarded-for", v.parse().unwrap());
        }
        h
    }

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn untrusted_peers_cannot_claim_another_address() {
        let e = edge(&[], false);
        assert_eq!(
            e.client(ip("192.0.2.1"), &headers(&["10.0.0.1"])),
            Ok(ip("192.0.2.1"))
        );
        assert!(!e.admits(ip("192.0.2.1")));
    }

    #[test]
    fn trusted_proxies_name_the_nearest_untrusted_client() {
        let e = edge(&["172.16.0.0/12"], false);
        let peer = ip("172.16.0.5");
        assert_eq!(
            e.client(peer, &headers(&["10.1.1.1, 192.0.2.7", "172.16.0.9"])),
            Ok(ip("192.0.2.7"))
        );
    }

    #[test]
    fn a_proxy_without_a_usable_client_address_is_refused() {
        let e = edge(&["172.16.0.0/12"], false);
        let peer = ip("172.16.0.5");
        for xff in [
            &[][..],
            &["not an ip"],
            &["10.0.0.1, bogus"],
            &["172.16.0.9"],
        ] {
            assert_eq!(
                e.client(peer, &headers(xff)),
                Err(Unidentified::NoForwardedClient),
                "{xff:?}"
            );
        }
    }

    #[test]
    fn plain_http_listeners_accept_only_trusted_proxies() {
        let e = edge(&["172.16.0.0/12"], true);
        assert_eq!(
            e.client(ip("10.0.0.1"), &headers(&[])),
            Err(Unidentified::NotAProxy)
        );
        assert_eq!(
            e.client(ip("172.16.0.5"), &headers(&["10.0.0.1"])),
            Ok(ip("10.0.0.1"))
        );
    }

    #[test]
    fn mapped_addresses_match_their_ipv4_networks() {
        let e = edge(&[], false);
        let client = e.client(ip("::ffff:10.2.3.4"), &headers(&[])).unwrap();
        assert!(e.admits(client));
    }

    #[test]
    fn upstream_keeps_path_and_query_unparsed() {
        for raw in [
            "/session/v1/login-request?databaseName=D&roleName=R",
            "/a/../b/./c%2e%2e/%2F?x=..&y=%20",
        ] {
            let uri = edge(&[], false).upstream(PathAndQuery::from_maybe_shared(raw).unwrap());
            assert_eq!(
                uri.to_string(),
                format!("https://a-b.snowflakecomputing.com{raw}")
            );
        }
    }
}
