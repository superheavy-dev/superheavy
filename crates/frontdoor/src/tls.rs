use std::collections::{BTreeSet, HashMap};
use std::io::ErrorKind;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use instant_acme::{
    Account, AccountBuilder, AccountCredentials, AuthorizationStatus, ChallengeType, Identifier,
    NewAccount, NewOrder, OrderStatus, RetryPolicy,
};
use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::LazyConfigAcceptor;
use tokio_rustls::server::TlsStream;

use crate::config::{self, Acme, AcmeIdentifier};
use crate::metrics::Metrics;

const ACME_TLS_ALPN: &[u8] = b"acme-tls/1";
const SHORT_LIVED: &str = "shortlived";
const FILE_POLL: Duration = Duration::from_secs(30);
const FIRST_RETRY: Duration = Duration::from_secs(5 * 60);
const LAST_RETRY: Duration = Duration::from_secs(4 * 60 * 60);
const RECHECK: Duration = Duration::from_secs(60 * 60);
const AFTER_ISSUE: Duration = Duration::from_secs(24 * 60 * 60);
const VALIDATION: RetryPolicy = RetryPolicy::new().timeout(Duration::from_secs(120));

#[derive(Debug)]
struct Served {
    key: Arc<CertifiedKey>,
    not_before: i64,
    not_after: i64,
    covers: BTreeSet<AcmeIdentifier>,
}

impl Served {
    fn answers(&self, server_name: &str) -> bool {
        let name = server_name.trim_end_matches('.').to_ascii_lowercase();
        self.covers.iter().any(|covered| match covered {
            AcmeIdentifier::Dns(dns) => match dns.strip_prefix("*.") {
                Some(parent) => name
                    .split_once('.')
                    .is_some_and(|(label, rest)| !label.is_empty() && rest == parent),
                None => *dns == name,
            },
            AcmeIdentifier::Ip(_) => false,
        })
    }
}

#[derive(Debug, Default)]
struct Certificates {
    current: RwLock<Option<Arc<Served>>>,
    challenges: RwLock<HashMap<String, Arc<CertifiedKey>>>,
}

impl Certificates {
    fn current(&self) -> Option<Arc<Served>> {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn serve(&self, served: Served, metrics: Option<&Metrics>) {
        if let Some(metrics) = metrics {
            metrics.certificate_expires(served.not_after);
        }
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(served));
    }
}

#[derive(Debug)]
struct Current(Arc<Certificates>);

impl ResolvesServerCert for Current {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.0.current().map(|served| served.key.clone())
    }
}

#[derive(Debug)]
struct Challenge(Arc<Certificates>);

impl ResolvesServerCert for Challenge {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let name = hello
            .server_name()?
            .trim_end_matches('.')
            .to_ascii_lowercase();
        self.0
            .challenges
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&name)
            .cloned()
    }
}

#[derive(Debug, Clone)]
enum Source {
    Files {
        files: config::CertificateFiles,
        loaded: (Vec<u8>, Vec<u8>),
    },
    Acme(Renewer),
}

pub struct Tls {
    certificates: Arc<Certificates>,
    serving: Arc<ServerConfig>,
    validating: Option<Arc<ServerConfig>>,
    source: Source,
}

impl Tls {
    pub fn new(config: &config::Tls) -> Result<Self, String> {
        let certificates = Arc::<Certificates>::default();
        let source = match config {
            config::Tls::Files(files) => {
                let read = |path: &Path| {
                    std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))
                };
                let loaded = (read(&files.certificate)?, read(&files.private_key)?);
                let served = served(&loaded.0, &loaded.1).map_err(|e| {
                    format!(
                        "{} and {}: {e}",
                        files.certificate.display(),
                        files.private_key.display()
                    )
                })?;
                certificates.serve(served, None);
                Source::Files {
                    files: files.clone(),
                    loaded,
                }
            }
            config::Tls::Acme(acme) => {
                let renewer = Renewer {
                    acme: acme.clone(),
                    ca_root: None,
                };
                renewer.prepare()?;
                if let Some(served) = renewer.kept() {
                    certificates.serve(served, None);
                }
                Source::Acme(renewer)
            }
        };
        let serving = server_config(Arc::new(Current(certificates.clone())), vec![])?;
        let validating = match source {
            Source::Acme(_) => Some(server_config(
                Arc::new(Challenge(certificates.clone())),
                vec![ACME_TLS_ALPN.to_vec()],
            )?),
            Source::Files { .. } => None,
        };
        Ok(Self {
            certificates,
            serving,
            validating,
            source,
        })
    }

    pub fn maintain(&self, metrics: Arc<Metrics>) {
        metrics.serves_tls();
        if let Some(served) = self.certificates.current() {
            metrics.certificate_expires(served.not_after);
        }
        let certificates = Arc::downgrade(&self.certificates);
        match self.source.clone() {
            Source::Files { files, loaded } => {
                tokio::spawn(reload_forever(certificates, files, loaded, metrics));
            }
            Source::Acme(renewer) => {
                tokio::spawn(renewer.renew_forever(certificates, metrics));
            }
        }
    }

    pub async fn accept<S>(&self, stream: S) -> Option<TlsStream<S>>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let start = LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream)
            .await
            .ok()?;
        let hello = start.client_hello();
        let validation = offers_only_acme(&hello);
        let covered = hello.server_name().is_none_or(|name| {
            self.certificates
                .current()
                .is_some_and(|served| served.answers(name))
        });
        if validation {
            if let Some(validating) = &self.validating {
                let _ = start.into_stream(validating.clone()).await;
            }
            return None;
        }
        if !covered {
            return None;
        }
        start.into_stream(self.serving.clone()).await.ok()
    }

    pub async fn validate<S>(&self, stream: S)
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let Some(validating) = &self.validating else {
            return;
        };
        let Ok(start) = LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream).await
        else {
            return;
        };
        if offers_only_acme(&start.client_hello()) {
            let _ = start.into_stream(validating.clone()).await;
        }
    }
}

fn offers_only_acme(hello: &ClientHello<'_>) -> bool {
    hello
        .alpn()
        .is_some_and(|mut offered| offered.all(|p| p == ACME_TLS_ALPN))
}

fn server_config(
    resolver: Arc<dyn ResolvesServerCert>,
    alpn: Vec<Vec<u8>>,
) -> Result<Arc<ServerConfig>, String> {
    let mut config = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| e.to_string())?
    .with_no_client_auth()
    .with_cert_resolver(resolver);
    config.alpn_protocols = alpn;
    Ok(Arc::new(config))
}

fn served(chain_pem: &[u8], key_pem: &[u8]) -> Result<Served, String> {
    let chain = CertificateDer::pem_slice_iter(chain_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    let leaf = chain.first().ok_or("no certificate in the chain")?.clone();
    let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|e| e.to_string())?;
    let key = CertifiedKey::from_der(chain, key, &rustls::crypto::aws_lc_rs::default_provider())
        .map_err(|e| e.to_string())?;
    let (_, parsed) = x509_parser::parse_x509_certificate(&leaf).map_err(|e| e.to_string())?;
    let validity = parsed.validity();
    let covers = parsed
        .subject_alternative_name()
        .map_err(|e| e.to_string())?
        .map(|san| {
            san.value
                .general_names
                .iter()
                .filter_map(|name| match name {
                    x509_parser::extensions::GeneralName::DNSName(dns) => {
                        Some(AcmeIdentifier::Dns(dns.to_ascii_lowercase()))
                    }
                    x509_parser::extensions::GeneralName::IPAddress(bytes) => {
                        ip(bytes).map(AcmeIdentifier::Ip)
                    }
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_else(|| {
            parsed
                .subject()
                .iter_common_name()
                .filter_map(|cn| cn.as_str().ok())
                .map(|cn| AcmeIdentifier::Dns(cn.to_ascii_lowercase()))
                .collect()
        });
    Ok(Served {
        key: Arc::new(key),
        not_before: validity.not_before.timestamp(),
        not_after: validity.not_after.timestamp(),
        covers,
    })
}

fn ip(bytes: &[u8]) -> Option<IpAddr> {
    match bytes.len() {
        4 => <[u8; 4]>::try_from(bytes).ok().map(IpAddr::from),
        16 => <[u8; 16]>::try_from(bytes).ok().map(IpAddr::from),
        _ => None,
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

async fn reload_forever(
    certificates: Weak<Certificates>,
    files: config::CertificateFiles,
    loaded: (Vec<u8>, Vec<u8>),
    metrics: Arc<Metrics>,
) {
    let config::CertificateFiles {
        certificate,
        private_key,
    } = files;
    let mut last = Some(loaded);
    loop {
        tokio::time::sleep(FILE_POLL).await;
        let Some(certificates) = certificates.upgrade() else {
            return;
        };
        reload(
            &certificates,
            &certificate,
            &private_key,
            &mut last,
            &metrics,
        );
    }
}

fn reload(
    certificates: &Certificates,
    certificate: &Path,
    private_key: &Path,
    last: &mut Option<(Vec<u8>, Vec<u8>)>,
    metrics: &Metrics,
) {
    let read = std::fs::read(certificate)
        .ok()
        .zip(std::fs::read(private_key).ok());
    if read.is_none() || read == *last {
        return;
    }
    let Some((chain, key)) = &read else {
        return;
    };
    let checked = served(chain, key).and_then(|next| {
        match certificates
            .current()
            .and_then(|current| dropped_issuer(&current.key, &next.key))
        {
            Some(issuer) => Err(format!(
                "the chain stops before its issuer {issuer}, which the served chain includes; \
                 publish the full chain and key together"
            )),
            None => Ok(next),
        }
    });
    match checked {
        Ok(served) => {
            eprintln!(
                "tls: serving the certificate in {}, valid until {}",
                certificate.display(),
                timestamp(served.not_after)
            );
            certificates.serve(served, Some(metrics));
        }
        Err(e) => {
            metrics.certificate_failed();
            eprintln!(
                "tls: keeping the current certificate; {} and {}: {e}",
                certificate.display(),
                private_key.display()
            );
        }
    }
    *last = read;
}

fn dropped_issuer(current: &CertifiedKey, next: &CertifiedKey) -> Option<String> {
    let (_, last) = x509_parser::parse_x509_certificate(next.cert.last()?).ok()?;
    let issuer = last.issuer();
    if issuer.as_raw() == last.subject().as_raw() {
        return None;
    }
    current
        .cert
        .iter()
        .filter_map(|der| x509_parser::parse_x509_certificate(der).ok())
        .any(|(_, held)| {
            held.subject().as_raw() == issuer.as_raw()
                && held.issuer().as_raw() != held.subject().as_raw()
        })
        .then(|| issuer.to_string())
}

fn timestamp(seconds: i64) -> String {
    jiff::Timestamp::from_second(seconds).map_or_else(|_| seconds.to_string(), |t| t.to_string())
}

fn renew_at(served: Option<&Served>, wanted: &[AcmeIdentifier]) -> i64 {
    match served {
        Some(served) if served.covers.iter().eq(wanted.iter()) => {
            served.not_after - (served.not_after - served.not_before) / 3
        }
        _ => i64::MIN,
    }
}

fn next_attempt(
    served: Option<&Served>,
    wanted: &[AcmeIdentifier],
    attempts: &Attempts,
    now: i64,
) -> i64 {
    let mut start = renew_at(served, wanted);
    let same_names = attempts.issued_for.is_empty() || attempts.issued_for == names(wanted);
    if attempts.issued_at > 0 && same_names {
        start = start.max(attempts.issued_at.min(now) + seconds(AFTER_ISSUE));
    }
    start.max(
        attempts
            .retry_at
            .min(now.saturating_add(seconds(LAST_RETRY))),
    )
}

fn retry_after(failures: u32) -> Duration {
    FIRST_RETRY
        .saturating_mul(1 << failures.saturating_sub(1).min(16))
        .min(LAST_RETRY)
}

fn jittered(delay: Duration) -> Duration {
    let mut bytes = [0; 8];
    let share = rustls::crypto::aws_lc_rs::default_provider()
        .secure_random
        .fill(&mut bytes)
        .map_or(1.0, |()| u64::from_le_bytes(bytes) as f64 / u64::MAX as f64);
    delay / 2 + delay.mul_f64(share / 2.0)
}

fn seconds(delay: Duration) -> i64 {
    i64::try_from(delay.as_secs()).unwrap_or(i64::MAX)
}

// https://letsencrypt.org/docs/rate-limits/ states every rate-limit error as "..., retry after
// 2006-01-02 15:04:05 UTC", and instant-acme does not expose a failed request's Retry-After header.
fn ca_retry_at(error: &str) -> Option<i64> {
    let (_, rest) = error.split_once("retry after ")?;
    let (stamp, zone) = (rest.get(..19)?, rest.get(19..23)?);
    if zone != " UTC" {
        return None;
    }
    format!("{}Z", stamp.replacen(' ', "T", 1))
        .parse::<jiff::Timestamp>()
        .ok()
        .map(|at| at.as_second())
}

#[derive(Serialize, Deserialize)]
struct KeptAccount {
    directory: String,
    credentials: AccountCredentials,
}

#[derive(Serialize, Deserialize)]
struct KeptCertificate {
    directory: String,
    chain: String,
    private_key: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Attempts {
    failures: u32,
    retry_at: i64,
    issued_at: i64,
    #[serde(default)]
    issued_for: Vec<String>,
}

fn names(identifiers: &[AcmeIdentifier]) -> Vec<String> {
    identifiers.iter().map(ToString::to_string).collect()
}

struct Issued {
    served: Served,
    kept: Vec<u8>,
}

#[derive(Debug, Clone)]
struct Renewer {
    acme: Acme,
    ca_root: Option<PathBuf>,
}

impl Renewer {
    fn dir(&self) -> PathBuf {
        let url = &self.acme.directory;
        let mut name = url.host_str().unwrap_or("ca").to_owned();
        if let Some(port) = url.port() {
            name.push_str(&format!("_{port}"));
        }
        name.push('-');
        for byte in &Sha256::digest(url.as_str().as_bytes())[..6] {
            name.push_str(&format!("{byte:02x}"));
        }
        self.acme.state.join(name)
    }

    fn prepare(&self) -> Result<(), String> {
        let dir = self.dir();
        let error = |e: std::io::Error| format!("{}: {e}", dir.display());
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&dir).map_err(error)?;
        #[cfg(unix)]
        std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .map_err(error)?;
        let probe = dir.join("writable");
        write_private(&probe, b"")?;
        std::fs::remove_file(&probe).map_err(error)
    }

    fn kept(&self) -> Option<Served> {
        let path = self.dir().join("certificate.json");
        let kept = match std::fs::read(&path) {
            Ok(text) => serde_json::from_slice::<KeptCertificate>(&text)
                .map_err(|e| e.to_string())
                .and_then(|kept| {
                    if kept.directory != self.acme.directory.as_str() {
                        return Err(format!("it came from {}", kept.directory));
                    }
                    served(kept.chain.as_bytes(), kept.private_key.as_bytes())
                }),
            Err(e) if e.kind() == ErrorKind::NotFound => return None,
            Err(e) => Err(e.to_string()),
        };
        kept.inspect_err(|e| {
            eprintln!("tls: ignoring the kept certificate {}: {e}", path.display())
        })
        .ok()
    }

    fn attempts(&self) -> Attempts {
        let path = self.dir().join("attempts.json");
        match std::fs::read(&path) {
            Ok(text) => serde_json::from_slice(&text).unwrap_or_else(|e| {
                eprintln!("tls: ignoring {}: {e}", path.display());
                Attempts::default()
            }),
            Err(_) => Attempts::default(),
        }
    }

    fn keep_attempts(&self, attempts: &Attempts) -> Result<(), String> {
        let path = self.dir().join("attempts.json");
        serde_json::to_vec(attempts)
            .map_err(|e| e.to_string())
            .and_then(|text| write_private(&path, &text))
            .map_err(|e| format!("could not record the certificate attempt: {e}"))
    }

    fn save(&self, kept: &[u8]) -> Result<(), String> {
        write_private(&self.dir().join("certificate.json"), kept)
    }

    async fn renew_forever(self, certificates: Weak<Certificates>, metrics: Arc<Metrics>) {
        let mut attempts = self.attempts();
        let mut unsaved: Option<Vec<u8>> = None;
        let mut save_failures = 0;
        loop {
            let Some(strong) = certificates.upgrade() else {
                return;
            };
            let now = now();
            let start = next_attempt(
                strong.current().as_deref(),
                &self.acme.identifiers,
                &attempts,
                now,
            );
            if start > now {
                if strong.current().is_none() {
                    eprintln!(
                        "tls: no certificate to serve yet; the next order for {} is at {}",
                        self.names(),
                        timestamp(start)
                    );
                }
                drop(strong);
                let mut wait = Duration::from_secs((start - now) as u64).min(RECHECK);
                if let Some(kept) = unsaved.take() {
                    match self.save(&kept) {
                        Ok(()) => save_failures = 0,
                        Err(e) => {
                            save_failures += 1;
                            metrics.certificate_failed();
                            wait = wait.min(jittered(retry_after(save_failures)));
                            eprintln!(
                                "tls: serving a certificate that is not saved yet, saving again in {} s: {e}",
                                wait.as_secs()
                            );
                            unsaved = Some(kept);
                        }
                    }
                }
                tokio::time::sleep(wait).await;
                continue;
            }
            attempts.failures = attempts.failures.saturating_add(1);
            attempts.retry_at =
                now.saturating_add(seconds(jittered(retry_after(attempts.failures))));
            if let Err(e) = self.keep_attempts(&attempts) {
                metrics.certificate_failed();
                eprintln!(
                    "tls: not contacting {} until the attempt is recorded, trying again at {}: {e}",
                    self.acme.directory,
                    timestamp(attempts.retry_at)
                );
                continue;
            }
            match self.renew(&strong).await {
                Ok(Issued { served, kept }) => {
                    eprintln!(
                        "tls: obtained a certificate for {} from {}, valid until {}",
                        self.names(),
                        self.acme.directory,
                        timestamp(served.not_after)
                    );
                    strong.serve(served, Some(&metrics));
                    attempts = Attempts {
                        issued_at: self::now(),
                        issued_for: names(&self.acme.identifiers),
                        ..Attempts::default()
                    };
                    if let Err(e) = self.keep_attempts(&attempts) {
                        eprintln!("tls: {e}");
                    }
                    unsaved = Some(kept);
                }
                Err(e) => {
                    metrics.certificate_failed();
                    if let Some(at) = ca_retry_at(&e) {
                        attempts.retry_at = attempts.retry_at.max(at);
                        if let Err(e) = self.keep_attempts(&attempts) {
                            eprintln!("tls: {e}");
                        }
                    }
                    eprintln!(
                        "tls: could not obtain a certificate for {} from {}, trying again at {}: {e}",
                        self.names(),
                        self.acme.directory,
                        timestamp(attempts.retry_at)
                    );
                }
            }
        }
    }

    fn names(&self) -> String {
        self.acme
            .identifiers
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn builder(&self) -> Result<AccountBuilder, String> {
        match &self.ca_root {
            Some(root) => Account::builder_with_root(root),
            None => Account::builder(),
        }
        .map_err(|e| e.to_string())
    }

    async fn account(&self) -> Result<Account, String> {
        let path = self.dir().join("account.json");
        let directory = self.acme.directory.to_string();
        match std::fs::read(&path) {
            Ok(text) => {
                let kept: KeptAccount = serde_json::from_slice(&text).map_err(|e| {
                    format!(
                        "{}: {e}; move the file aside to register a new account",
                        path.display()
                    )
                })?;
                if kept.directory == directory {
                    return self
                        .builder()?
                        .from_credentials(kept.credentials)
                        .await
                        .map_err(|e| e.to_string());
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(format!("{}: {e}", path.display())),
        }
        let (account, credentials) = self
            .builder()?
            .create(
                &NewAccount {
                    contact: &[],
                    terms_of_service_agreed: true,
                    only_return_existing: false,
                },
                directory.clone(),
                None,
            )
            .await
            .map_err(|e| e.to_string())?;
        let text = serde_json::to_vec(&KeptAccount {
            directory,
            credentials,
        })
        .map_err(|e| e.to_string())?;
        write_private(&path, &text)?;
        Ok(account)
    }

    async fn renew(&self, certificates: &Certificates) -> Result<Issued, String> {
        let account = self.account().await?;
        let identifiers: Vec<Identifier> = self
            .acme
            .identifiers
            .iter()
            .map(|id| match id {
                AcmeIdentifier::Dns(name) => Identifier::Dns(name.clone()),
                AcmeIdentifier::Ip(ip) => Identifier::Ip(*ip),
            })
            .collect();
        let mut new = NewOrder::new(&identifiers);
        let any_ip = identifiers.iter().any(|id| matches!(id, Identifier::Ip(_)));
        if any_ip && account.profiles().any(|p| p.name == SHORT_LIVED) {
            new = new.profile(SHORT_LIVED);
        }
        let mut order = account.new_order(&new).await.map_err(|e| e.to_string())?;
        let mut pending = Pending {
            certificates,
            names: Vec::new(),
        };
        {
            let mut authorizations = order.authorizations();
            while let Some(authorization) = authorizations.next().await {
                let mut authorization = authorization.map_err(|e| e.to_string())?;
                match authorization.status {
                    AuthorizationStatus::Pending => {}
                    AuthorizationStatus::Valid => continue,
                    status => return Err(format!("authorization is {status:?}")),
                }
                let mut challenge = authorization
                    .challenge(ChallengeType::TlsAlpn01)
                    .ok_or("the certificate authority offered no TLS-ALPN-01 challenge")?;
                let identifier = challenge.identifier().identifier.clone();
                let (name, key) = challenge_certificate(
                    &identifier,
                    challenge.key_authorization().digest().as_ref(),
                )?;
                pending.add(name, key);
                challenge.set_ready().await.map_err(|e| e.to_string())?;
            }
        }
        let status = order
            .poll_ready(&VALIDATION)
            .await
            .map_err(|e| e.to_string())?;
        drop(pending);
        if status != OrderStatus::Ready {
            let mut problems: Vec<String> = order
                .state()
                .error
                .iter()
                .map(ToString::to_string)
                .collect();
            let mut authorizations = order.authorizations();
            while let Some(Ok(mut authorization)) = authorizations.next().await {
                if let Ok(state) = authorization.refresh().await {
                    problems.extend(
                        state
                            .challenges
                            .iter()
                            .filter_map(|c| c.error.as_ref().map(ToString::to_string)),
                    );
                }
            }
            return Err(format!("order is {status:?}: {}", problems.join("; ")));
        }
        let key = order.finalize().await.map_err(|e| e.to_string())?;
        let chain = order
            .poll_certificate(&VALIDATION)
            .await
            .map_err(|e| e.to_string())?;
        let served = served(chain.as_bytes(), key.as_bytes())?;
        let kept = serde_json::to_vec(&KeptCertificate {
            directory: self.acme.directory.to_string(),
            chain,
            private_key: key,
        })
        .map_err(|e| e.to_string())?;
        Ok(Issued { served, kept })
    }
}

struct Pending<'a> {
    certificates: &'a Certificates,
    names: Vec<String>,
}

impl Pending<'_> {
    fn add(&mut self, name: String, key: Arc<CertifiedKey>) {
        self.certificates
            .challenges
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.clone(), key);
        self.names.push(name);
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut challenges = self
            .certificates
            .challenges
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        for name in &self.names {
            challenges.remove(name);
        }
    }
}

fn challenge_certificate(
    identifier: &Identifier,
    digest: &[u8],
) -> Result<(String, Arc<CertifiedKey>), String> {
    let (name, san) = match identifier {
        Identifier::Dns(name) => (
            name.to_ascii_lowercase(),
            rcgen::SanType::DnsName(name.clone().try_into().map_err(|e| format!("{e}"))?),
        ),
        Identifier::Ip(ip) => (reverse_name(*ip), rcgen::SanType::IpAddress(*ip)),
        other => return Err(format!("cannot validate {other:?} with TLS-ALPN-01")),
    };
    let mut params = rcgen::CertificateParams::default();
    params.subject_alt_names = vec![san];
    params.custom_extensions = vec![rcgen::CustomExtension::new_acme_identifier(digest)];
    let key = rcgen::KeyPair::generate().map_err(|e| e.to_string())?;
    let cert = params.self_signed(&key).map_err(|e| e.to_string())?;
    let signing = rustls::crypto::aws_lc_rs::default_provider()
        .key_provider
        .load_private_key(PrivateKeyDer::try_from(key.serialize_der()).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    Ok((
        name,
        Arc::new(CertifiedKey::new(vec![cert.der().clone()], signing)),
    ))
}

fn reverse_name(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, d] = v4.octets();
            format!("{d}.{c}.{b}.{a}.in-addr.arpa")
        }
        IpAddr::V6(v6) => {
            let mut name = String::new();
            for byte in v6.octets().iter().rev() {
                name.push_str(&format!("{:x}.{:x}.", byte & 0xf, byte >> 4));
            }
            name + "ip6.arpa"
        }
    }
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write as _;
    let error = |e: std::io::Error| format!("{}: {e}", path.display());
    let partial = path.with_extension("partial");
    match std::fs::remove_file(&partial) {
        Err(e) if e.kind() != ErrorKind::NotFound => {
            return Err(format!("{}: {e}", partial.display()));
        }
        _ => {}
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&partial).map_err(error)?;
    file.write_all(bytes).map_err(error)?;
    file.sync_all().map_err(error)?;
    drop(file);
    std::fs::rename(&partial, path).map_err(error)?;
    if let Some(parent) = path.parent() {
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(error)?;
    }
    Ok(())
}

#[cfg(test)]
mod audit;

#[cfg(test)]
mod rename_restart;

#[cfg(test)]
mod rereview;

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::pki_types::{ServerName, UnixTime};
    use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::TlsConnector;
    use tokio_rustls::client::TlsStream as ClientStream;

    use super::*;

    fn self_signed(name: &str) -> (String, String, CertificateDer<'static>) {
        let certified = rcgen::generate_simple_self_signed(vec![name.into()]).unwrap();
        (
            certified.cert.pem(),
            certified.signing_key.serialize_pem(),
            certified.cert.der().clone(),
        )
    }

    async fn serve(tls: Arc<Tls>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        serve_on(listener, tls)
    }

    fn serve_on(listener: TcpListener, tls: Arc<Tls>) -> SocketAddr {
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let tls = tls.clone();
                tokio::spawn(async move {
                    if let Some(stream) = tls.accept(stream).await {
                        let (mut read, mut write) = tokio::io::split(stream);
                        let _ = tokio::io::copy(&mut read, &mut write).await;
                    }
                });
            }
        });
        addr
    }

    fn client(roots: &[&CertificateDer<'static>], alpn: &[&[u8]]) -> TlsConnector {
        let mut store = RootCertStore::empty();
        for root in roots {
            store.add((*root).clone()).unwrap();
        }
        let mut config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(store)
        .with_no_client_auth();
        config.resumption = rustls::client::Resumption::disabled();
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        TlsConnector::from(Arc::new(config))
    }

    async fn connect(
        connector: &TlsConnector,
        addr: SocketAddr,
        name: &str,
    ) -> std::io::Result<ClientStream<TcpStream>> {
        connector
            .connect(
                ServerName::try_from(name.to_owned()).unwrap(),
                TcpStream::connect(addr).await?,
            )
            .await
    }

    fn leaf(stream: &ClientStream<TcpStream>) -> CertificateDer<'static> {
        stream.get_ref().1.peer_certificates().unwrap()[0].clone()
    }

    async fn echoes(stream: &mut ClientStream<TcpStream>) {
        stream.write_all(b"ping").await.unwrap();
        let mut answer = [0; 4];
        stream.read_exact(&mut answer).await.unwrap();
        assert_eq!(&answer, b"ping");
    }

    fn acme(state: &Path, directory: &str, identifiers: Vec<AcmeIdentifier>) -> config::Tls {
        config::Tls::Acme(Acme {
            identifiers,
            state: state.to_owned(),
            directory: directory.parse().unwrap(),
        })
    }

    #[tokio::test]
    async fn changed_certificate_files_replace_the_served_certificate_and_broken_ones_do_not() {
        let dir = tempfile::tempdir().unwrap();
        let (cert_path, key_path) = (dir.path().join("door.pem"), dir.path().join("door.key"));
        let (first_pem, first_key, first) = self_signed("localhost");
        let (second_pem, second_key, second) = self_signed("localhost");
        std::fs::write(&cert_path, &first_pem).unwrap();
        std::fs::write(&key_path, &first_key).unwrap();
        let tls = Arc::new(
            Tls::new(&config::Tls::Files(config::CertificateFiles {
                certificate: cert_path.clone(),
                private_key: key_path.clone(),
            }))
            .unwrap(),
        );
        let addr = serve(tls.clone()).await;
        let connector = client(&[&first, &second], &[]);
        let mut open = connect(&connector, addr, "localhost").await.unwrap();
        assert_eq!(leaf(&open), first);

        let metrics = Metrics::default();
        metrics.serves_tls();
        let mut last = Some((first_pem.into_bytes(), first_key.into_bytes()));
        std::fs::write(&cert_path, &second_pem).unwrap();
        std::fs::write(&key_path, &second_key).unwrap();
        reload(
            &tls.certificates,
            &cert_path,
            &key_path,
            &mut last,
            &metrics,
        );
        let renewed = connect(&connector, addr, "localhost").await.unwrap();
        assert_eq!(leaf(&renewed), second);
        echoes(&mut open).await;

        let (third_pem, _, _) = self_signed("localhost");
        std::fs::write(&cert_path, &third_pem).unwrap();
        reload(
            &tls.certificates,
            &cert_path,
            &key_path,
            &mut last,
            &metrics,
        );
        let kept = connect(&connector, addr, "localhost").await.unwrap();
        assert_eq!(leaf(&kept), second);
        assert!(
            metrics
                .render(None)
                .contains("superheavy_tls_certificate_failures_total 1"),
            "{}",
            metrics.render(None)
        );
    }

    #[test]
    fn unreadable_certificate_files_stop_the_front_door_from_starting() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, _, _) = self_signed("localhost");
        let (_, other_key, _) = self_signed("localhost");
        std::fs::write(dir.path().join("door.pem"), cert).unwrap();
        std::fs::write(dir.path().join("door.key"), other_key).unwrap();
        let files = config::Tls::Files(config::CertificateFiles {
            certificate: dir.path().join("door.pem"),
            private_key: dir.path().join("door.key"),
        });
        assert!(Tls::new(&files).is_err());
        let missing = config::Tls::Files(config::CertificateFiles {
            certificate: dir.path().join("absent.pem"),
            private_key: dir.path().join("door.key"),
        });
        assert!(Tls::new(&missing).is_err());
    }

    #[derive(Debug)]
    struct AnyCertificate;

    impl ServerCertVerifier for AnyCertificate {
        fn verify_server_cert(
            &self,
            _: &CertificateDer<'_>,
            _: &[CertificateDer<'_>],
            _: &ServerName<'_>,
            _: &[u8],
            _: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            rustls::crypto::aws_lc_rs::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    fn validator() -> TlsConnector {
        let mut config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate))
        .with_no_client_auth();
        config.alpn_protocols = vec![ACME_TLS_ALPN.to_vec()];
        TlsConnector::from(Arc::new(config))
    }

    const ACME_IDENTIFIER_OID: &str = "1.3.6.1.5.5.7.1.31";

    #[tokio::test]
    async fn a_validation_handshake_gets_the_pending_challenge_certificate_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let ip: IpAddr = "127.0.0.1".parse().unwrap();
        let tls = Arc::new(
            Tls::new(&acme(
                dir.path(),
                "https://ca.example/directory",
                vec![AcmeIdentifier::Ip(ip)],
            ))
            .unwrap(),
        );
        let addr = serve(tls.clone()).await;
        let digest = [7u8; 32];
        let reverse = "1.0.0.127.in-addr.arpa";

        assert!(connect(&validator(), addr, reverse).await.is_err());
        let (_, _, unrelated) = self_signed("localhost");
        let driver = client(&[&unrelated], &[b"http/1.1"]);
        assert!(connect(&driver, addr, "localhost").await.is_err());

        let mut pending = Pending {
            certificates: &tls.certificates,
            names: Vec::new(),
        };
        let (name, key) = challenge_certificate(&Identifier::Ip(ip), &digest).unwrap();
        assert_eq!(name, reverse);
        pending.add(name, key);

        let answered = connect(&validator(), addr, reverse).await.unwrap();
        assert_eq!(answered.get_ref().1.alpn_protocol(), Some(ACME_TLS_ALPN));
        let der = leaf(&answered);
        let (_, cert) = x509_parser::parse_x509_certificate(&der).unwrap();
        let extension = cert
            .extensions()
            .iter()
            .find(|e| e.oid.to_id_string() == ACME_IDENTIFIER_OID)
            .expect("an acmeIdentifier extension");
        assert!(extension.critical);
        let mut expected = vec![0x04, 0x20];
        expected.extend_from_slice(&digest);
        assert_eq!(extension.value, expected.as_slice());
        let san = cert.subject_alternative_name().unwrap().unwrap();
        assert_eq!(
            san.value.general_names,
            vec![x509_parser::extensions::GeneralName::IPAddress(&[
                127, 0, 0, 1
            ])]
        );
        assert!(connect(&driver, addr, "localhost").await.is_err());

        drop(pending);
        assert!(connect(&validator(), addr, reverse).await.is_err());
    }

    #[test]
    fn reverse_names_follow_rfc_3596_and_rfc_1035() {
        assert_eq!(
            reverse_name("192.0.2.1".parse().unwrap()),
            "1.2.0.192.in-addr.arpa"
        );
        assert_eq!(
            reverse_name("4321:0:1:2:3:4:567:89ab".parse().unwrap()),
            "b.a.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa"
        );
    }

    fn served_for(not_before: i64, not_after: i64, covers: &[AcmeIdentifier]) -> Served {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        Served {
            key: Arc::new(
                CertifiedKey::from_der(
                    vec![certified.cert.der().clone()],
                    PrivateKeyDer::try_from(certified.signing_key.serialize_der()).unwrap(),
                    &rustls::crypto::aws_lc_rs::default_provider(),
                )
                .unwrap(),
            ),
            not_before,
            not_after,
            covers: covers.iter().cloned().collect(),
        }
    }

    #[test]
    fn renewal_is_due_with_a_third_of_the_lifetime_left_or_at_once_for_other_names() {
        let ip = AcmeIdentifier::Ip("203.0.113.7".parse().unwrap());
        let dns = AcmeIdentifier::Dns("myorg-myaccount.snowflake.example.com".into());
        let hours = |h: i64| h * 3600;
        let short = served_for(0, hours(160), std::slice::from_ref(&ip));
        assert_eq!(
            renew_at(Some(&short), std::slice::from_ref(&ip)),
            hours(160) - hours(160) / 3
        );
        let ninety_days = served_for(0, hours(24 * 90), std::slice::from_ref(&dns));
        assert_eq!(
            renew_at(Some(&ninety_days), std::slice::from_ref(&dns)),
            hours(24 * 60)
        );
        assert_eq!(renew_at(Some(&short), std::slice::from_ref(&dns)), i64::MIN);
        assert_eq!(renew_at(Some(&short), &[dns, ip.clone()]), i64::MIN);
        assert_eq!(renew_at(None, &[ip]), i64::MIN);
    }

    #[test]
    fn retries_back_off_from_five_minutes_to_four_hours() {
        let minutes: Vec<u64> = (1..=8).map(|n| retry_after(n).as_secs() / 60).collect();
        assert_eq!(minutes, [5, 10, 20, 40, 80, 160, 240, 240]);
        assert_eq!(retry_after(u32::MAX).as_secs(), 4 * 3600);
    }

    #[test]
    fn each_certificate_authority_keeps_its_own_account_and_certificate() {
        let renewer = |url: &str| Renewer {
            acme: match acme(Path::new("/state"), url, vec![]) {
                config::Tls::Acme(acme) => acme,
                config::Tls::Files(_) => unreachable!(),
            },
            ca_root: None,
        };
        assert_eq!(
            renewer(config::LETS_ENCRYPT).dir(),
            Path::new("/state/acme-v02.api.letsencrypt.org-5e76d31517ec")
        );
        assert_eq!(
            renewer("https://acme-staging-v02.api.letsencrypt.org/directory").dir(),
            Path::new("/state/acme-staging-v02.api.letsencrypt.org-67f275065231")
        );
        assert_eq!(
            renewer("https://127.0.0.1:14000/dir").dir(),
            Path::new("/state/127.0.0.1_14000-6d8ba56d5d58")
        );
        assert_eq!(
            renewer("https://127.0.0.1:14000/other").dir(),
            Path::new("/state/127.0.0.1_14000-57984e191ab6")
        );
    }

    struct Pebble {
        child: std::process::Child,
        directory: String,
        management: SocketAddr,
        tls_root: PathBuf,
    }

    impl Drop for Pebble {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    const SHORT_LIVED_SECONDS: i64 = 160 * 3600;

    async fn pebble(dir: &Path, validation_port: u16) -> Pebble {
        let certified =
            rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
                .unwrap();
        let tls_root = dir.join("pebble.pem");
        std::fs::write(&tls_root, certified.cert.pem()).unwrap();
        std::fs::write(
            dir.join("pebble.key"),
            certified.signing_key.serialize_pem(),
        )
        .unwrap();
        let (listen, management) = (free_port(), free_port());
        let config = serde_json::json!({"pebble": {
            "listenAddress": format!("127.0.0.1:{listen}"),
            "managementListenAddress": format!("127.0.0.1:{management}"),
            "certificate": tls_root,
            "privateKey": dir.join("pebble.key"),
            "httpPort": free_port(),
            "tlsPort": validation_port,
            "ocspResponderURL": "",
            "externalAccountBindingRequired": false,
            "profiles": {
                "default": {"description": "ninety days", "validityPeriod": 7_776_000},
                "shortlived": {"description": "160 hours", "validityPeriod": SHORT_LIVED_SECONDS},
            },
        }});
        std::fs::write(dir.join("pebble.json"), config.to_string()).unwrap();
        let binary = std::env::var_os("PEBBLE").unwrap_or_else(|| "pebble".into());
        let child = std::process::Command::new(binary)
            .arg("-config")
            .arg(dir.join("pebble.json"))
            .env("PEBBLE_VA_NOSLEEP", "1")
            .env("PEBBLE_WFE_NONCEREJECT", "0")
            .env("PEBBLE_AUTHZREUSE", "0")
            .stdout(std::process::Stdio::null())
            .spawn()
            .expect("Pebble on PATH or in $PEBBLE");
        for _ in 0..100 {
            if TcpStream::connect(("127.0.0.1", listen)).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Pebble {
            child,
            directory: format!("https://127.0.0.1:{listen}/dir"),
            management: SocketAddr::from(([127, 0, 0, 1], management)),
            tls_root,
        }
    }

    async fn pebble_root(pebble: &Pebble) -> CertificateDer<'static> {
        let http = reqwest::Client::builder()
            .add_root_certificate(
                reqwest::Certificate::from_pem(&std::fs::read(&pebble.tls_root).unwrap()).unwrap(),
            )
            .build()
            .unwrap();
        let pem = http
            .get(format!("https://{}/roots/0", pebble.management))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        CertificateDer::from_pem_slice(&pem).unwrap()
    }

    fn serial(der: &CertificateDer<'_>) -> Vec<u8> {
        x509_parser::parse_x509_certificate(der)
            .unwrap()
            .1
            .raw_serial()
            .to_vec()
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs Pebble, Let's Encrypt's test ACME server, on PATH or in $PEBBLE; CI runs it in the drivers job"]
    async fn the_front_door_obtains_renews_and_keeps_an_acme_certificate_over_tls_alpn() {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("[::]:0").await.unwrap();
        let pebble = pebble(dir.path(), listener.local_addr().unwrap().port()).await;
        let identifiers = vec![
            AcmeIdentifier::Dns("localtest.me".into()),
            AcmeIdentifier::Ip("127.0.0.1".parse().unwrap()),
        ];
        let state = dir.path().join("acme");
        let config = acme(&state, &pebble.directory, identifiers.clone());
        let mut tls = Tls::new(&config).unwrap();
        let Source::Acme(renewer) = &mut tls.source else {
            unreachable!()
        };
        renewer.ca_root = Some(pebble.tls_root.clone());
        let renewer = renewer.clone();
        let tls = Arc::new(tls);
        let addr = serve_on(listener, tls.clone());
        let metrics = Arc::new(Metrics::default());
        tls.maintain(metrics.clone());

        let mut obtained = None;
        for _ in 0..600 {
            obtained = tls.certificates.current();
            if obtained.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let obtained = obtained.expect("a certificate within a minute");
        assert_eq!(
            obtained.not_after - obtained.not_before,
            SHORT_LIVED_SECONDS - 1
        );
        assert_eq!(
            obtained.covers.iter().cloned().collect::<Vec<_>>(),
            identifiers
        );

        let root = pebble_root(&pebble).await;
        let driver = client(&[&root], &[b"http/1.1"]);
        let mut open = connect(&driver, addr, "127.0.0.1").await.unwrap();
        let first = leaf(&open);
        let by_name = connect(&driver, addr, "localtest.me").await.unwrap();
        assert_eq!(leaf(&by_name), first);
        assert!(
            metrics
                .render(None)
                .contains("superheavy_tls_certificate_expiry_timestamp_seconds")
        );

        let account = std::fs::read(renewer.dir().join("account.json")).unwrap();
        let Issued {
            served: renewed,
            kept,
        } = renewer.renew(&tls.certificates).await.unwrap();
        renewer.save(&kept).unwrap();
        tls.certificates.serve(renewed, Some(&metrics));
        let after = connect(&driver, addr, "127.0.0.1").await.unwrap();
        assert_ne!(serial(&leaf(&after)), serial(&first));
        echoes(&mut open).await;
        assert_eq!(
            std::fs::read(renewer.dir().join("account.json")).unwrap(),
            account
        );

        let restarted = Tls::new(&config).unwrap();
        let kept = restarted
            .certificates
            .current()
            .expect("the kept certificate");
        assert_eq!(kept.key.cert[0], leaf(&after));
    }

    fn any_server(alpn: &[&[u8]]) -> TlsConnector {
        let mut config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate))
        .with_no_client_auth();
        config.resumption = rustls::client::Resumption::disabled();
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        TlsConnector::from(Arc::new(config))
    }

    #[tokio::test]
    async fn a_client_naming_a_server_the_certificate_does_not_cover_gets_no_handshake() {
        let dir = tempfile::tempdir().unwrap();
        let certified = rcgen::generate_simple_self_signed(vec![
            "db.example.com".into(),
            "*.sales.example.com".into(),
        ])
        .unwrap();
        let certificate = dir.path().join("cert.pem");
        let private_key = dir.path().join("key.pem");
        std::fs::write(&certificate, certified.cert.pem()).unwrap();
        std::fs::write(&private_key, certified.signing_key.serialize_pem()).unwrap();
        let tls = Arc::new(
            Tls::new(&config::Tls::Files(config::CertificateFiles {
                certificate,
                private_key,
            }))
            .unwrap(),
        );
        let addr = serve(tls).await;
        let any = any_server(&[]);
        for name in [
            "db.example.com",
            "DB.example.com.",
            "east.sales.example.com",
        ] {
            let mut stream = connect(&any, addr, name).await.unwrap();
            echoes(&mut stream).await;
        }
        for name in [
            "other.example.com",
            "example.com",
            "sales.example.com",
            "a.east.sales.example.com",
        ] {
            assert!(
                connect(&any, addr, name).await.is_err(),
                "{name} got a handshake"
            );
        }
        let mut by_address = connect(&any, addr, "127.0.0.1").await.unwrap();
        echoes(&mut by_address).await;
    }

    #[tokio::test]
    async fn a_server_name_outside_the_acme_names_places_no_order() {
        let dir = tempfile::tempdir().unwrap();
        let ca = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = acme(
            dir.path(),
            &format!("https://{}/directory", ca.local_addr().unwrap()),
            vec![AcmeIdentifier::Dns("db.example.com".into())],
        );
        let config::Tls::Acme(settings) = &config else {
            unreachable!()
        };
        let renewer = Renewer {
            acme: settings.clone(),
            ca_root: None,
        };
        renewer.prepare().unwrap();
        let certified = rcgen::generate_simple_self_signed(vec!["db.example.com".into()]).unwrap();
        renewer
            .save(
                &serde_json::to_vec(&KeptCertificate {
                    directory: settings.directory.to_string(),
                    chain: certified.cert.pem(),
                    private_key: certified.signing_key.serialize_pem(),
                })
                .unwrap(),
            )
            .unwrap();
        renewer
            .keep_attempts(&Attempts {
                issued_at: now(),
                ..Attempts::default()
            })
            .unwrap();
        let tls = Arc::new(Tls::new(&config).unwrap());
        tls.maintain(Arc::new(Metrics::default()));
        let addr = serve(tls).await;
        let any = any_server(&[b"http/1.1"]);
        for name in ["unlisted.example.com", "evil.example"] {
            assert!(
                connect(&any, addr, name).await.is_err(),
                "{name} got a handshake"
            );
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(500), ca.accept())
                .await
                .is_err(),
            "an unlisted server name reached the certificate authority"
        );
        let mut listed = connect(&any, addr, "db.example.com").await.unwrap();
        echoes(&mut listed).await;
    }

    #[tokio::test]
    async fn a_refused_peer_is_answered_only_for_a_pending_validation() {
        let dir = tempfile::tempdir().unwrap();
        let ip: IpAddr = "127.0.0.1".parse().unwrap();
        let tls = Arc::new(
            Tls::new(&acme(
                dir.path(),
                "https://ca.example/directory",
                vec![AcmeIdentifier::Ip(ip)],
            ))
            .unwrap(),
        );
        let (chain, key, _) = self_signed("localhost");
        tls.certificates
            .serve(served(chain.as_bytes(), key.as_bytes()).unwrap(), None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let validating = tls.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let tls = validating.clone();
                tokio::spawn(async move { tls.validate(stream).await });
            }
        });
        let reverse = "1.0.0.127.in-addr.arpa";
        assert!(connect(&validator(), addr, reverse).await.is_err());
        let mut pending = Pending {
            certificates: &tls.certificates,
            names: Vec::new(),
        };
        let (name, key) = challenge_certificate(&Identifier::Ip(ip), &[7u8; 32]).unwrap();
        pending.add(name, key);
        let answered = connect(&validator(), addr, reverse).await.unwrap();
        assert_eq!(answered.get_ref().1.alpn_protocol(), Some(ACME_TLS_ALPN));
        for alpn in [
            &[][..],
            &[&b"http/1.1"[..]][..],
            &[ACME_TLS_ALPN, b"http/1.1"][..],
        ] {
            assert!(connect(&any_server(alpn), addr, "localhost").await.is_err());
            assert!(connect(&any_server(alpn), addr, reverse).await.is_err());
        }
    }

    #[test]
    fn a_rate_limit_names_when_to_try_again() {
        let error = "API error: too many certificates (5) already issued for this exact set of \
                     identifiers in the last 168h0m0s, retry after 2026-12-07 05:30:00 UTC: see \
                     https://letsencrypt.org/docs/rate-limits/ (urn:ietf:params:acme:error:rateLimited)";
        assert_eq!(ca_retry_at(error), Some(1_796_621_400));
        assert_eq!(ca_retry_at("connection refused"), None);
        assert_eq!(ca_retry_at("retry after 2026-12-07 05:30:00 KST"), None);
    }

    #[test]
    fn the_next_attempt_waits_for_backoff_and_a_day_after_an_issue() {
        let dns = AcmeIdentifier::Dns("db.example.com".into());
        let now = 1_000_000_000;
        let hours = |h: i64| h * 3600;
        let due_on_arrival = served_for(now - hours(2), now - hours(1), std::slice::from_ref(&dns));
        let just_issued = Attempts {
            issued_at: now,
            issued_for: vec![dns.to_string()],
            ..Attempts::default()
        };
        assert_eq!(
            next_attempt(
                Some(&due_on_arrival),
                std::slice::from_ref(&dns),
                &just_issued,
                now
            ),
            now + hours(24)
        );
        let other = AcmeIdentifier::Dns("other.example.com".into());
        assert_eq!(
            next_attempt(Some(&due_on_arrival), &[other], &just_issued, now),
            0
        );
        assert_eq!(
            next_attempt(
                None,
                &[AcmeIdentifier::Dns("renamed.example.com".into())],
                &just_issued,
                now
            ),
            0
        );
        let backing_off = Attempts {
            failures: 3,
            retry_at: now + hours(1),
            ..Attempts::default()
        };
        assert_eq!(
            next_attempt(None, std::slice::from_ref(&dns), &backing_off, now),
            now + hours(1)
        );
        let clock_went_back = Attempts {
            retry_at: now + hours(24 * 30),
            ..backing_off
        };
        assert_eq!(
            next_attempt(None, std::slice::from_ref(&dns), &clock_went_back, now),
            now + hours(4)
        );
        assert_eq!(
            next_attempt(None, std::slice::from_ref(&dns), &just_issued, now),
            now + hours(24)
        );
        assert_eq!(next_attempt(None, &[dns], &Attempts::default(), now), 0);
    }

    #[test]
    fn retries_are_spread_over_the_second_half_of_each_delay() {
        let delay = Duration::from_secs(600);
        let spread: Vec<Duration> = (0..200).map(|_| jittered(delay)).collect();
        assert!(spread.iter().all(|d| *d >= delay / 2 && *d <= delay));
        assert!(spread.iter().any(|d| *d != spread[0]));
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs Pebble, Let's Encrypt's test ACME server, on PATH or in $PEBBLE; CI runs it in the drivers job"]
    async fn an_issued_certificate_that_cannot_be_saved_is_served_and_not_ordered_again() {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("[::]:0").await.unwrap();
        let pebble = pebble(dir.path(), listener.local_addr().unwrap().port()).await;
        let state = dir.path().join("acme");
        let config = acme(
            &state,
            &pebble.directory,
            vec![AcmeIdentifier::Dns("localtest.me".into())],
        );
        let mut tls = Tls::new(&config).unwrap();
        let Source::Acme(renewer) = &mut tls.source else {
            unreachable!()
        };
        renewer.ca_root = Some(pebble.tls_root.clone());
        let renewer = renewer.clone();
        std::fs::create_dir_all(renewer.dir().join("certificate.json").join("blocker")).unwrap();
        let tls = Arc::new(tls);
        let addr = serve_on(listener, tls.clone());
        let metrics = Arc::new(Metrics::default());
        tls.maintain(metrics.clone());
        let mut obtained = None;
        for _ in 0..600 {
            obtained = tls.certificates.current();
            if obtained.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let obtained = obtained.expect("an unsaved certificate is still served");
        let root = pebble_root(&pebble).await;
        let driver = client(&[&root], &[b"http/1.1"]);
        let mut stream = connect(&driver, addr, "localtest.me").await.unwrap();
        echoes(&mut stream).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            metrics
                .render(None)
                .contains("superheavy_tls_certificate_failures_total 1")
        );
        assert_eq!(
            tls.certificates.current().unwrap().key.cert[0],
            obtained.key.cert[0]
        );
        let attempts = renewer.attempts();
        assert_eq!((attempts.failures, attempts.retry_at), (0, 0));
        assert!(attempts.issued_at > 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs Pebble, Let's Encrypt's test ACME server, on PATH or in $PEBBLE; CI runs it in the drivers job"]
    async fn a_renewal_that_cannot_be_saved_keeps_the_kept_pair() {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("[::]:0").await.unwrap();
        let pebble = pebble(dir.path(), listener.local_addr().unwrap().port()).await;
        let state = dir.path().join("acme");
        let config = acme(
            &state,
            &pebble.directory,
            vec![AcmeIdentifier::Dns("localtest.me".into())],
        );
        let mut tls = Tls::new(&config).unwrap();
        let Source::Acme(renewer) = &mut tls.source else {
            unreachable!()
        };
        renewer.ca_root = Some(pebble.tls_root.clone());
        let renewer = renewer.clone();
        let tls = Arc::new(tls);
        let _addr = serve_on(listener, tls.clone());
        let first = renewer.renew(&tls.certificates).await.unwrap();
        renewer.save(&first.kept).unwrap();
        let first_leaf = first.served.key.cert[0].clone();
        std::fs::create_dir_all(renewer.dir().join("certificate.partial").join("blocker")).unwrap();
        let second = renewer.renew(&tls.certificates).await.unwrap();
        assert_ne!(second.served.key.cert[0], first_leaf);
        assert!(renewer.save(&second.kept).is_err());
        let restarted = Tls::new(&config).unwrap();
        assert_eq!(
            restarted
                .certificates
                .current()
                .expect("the kept pair")
                .key
                .cert[0],
            first_leaf
        );
    }

    async fn pebble_with(dir: &Path, validation_port: u16, validity: i64) -> Pebble {
        let p = pebble(dir, validation_port).await;
        drop(p);
        let mut config: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("pebble.json")).unwrap()).unwrap();
        config["pebble"]["profiles"]["default"]["validityPeriod"] = validity.into();
        config["pebble"]["profiles"]["shortlived"]["validityPeriod"] = validity.into();
        std::fs::write(dir.join("pebble.json"), config.to_string()).unwrap();
        let listen: SocketAddr = config["pebble"]["listenAddress"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let management: SocketAddr = config["pebble"]["managementListenAddress"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let binary = std::env::var_os("PEBBLE").unwrap_or_else(|| "pebble".into());
        let child = std::process::Command::new(binary)
            .arg("-config")
            .arg(dir.join("pebble.json"))
            .env("PEBBLE_VA_NOSLEEP", "1")
            .env("PEBBLE_WFE_NONCEREJECT", "0")
            .env("PEBBLE_AUTHZREUSE", "0")
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        for _ in 0..100 {
            if TcpStream::connect(listen).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Pebble {
            child,
            directory: format!("https://{listen}/dir"),
            management,
            tls_root: dir.join("pebble.pem"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs Pebble, Let's Encrypt's test ACME server, on PATH or in $PEBBLE; CI runs it in the drivers job"]
    async fn a_certificate_due_on_arrival_is_not_reissued_back_to_back() {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("[::]:0").await.unwrap();
        let pebble = pebble_with(dir.path(), listener.local_addr().unwrap().port(), 3).await;
        let state = dir.path().join("acme");
        let config = acme(
            &state,
            &pebble.directory,
            vec![AcmeIdentifier::Dns("localtest.me".into())],
        );
        let mut tls = Tls::new(&config).unwrap();
        let Source::Acme(renewer) = &mut tls.source else {
            unreachable!()
        };
        renewer.ca_root = Some(pebble.tls_root.clone());
        let tls = Arc::new(tls);
        let _addr = serve_on(listener, tls.clone());
        tls.maintain(Arc::new(Metrics::default()));
        let mut serials = std::collections::BTreeSet::new();
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_secs(10) {
            if let Some(c) = tls.certificates.current() {
                serials.insert(serial(&c.key.cert[0]));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(serials.len(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs Pebble, Let's Encrypt's test ACME server, on PATH or in $PEBBLE; CI runs it in the drivers job"]
    async fn restarts_after_a_failure_place_no_order_before_the_retry_time() {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("[::]:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let pebble = pebble(dir.path(), port).await;
        let state = dir.path().join("acme");
        let config = acme(
            &state,
            &pebble.directory,
            vec![AcmeIdentifier::Dns("localtest.me".into())],
        );
        let mut first_retry = 0;
        for boot in 0..3 {
            let mut tls = Tls::new(&config).unwrap();
            let Source::Acme(renewer) = &mut tls.source else {
                unreachable!()
            };
            renewer.ca_root = Some(pebble.tls_root.clone());
            let renewer = renewer.clone();
            let tls = Arc::new(tls);
            tls.maintain(Arc::new(Metrics::default()));
            tokio::time::sleep(Duration::from_secs(3)).await;
            let a = renewer.attempts();
            if boot == 0 {
                first_retry = a.retry_at;
                assert_eq!(a.failures, 1);
            } else {
                assert_eq!(a.failures, 1, "boot {boot} placed another order");
                assert_eq!(a.retry_at, first_retry);
            }
            drop(tls);
        }
    }

    #[tokio::test]
    async fn a_certificate_without_alternative_names_answers_its_common_name() {
        let dir = tempfile::tempdir().unwrap();
        let mut params = rcgen::CertificateParams::default();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "db.internal.example");
        params.subject_alt_names = vec![];
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        let (c, k) = (dir.path().join("c.pem"), dir.path().join("k.pem"));
        std::fs::write(&c, cert.pem()).unwrap();
        std::fs::write(&k, key.serialize_pem()).unwrap();
        let tls = Arc::new(
            Tls::new(&config::Tls::Files(config::CertificateFiles {
                certificate: c,
                private_key: k,
            }))
            .unwrap(),
        );
        let addr = serve(tls).await;
        let r = connect(&any_server(&[]), addr, "db.internal.example").await;
        let mut stream = r.expect("a client naming the common name got no handshake");
        echoes(&mut stream).await;
    }
}
