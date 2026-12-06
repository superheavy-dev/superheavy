use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jsonwebtoken::jwk::{AlgorithmParameters, EllipticCurve, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde_json::{Map, Value as Json};

use crate::config::{Signing, Tenancy};

const LEEWAY_SECONDS: u64 = 5;

/// Verifies the tokens a tenant's application presents and reads the tenant they name.
pub struct Verifier {
    keys: Keys,
    validation: Validation,
    claim: String,
}

enum Keys {
    One(DecodingKey),
    Set(Vec<(Option<String>, DecodingKey)>),
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("reading {0}: {1}")]
    Read(std::path::PathBuf, std::io::Error),
    #[error("{0}: {1}")]
    Key(std::path::PathBuf, String),
}

/// A verified token: the tenant it names and the instant [`Verifier::verify`] starts refusing it
/// as expired, or `None` when that instant is past what the system clock represents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verified {
    pub tenant: String,
    pub expires: Option<SystemTime>,
}

/// Why a token was refused. The text is shown to the client.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("a token is required")]
    Missing,
    #[error("the token is expired")]
    Expired,
    #[error("the token is invalid")]
    Invalid,
    #[error("the token names no tenant")]
    NoTenant,
}

impl Verifier {
    pub fn load(tenancy: &Tenancy) -> Result<Self, Error> {
        let path = tenancy.key.as_path();
        let bytes = std::fs::read(path).map_err(|e| Error::Read(path.to_owned(), e))?;
        let algorithm = match tenancy.algorithm {
            Signing::HS256 => Algorithm::HS256,
            Signing::RS256 => Algorithm::RS256,
            Signing::ES256 => Algorithm::ES256,
        };
        let keys = keys(algorithm, &bytes).map_err(|e| Error::Key(path.to_owned(), e))?;
        let mut validation = Validation::new(algorithm);
        validation.set_required_spec_claims(&["exp"]);
        validation.validate_nbf = true;
        validation.leeway = LEEWAY_SECONDS;
        match &tenancy.issuer {
            Some(issuer) => {
                validation.set_issuer(&[issuer]);
                validation.required_spec_claims.insert("iss".into());
            }
            None => validation.iss = None,
        }
        match &tenancy.audience {
            Some(audience) => {
                validation.set_audience(&[audience]);
                validation.required_spec_claims.insert("aud".into());
            }
            None => validation.validate_aud = false,
        }
        Ok(Self {
            keys,
            validation,
            claim: tenancy.claim.clone(),
        })
    }

    /// The tenant `token` names, when its signature, algorithm, expiry, not-before, issuer
    /// and audience all verify and its tenant claim is a non-empty string or an integer.
    pub fn verify(&self, token: &str) -> Result<Verified, Refusal> {
        let token = token.trim();
        if token.is_empty() {
            return Err(Refusal::Missing);
        }
        let header = jsonwebtoken::decode_header(token).map_err(|_| Refusal::Invalid)?;
        let key = match &self.keys {
            Keys::One(key) => key,
            Keys::Set(keys) => {
                let mut matching = keys
                    .iter()
                    .filter(|(kid, _)| header.kid.is_none() || *kid == header.kid);
                match (matching.next(), matching.next()) {
                    (Some((_, key)), None) => key,
                    _ => return Err(Refusal::Invalid),
                }
            }
        };
        let claims = jsonwebtoken::decode::<Map<String, Json>>(token, key, &self.validation)
            .map_err(|e| match e.kind() {
                jsonwebtoken::errors::ErrorKind::ExpiredSignature => Refusal::Expired,
                _ => Refusal::Invalid,
            })?
            .claims;
        let tenant = match claims.get(&self.claim) {
            Some(Json::String(s)) if !s.is_empty() => s.clone(),
            Some(Json::Number(n)) if n.is_i64() || n.is_u64() => n.to_string(),
            _ => return Err(Refusal::NoTenant),
        };
        let exp = match claims.get("exp") {
            Some(Json::Number(n)) => n
                .as_u64()
                .or_else(|| n.as_f64().map(|f| f.round() as u64))
                .ok_or(Refusal::Invalid)?,
            _ => return Err(Refusal::Invalid),
        };
        let expires = exp
            .checked_add(LEEWAY_SECONDS + 1)
            .and_then(|s| UNIX_EPOCH.checked_add(Duration::from_secs(s)));
        Ok(Verified { tenant, expires })
    }
}

fn keys(algorithm: Algorithm, bytes: &[u8]) -> Result<Keys, String> {
    if algorithm == Algorithm::HS256 {
        let secret = bytes.trim_ascii_end();
        if secret.len() < 32 {
            return Err("an HS256 secret must be at least 32 bytes (RFC 7518, section 3.2)".into());
        }
        return DecodingKey::from_secret(secret)
            .map(Keys::One)
            .map_err(|e| e.to_string());
    }
    if bytes.trim_ascii_start().starts_with(b"{") {
        let set: JwkSet = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        let keys = set
            .keys
            .iter()
            .filter(|k| {
                let family = match (&k.algorithm, algorithm) {
                    (AlgorithmParameters::RSA(_), Algorithm::RS256) => true,
                    (AlgorithmParameters::EllipticCurve(ec), Algorithm::ES256) => {
                        ec.curve == EllipticCurve::P256
                    }
                    _ => false,
                };
                family
                    && k.common
                        .key_algorithm
                        .is_none_or(|a| a.to_string() == format!("{algorithm:?}"))
            })
            .map(|k| {
                DecodingKey::from_jwk(k)
                    .map(|key| (k.common.key_id.clone(), key))
                    .map_err(|e| e.to_string())
            })
            .collect::<Result<Vec<_>, _>>()?;
        if keys.is_empty() {
            return Err(format!("the JWKS holds no {algorithm:?} key"));
        }
        return Ok(Keys::Set(keys));
    }
    match algorithm {
        Algorithm::RS256 => DecodingKey::from_rsa_pem(bytes),
        _ => DecodingKey::from_ec_pem(bytes),
    }
    .map(Keys::One)
    .map_err(|e| e.to_string())
}
