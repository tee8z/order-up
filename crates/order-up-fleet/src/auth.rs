//! Fail-closed authentication and repository ACL enforcement for `order-up-fleet`.
//!
//! Every HTTP, SSE, and MCP caller resolves to a [`CallerIdentity`] carrying an
//! explicit `allowed_repos` set. Unauthenticated requests are rejected (`401`),
//! invalid tokens are rejected (`401`), and an empty `allowed_repos` set sees
//! zero records (never a wildcard).

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use serde_json::Value;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::config::{AuthPolicyConfig, JwtAuthConfig};

/// Verified caller identity attached to every authenticated request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerIdentity {
    pub subject: String,
    /// Strictly fail-closed allowlist of normalized `owner/repo` strings.
    pub allowed_repos: BTreeSet<String>,
}

impl CallerIdentity {
    pub fn allows_repo(&self, repo: &str) -> bool {
        order_up_core::digest::repo_allowed(Some(repo), Some(&self.allowed_repos))
    }
}

/// Authentication failure reason mapped cleanly to HTTP `401`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthError {
    #[error("missing bearer token")]
    MissingToken,
    #[error("invalid or expired credentials")]
    InvalidToken,
}

/// Pluggable JWT/OIDC/K8s/Buzz verifier trait so production deployments can plug
/// in JWKS or Kubernetes TokenReview without changing HTTP/SSE/MCP handlers.
pub trait TokenVerifier: Send + Sync {
    fn verify(
        &self,
        bearer_token: &str,
        now: OffsetDateTime,
    ) -> std::result::Result<CallerIdentity, AuthError>;
}

/// Constant-time SHA-256 comparison of two secrets so token checks resist timing attacks.
fn constant_time_token_eq(a: &str, b: &str) -> bool {
    let ha = Sha256::digest(a.as_bytes());
    let hb = Sha256::digest(b.as_bytes());
    let mut diff = 0u8;
    for (x, y) in ha.iter().zip(hb.iter()) {
        diff |= x ^ y;
    }
    diff == 0 && a.len() == b.len()
}

/// RFC 2104 HMAC-SHA256 using workspace `sha2::Sha256`.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let digest = Sha256::digest(key);
        key_block[..32].copy_from_slice(&digest);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    outer.finalize().into()
}

fn constant_time_bytes_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn decode_secret(raw: &str) -> Result<Vec<u8>> {
    if let Some(b64) = raw.strip_prefix("base64:") {
        STANDARD
            .decode(b64.trim())
            .map_err(|e| anyhow!("invalid base64 JWT secret: {e}"))
    } else {
        let bytes = raw.as_bytes().to_vec();
        if bytes.is_empty() {
            return Err(anyhow!("JWT secret cannot be empty"));
        }
        Ok(bytes)
    }
}

/// Built-in HS256 JWT verifier supporting `iss`, `aud`, `exp`, `nbf`, and
/// `allowed_repos` claim or server-side `subject_repos` lookup (strictly fail-closed).
#[derive(Debug, Clone)]
pub struct Hs256JwtVerifier {
    secret: Vec<u8>,
    config: JwtAuthConfig,
}

impl Hs256JwtVerifier {
    pub fn new(config: JwtAuthConfig) -> Result<Self> {
        let secret = decode_secret(&config.hs256_secret)?;
        Ok(Self { secret, config })
    }

    /// Signs a compact HS256 JWT (primarily for tests and local tooling).
    pub fn sign_hs256(secret: &[u8], claims: &Value) -> Result<String> {
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims)?);
        let signing_input = format!("{header}.{payload}");
        let sig = hmac_sha256(secret, signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(sig);
        Ok(format!("{signing_input}.{sig_b64}"))
    }
}

impl TokenVerifier for Hs256JwtVerifier {
    fn verify(
        &self,
        bearer_token: &str,
        now: OffsetDateTime,
    ) -> std::result::Result<CallerIdentity, AuthError> {
        let parts: Vec<&str> = bearer_token.split('.').collect();
        if parts.len() != 3 {
            return Err(AuthError::InvalidToken);
        }
        let header_bytes = URL_SAFE_NO_PAD
            .decode(parts[0])
            .map_err(|_| AuthError::InvalidToken)?;
        let header: Value =
            serde_json::from_slice(&header_bytes).map_err(|_| AuthError::InvalidToken)?;
        if header.get("alg").and_then(Value::as_str) != Some("HS256") {
            return Err(AuthError::InvalidToken);
        }

        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let expected_sig = hmac_sha256(&self.secret, signing_input.as_bytes());
        let provided_sig = URL_SAFE_NO_PAD
            .decode(parts[2])
            .map_err(|_| AuthError::InvalidToken)?;
        if !constant_time_bytes_eq(&expected_sig, &provided_sig) {
            return Err(AuthError::InvalidToken);
        }

        let payload_bytes = URL_SAFE_NO_PAD
            .decode(parts[1])
            .map_err(|_| AuthError::InvalidToken)?;
        let claims: Value =
            serde_json::from_slice(&payload_bytes).map_err(|_| AuthError::InvalidToken)?;

        let now_unix = now.unix_timestamp();
        let skew = self.config.clock_skew_secs as i64;

        // Require `exp` claim (fail-closed against non-expiring JWTs).
        let exp = claims
            .get("exp")
            .and_then(Value::as_i64)
            .ok_or(AuthError::InvalidToken)?;
        if now_unix > exp.saturating_add(skew) {
            return Err(AuthError::InvalidToken);
        }
        if let Some(nbf) = claims.get("nbf").and_then(Value::as_i64) {
            if now_unix.saturating_add(skew) < nbf {
                return Err(AuthError::InvalidToken);
            }
        }
        if let Some(ref expected_iss) = self.config.issuer {
            if claims.get("iss").and_then(Value::as_str) != Some(expected_iss.as_str()) {
                return Err(AuthError::InvalidToken);
            }
        }
        if let Some(ref expected_aud) = self.config.audience {
            let aud_ok = match claims.get("aud") {
                Some(Value::String(s)) => s == expected_aud,
                Some(Value::Array(arr)) => arr
                    .iter()
                    .any(|v| v.as_str() == Some(expected_aud.as_str())),
                _ => false,
            };
            if !aud_ok {
                return Err(AuthError::InvalidToken);
            }
        }

        let subject = claims
            .get("sub")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(AuthError::InvalidToken)?
            .to_owned();

        let claim_repos: Option<BTreeSet<String>> = claims
            .get(&self.config.repos_claim)
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .collect()
            });

        // If server-side `subject_repos` has an entry for `sub`, intersect when JWT also
        // carries a claim (so a token can only narrow, never widen server-side policy).
        let allowed_repos = match (self.config.subject_repos.get(&subject), claim_repos) {
            (Some(policy_set), Some(claim_set)) => policy_set
                .iter()
                .filter(|r| claim_set.iter().any(|c| c.eq_ignore_ascii_case(r.as_str())))
                .cloned()
                .collect(),
            (Some(policy_set), None) => policy_set.clone(),
            (None, Some(claim_set)) => claim_set,
            (None, None) => BTreeSet::new(), // fail-closed
        };

        Ok(CallerIdentity {
            subject,
            allowed_repos,
        })
    }
}

/// Composite authenticator checking configured static tokens and pluggable JWT verifiers.
#[derive(Clone)]
pub struct FleetAuthenticator {
    static_tokens: Arc<Vec<(String, String, BTreeSet<String>)>>,
    verifiers: Arc<Vec<Arc<dyn TokenVerifier>>>,
}

impl FleetAuthenticator {
    pub fn from_policy(policy: &AuthPolicyConfig) -> Result<Self> {
        let mut static_tokens = Vec::new();
        for entry in &policy.tokens {
            if entry.token.trim().is_empty() {
                return Err(anyhow!(
                    "static token for subject `{}` cannot be empty",
                    entry.subject
                ));
            }
            let repos = entry
                .allowed_repos
                .iter()
                .map(|r| r.trim().to_owned())
                .filter(|r| !r.is_empty())
                .collect();
            static_tokens.push((entry.subject.clone(), entry.token.clone(), repos));
        }

        let mut verifiers: Vec<Arc<dyn TokenVerifier>> = Vec::new();
        if let Some(ref jwt_cfg) = policy.jwt {
            verifiers.push(Arc::new(Hs256JwtVerifier::new(jwt_cfg.clone())?));
        }

        Ok(Self {
            static_tokens: Arc::new(static_tokens),
            verifiers: Arc::new(verifiers),
        })
    }

    pub fn with_verifier(mut self, verifier: Arc<dyn TokenVerifier>) -> Self {
        let mut list = (*self.verifiers).clone();
        list.push(verifier);
        self.verifiers = Arc::new(list);
        self
    }

    /// Extracts and authenticates a `Bearer <token>` header value fail-closed.
    pub fn authenticate_header(
        &self,
        auth_header: Option<&str>,
        now: OffsetDateTime,
    ) -> std::result::Result<CallerIdentity, AuthError> {
        let raw = auth_header.map(str::trim).ok_or(AuthError::MissingToken)?;
        let token = raw
            .strip_prefix("Bearer ")
            .or_else(|| raw.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(AuthError::MissingToken)?;
        self.authenticate_token(token, now)
    }

    pub fn authenticate_token(
        &self,
        token: &str,
        now: OffsetDateTime,
    ) -> std::result::Result<CallerIdentity, AuthError> {
        for (subject, expected, repos) in self.static_tokens.iter() {
            if constant_time_token_eq(token, expected) {
                return Ok(CallerIdentity {
                    subject: subject.clone(),
                    allowed_repos: repos.clone(),
                });
            }
        }
        for verifier in self.verifiers.iter() {
            if let Ok(identity) = verifier.verify(token, now) {
                return Ok(identity);
            }
        }
        Err(AuthError::InvalidToken)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::StaticTokenPolicy;
    use serde_json::json;
    use std::collections::BTreeMap;
    use time::macros::datetime;

    #[test]
    fn static_token_and_jwt_fail_closed() {
        let now = datetime!(2026-12-12 12:00:00 UTC);
        let mut subject_repos = BTreeMap::new();
        subject_repos.insert(
            "dev-bob".to_owned(),
            ["org/alpha".to_owned()].into_iter().collect(),
        );
        let policy = AuthPolicyConfig {
            tokens: vec![StaticTokenPolicy {
                subject: "dev-alice".to_owned(),
                token: "tok-alice-secret".to_owned(),
                allowed_repos: ["org/alpha".to_owned(), "org/beta".to_owned()]
                    .into_iter()
                    .collect(),
            }],
            jwt: Some(JwtAuthConfig {
                hs256_secret: "fleet-test-signing-key".to_owned(),
                issuer: Some("buzz".to_owned()),
                audience: Some("order-up-fleet".to_owned()),
                repos_claim: "allowed_repos".to_owned(),
                subject_repos,
                clock_skew_secs: 30,
            }),
        };
        let auth = FleetAuthenticator::from_policy(&policy).unwrap();

        // Missing / wrong token fails closed.
        assert_eq!(
            auth.authenticate_header(None, now),
            Err(AuthError::MissingToken)
        );
        assert_eq!(
            auth.authenticate_header(Some("Bearer wrong"), now),
            Err(AuthError::InvalidToken)
        );

        // Static token works.
        let alice = auth
            .authenticate_header(Some("Bearer tok-alice-secret"), now)
            .unwrap();
        assert_eq!(alice.subject, "dev-alice");
        assert!(alice.allows_repo("org/alpha"));
        assert!(!alice.allows_repo("org/secret"));

        // Valid HS256 JWT narrows against subject_repos policy.
        let bob_jwt = Hs256JwtVerifier::sign_hs256(
            b"fleet-test-signing-key",
            &json!({
                "sub": "dev-bob",
                "iss": "buzz",
                "aud": "order-up-fleet",
                "exp": now.unix_timestamp() + 300,
                "allowed_repos": ["org/alpha", "org/secret"]
            }),
        )
        .unwrap();
        let bob = auth
            .authenticate_header(Some(&format!("Bearer {bob_jwt}")), now)
            .unwrap();
        assert_eq!(bob.subject, "dev-bob");
        assert!(bob.allows_repo("org/alpha"));
        // Server policy forbids org/secret even if JWT claimed it.
        assert!(!bob.allows_repo("org/secret"));

        // Expired JWT rejected.
        let expired_jwt = Hs256JwtVerifier::sign_hs256(
            b"fleet-test-signing-key",
            &json!({
                "sub": "dev-bob",
                "iss": "buzz",
                "aud": "order-up-fleet",
                "exp": now.unix_timestamp() - 600,
            }),
        )
        .unwrap();
        assert_eq!(
            auth.authenticate_header(Some(&format!("Bearer {expired_jwt}")), now),
            Err(AuthError::InvalidToken)
        );
    }
}
