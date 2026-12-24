//! Fail-closed authentication and repository ACL enforcement for `order-up-fleet`.
//!
//! Every HTTP, SSE, and MCP caller resolves to a [`CallerIdentity`] carrying an
//! explicit `allowed_repos` set. Unauthenticated requests are rejected (`401`),
//! invalid tokens are rejected (`401`), and an empty `allowed_repos` set sees
//! zero records (never a wildcard).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::{anyhow, Result};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::config::{is_valid_repo, AuthPolicyConfig, JwtAuthConfig};
use crate::storage::is_valid_dev_id;

fn valid_subject(subject: &str) -> bool {
    !subject.is_empty() && subject == subject.trim() && !subject.chars().any(char::is_control)
}

/// Verified caller identity attached to every authenticated request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerIdentity {
    pub subject: String,
    /// Strictly fail-closed allowlist of normalized `owner/repo` strings.
    pub allowed_repos: BTreeSet<String>,
    pub allowed_developers: BTreeSet<String>,
    pub metrics: bool,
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
        let bytes = STANDARD
            .decode(b64.trim())
            .map_err(|e| anyhow!("invalid base64 JWT secret: {e}"))?;
        anyhow::ensure!(!bytes.is_empty(), "JWT secret cannot be empty");
        Ok(bytes)
    } else {
        let bytes = raw.as_bytes().to_vec();
        if bytes.is_empty() {
            return Err(anyhow!("JWT secret cannot be empty"));
        }
        Ok(bytes)
    }
}

/// Built-in HS256 JWT verifier supporting `iss`, `aud`, `exp`, `nbf`, and
/// server-side grants optionally narrowed by signed claims.
#[derive(Debug, Clone)]
pub struct Hs256JwtVerifier {
    secret: Vec<u8>,
    config: JwtAuthConfig,
}

impl Hs256JwtVerifier {
    pub fn new(config: JwtAuthConfig) -> Result<Self> {
        anyhow::ensure!(
            config
                .subject_developers
                .iter()
                .all(|(subject, devs)| valid_subject(subject)
                    && devs.iter().all(|dev| is_valid_dev_id(dev)))
                && config
                    .subject_repos
                    .iter()
                    .all(|(subject, repos)| valid_subject(subject)
                        && repos.iter().all(|repo| is_valid_repo(repo))),
            "invalid JWT subject or grant"
        );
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

/// Typed JWT JOSE header decoded by [`Hs256JwtVerifier`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct JwtHeader {
    pub alg: String,
    #[serde(default)]
    pub typ: Option<String>,
}

/// Typed JWT `aud` claim supporting RFC 7519 string-or-array representation.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum AudClaim {
    Single(String),
    Multiple(Vec<String>),
}

impl AudClaim {
    pub fn contains(&self, expected: &str) -> bool {
        match self {
            Self::Single(s) => s == expected,
            Self::Multiple(arr) => arr.iter().any(|s| s == expected),
        }
    }
}

/// Reject explicit JSON `null` when a claim key is present; absence is handled by `#[serde(default)]`.
fn deserialize_non_null_option<'de, T, D>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// Typed JWT claims payload decoded by [`Hs256JwtVerifier`].
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct JwtClaims {
    pub sub: String,
    pub exp: i64,
    #[serde(default, deserialize_with = "deserialize_non_null_option")]
    pub nbf: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_non_null_option")]
    pub iss: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_option")]
    pub aud: Option<AudClaim>,
    #[serde(default, deserialize_with = "deserialize_non_null_option")]
    pub allowed_developers: Option<Vec<String>>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl JwtClaims {
    /// Extract an optional string-array claim across both registered fields and `extra`
    /// (such as a custom `repos_claim`), failing closed when the claim is present with a
    /// non-array, null, or non-string value.
    pub fn string_list_claim(
        &self,
        claim_name: &str,
    ) -> std::result::Result<Option<Vec<String>>, AuthError> {
        match claim_name {
            "aud" => match &self.aud {
                None => Ok(None),
                Some(AudClaim::Multiple(arr)) => Ok(Some(arr.clone())),
                Some(AudClaim::Single(_)) => Err(AuthError::InvalidToken),
            },
            "allowed_developers" => Ok(self.allowed_developers.clone()),
            "sub" | "exp" => Err(AuthError::InvalidToken),
            "nbf" => {
                if self.nbf.is_some() {
                    Err(AuthError::InvalidToken)
                } else {
                    Ok(None)
                }
            }
            "iss" => {
                if self.iss.is_some() {
                    Err(AuthError::InvalidToken)
                } else {
                    Ok(None)
                }
            }
            _ => {
                let Some(raw) = self.extra.get(claim_name) else {
                    return Ok(None);
                };
                serde_json::from_value::<Vec<String>>(raw.clone())
                    .map(Some)
                    .map_err(|_| AuthError::InvalidToken)
            }
        }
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
        let header: JwtHeader =
            serde_json::from_slice(&header_bytes).map_err(|_| AuthError::InvalidToken)?;
        if header.alg != "HS256" {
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
        let claims: JwtClaims =
            serde_json::from_slice(&payload_bytes).map_err(|_| AuthError::InvalidToken)?;

        let now_unix = now.unix_timestamp();
        let skew = self.config.clock_skew_secs as i64;

        // Require `exp` claim (enforced by `JwtClaims.exp: i64`, fail-closed against non-expiring JWTs).
        if now_unix >= claims.exp.saturating_add(skew) {
            return Err(AuthError::InvalidToken);
        }
        if let Some(nbf) = claims.nbf {
            if now_unix.saturating_add(skew) < nbf {
                return Err(AuthError::InvalidToken);
            }
        }
        if let Some(ref expected_iss) = self.config.issuer {
            if claims.iss.as_deref() != Some(expected_iss.as_str()) {
                return Err(AuthError::InvalidToken);
            }
        }
        if let Some(ref expected_aud) = self.config.audience {
            let aud_ok = claims
                .aud
                .as_ref()
                .is_some_and(|aud| aud.contains(expected_aud));
            if !aud_ok {
                return Err(AuthError::InvalidToken);
            }
        }

        if !valid_subject(&claims.sub) {
            return Err(AuthError::InvalidToken);
        }
        let subject = claims.sub.clone();

        // Signed claims may narrow explicit policy, never recreate a revoked grant.
        let mut allowed_repos = self
            .config
            .subject_repos
            .get(&subject)
            .ok_or(AuthError::InvalidToken)?
            .clone();
        let mut allowed_developers = self
            .config
            .subject_developers
            .get(&subject)
            .ok_or(AuthError::InvalidToken)?
            .clone();
        if let Some(repos) = claims.string_list_claim(&self.config.repos_claim)? {
            allowed_repos.retain(|repo| repos.iter().any(|grant| grant.eq_ignore_ascii_case(repo)));
        }
        if let Some(ref devs) = claims.allowed_developers {
            allowed_developers.retain(|dev| devs.iter().any(|grant| grant == dev));
        }

        Ok(CallerIdentity {
            subject,
            allowed_repos,
            allowed_developers,
            metrics: false,
        })
    }
}

/// Composite authenticator checking configured static tokens and pluggable JWT verifiers.
#[derive(Clone)]
pub struct FleetAuthenticator {
    learning_grants: Arc<Vec<crate::config::LearningGrant>>,
    static_tokens: Arc<Vec<(String, CallerIdentity)>>,
    delivery_tokens: Arc<Vec<(String, CallerIdentity)>>,
    verifiers: Arc<Vec<Arc<dyn TokenVerifier>>>,
}

impl FleetAuthenticator {
    pub fn from_policy(policy: &AuthPolicyConfig) -> Result<Self> {
        let mut static_tokens = Vec::new();
        let mut seen = BTreeSet::new();
        for entry in policy.tokens.iter().chain(&policy.delivery_tokens) {
            anyhow::ensure!(
                valid_subject(&entry.subject)
                    && !entry.token.is_empty()
                    && entry.token == entry.token.trim()
                    && seen.insert(&entry.token),
                "invalid subject or duplicate or invalid static credential"
            );
            anyhow::ensure!(
                entry
                    .allowed_developers
                    .iter()
                    .all(|dev| is_valid_dev_id(dev))
                    && entry.allowed_repos.iter().all(|repo| is_valid_repo(repo)),
                "invalid static credential grant"
            );
            static_tokens.push((
                entry.token.clone(),
                CallerIdentity {
                    subject: entry.subject.clone(),
                    allowed_repos: entry.allowed_repos.clone(),
                    allowed_developers: entry.allowed_developers.clone(),
                    metrics: entry.metrics,
                },
            ));
        }

        let mut verifiers: Vec<Arc<dyn TokenVerifier>> = Vec::new();
        if let Some(ref jwt_cfg) = policy.jwt {
            verifiers.push(Arc::new(Hs256JwtVerifier::new(jwt_cfg.clone())?));
        }

        Ok(Self {
            learning_grants: Arc::new(policy.learning_grants.clone()),
            delivery_tokens: Arc::new(static_tokens.split_off(policy.tokens.len())),
            static_tokens: Arc::new(static_tokens),
            verifiers: Arc::new(verifiers),
        })
    }

    pub(crate) fn learning_grant(
        &self,
        subject: &str,
        kitchen: &str,
        repo: &str,
    ) -> Option<&crate::config::LearningGrant> {
        let mut matching = self.learning_grants.iter().filter(|g| {
            g.subject == subject
                && g.kitchen_id == kitchen
                && g.repository.eq_ignore_ascii_case(repo)
        });
        let grant = matching.next()?;
        // Conflicting versions can disagree about withdrawals. Never pick one.
        matching.next().is_none().then_some(grant)
    }

    /// Background work requires an unambiguous operator-configured identity.
    /// Never infer token claims for a JWT or union multiple callers' rights.
    pub(crate) fn learning_sources(
        &self,
    ) -> impl Iterator<Item = (&CallerIdentity, &crate::config::LearningGrant)> {
        self.learning_grants.iter().filter_map(|grant| {
            if grant.cohorts.is_empty() {
                return None;
            }
            let mut identities = self
                .static_tokens
                .iter()
                .filter(|(_, c)| c.subject == grant.subject);
            let (_, caller) = identities.next()?;
            if identities.next().is_some() {
                return None;
            }
            self.learning_grant(&grant.subject, &grant.kitchen_id, &grant.repository)
                .map(|g| (caller, g))
        })
    }

    /// Delivery accepts only a dedicated static credential. A JWT with a
    /// matching subject, or a general Fleet reader, cannot claim a channel.
    pub(crate) fn delivery_caller(&self, token: &str) -> Option<&CallerIdentity> {
        self.delivery_tokens
            .iter()
            .find(|(t, _)| constant_time_token_eq(token, t))
            .map(|(_, c)| c)
    }

    pub(crate) fn recipient(
        &self,
        grant: &crate::config::LearningGrant,
    ) -> Option<&CallerIdentity> {
        let delivery = grant.delivery.as_ref()?;
        if self
            .static_tokens
            .iter()
            .any(|(_, user)| user.subject == delivery.subject)
            || delivery.channel.get_version_num() != 4
            || delivery.channel.get_variant() != uuid::Variant::RFC4122
            || self.learning_grants.iter().any(|g| {
                g.subject == delivery.subject
                    || (!std::ptr::eq(g, grant)
                        && g.delivery.as_ref().is_some_and(|other| {
                            other.subject == delivery.subject
                                || other.channel == delivery.channel
                                || (g.kitchen_id == grant.kitchen_id
                                    && g.repository.eq_ignore_ascii_case(&grant.repository))
                        }))
            })
        {
            return None;
        }
        let mut matches = self
            .delivery_tokens
            .iter()
            .filter(|(_, c)| c.subject == delivery.subject);
        let (_, user) = matches.next()?;
        (matches.next().is_none()
            && !user.metrics
            && user.allowed_developers.len() == 1
            && user.allowed_developers.contains(&grant.developer)
            && user.allowed_repos.len() == 1
            && user.allows_repo(&grant.repository))
        .then_some(user)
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
        for (expected, identity) in self.static_tokens.iter() {
            if constant_time_token_eq(token, expected) {
                return Ok(identity.clone());
            }
        }
        if self.delivery_caller(token).is_some() {
            return Err(AuthError::InvalidToken);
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
            learning_grants: vec![],
            delivery_tokens: vec![],
            sources: vec![],
            tokens: vec![StaticTokenPolicy {
                subject: "dev-alice".to_owned(),
                token: "tok-alice-secret".to_owned(),
                allowed_developers: BTreeSet::from(["alice".into()]),
                metrics: false,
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
                subject_developers: BTreeMap::from([(
                    "dev-bob".into(),
                    BTreeSet::from(["bob".into(), "carol".into()]),
                )]),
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
                "allowed_developers": ["alice", "bob"],
                "allowed_repos": ["org/alpha", "org/secret"]
            }),
        )
        .unwrap();
        let bob = auth
            .authenticate_header(Some(&format!("Bearer {bob_jwt}")), now)
            .unwrap();
        assert_eq!(bob.subject, "dev-bob");
        assert_eq!(bob.allowed_developers, BTreeSet::from(["bob".into()]));
        assert!(!bob.metrics);
        let mut revoked = policy.clone();
        revoked.jwt.as_mut().unwrap().subject_developers.clear();
        assert_eq!(
            FleetAuthenticator::from_policy(&revoked)
                .unwrap()
                .authenticate_token(&bob_jwt, now),
            Err(AuthError::InvalidToken)
        );
        assert!(bob.allows_repo("org/alpha"));
        // Server policy forbids org/secret even if JWT claimed it.
        assert!(!bob.allows_repo("org/secret"));

        // An issuer can distinguish two subjects that differ only in whitespace.
        for subject in ["dev-bob ", " dev-bob", "never-listed"] {
            let token = Hs256JwtVerifier::sign_hs256(
                b"fleet-test-signing-key",
                &json!({
                    "sub": subject,
                    "iss": "buzz",
                    "aud": "order-up-fleet",
                    "exp": now.unix_timestamp() + 300,
                    "allowed_developers": ["bob"],
                    "allowed_repos": ["org/alpha"]
                }),
            )
            .unwrap();
            assert_eq!(
                auth.authenticate_token(&token, now),
                Err(AuthError::InvalidToken)
            );
        }
        let mut padded_dev = policy.clone();
        padded_dev.tokens[0]
            .allowed_developers
            .insert("alice ".into());
        assert!(FleetAuthenticator::from_policy(&padded_dev).is_err());
        let mut padded_repo = policy.clone();
        padded_repo
            .jwt
            .as_mut()
            .unwrap()
            .subject_repos
            .get_mut("dev-bob")
            .unwrap()
            .insert(" org/alpha".into());
        assert!(FleetAuthenticator::from_policy(&padded_repo).is_err());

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

    #[test]
    fn jwt_header_and_claims_handle_single_and_array_aud_and_reject_invalid_types() {
        let now = datetime!(2026-12-12 12:00:00 UTC);
        let verifier = Hs256JwtVerifier::new(JwtAuthConfig {
            hs256_secret: "secret-key".to_owned(),
            issuer: Some("buzz".to_owned()),
            audience: Some("order-up-fleet".to_owned()),
            repos_claim: "custom_repos".to_owned(),
            subject_repos: BTreeMap::from([(
                "dev-bob".to_owned(),
                BTreeSet::from(["org/alpha".to_owned(), "org/beta".to_owned()]),
            )]),
            subject_developers: BTreeMap::from([(
                "dev-bob".to_owned(),
                BTreeSet::from(["bob".to_owned()]),
            )]),
            clock_skew_secs: 10,
        })
        .unwrap();

        // Array `aud` + custom `repos_claim` succeeds and narrows grants.
        let array_aud_jwt = Hs256JwtVerifier::sign_hs256(
            b"secret-key",
            &json!({
                "sub": "dev-bob",
                "iss": "buzz",
                "aud": ["other-service", "order-up-fleet"],
                "exp": now.unix_timestamp() + 120,
                "nbf": now.unix_timestamp() - 5,
                "custom_repos": ["org/beta"]
            }),
        )
        .unwrap();
        let ident = verifier.verify(&array_aud_jwt, now).unwrap();
        assert_eq!(ident.subject, "dev-bob");
        assert!(!ident.allows_repo("org/alpha"));
        assert!(ident.allows_repo("org/beta"));

        // Invalid `aud` type (number), missing `exp`, non-array `custom_repos`, and non-array
        // `allowed_developers` all fail closed.
        for bad_claims in [
            json!({"sub": "dev-bob", "iss": "buzz", "aud": 42, "exp": now.unix_timestamp() + 120}),
            json!({"sub": "dev-bob", "iss": "buzz", "aud": ["wrong"], "exp": now.unix_timestamp() + 120}),
            json!({"sub": "dev-bob", "iss": "buzz", "aud": "order-up-fleet"}),
            json!({"sub": "dev-bob", "iss": "buzz", "aud": "order-up-fleet", "exp": now.unix_timestamp() + 120, "nbf": now.unix_timestamp() + 60}),
            json!({"sub": "dev-bob", "iss": "buzz", "aud": "order-up-fleet", "exp": now.unix_timestamp() + 120, "custom_repos": "org/beta"}),
            json!({"sub": "dev-bob", "iss": "buzz", "aud": "order-up-fleet", "exp": now.unix_timestamp() + 120, "allowed_developers": "bob"}),
            json!({"sub": "dev-bob", "iss": "buzz", "aud": "order-up-fleet", "exp": now.unix_timestamp() + 120, "allowed_developers": null}),
        ] {
            let tok = Hs256JwtVerifier::sign_hs256(b"secret-key", &bad_claims).unwrap();
            assert_eq!(
                verifier.verify(&tok, now),
                Err(AuthError::InvalidToken),
                "expected InvalidToken for {bad_claims}"
            );
        }

        // A repos_claim pointing at a registered array claim (e.g., `aud`) still narrows repos.
        let aud_repos_verifier = Hs256JwtVerifier::new(JwtAuthConfig {
            hs256_secret: "secret-key".to_owned(),
            issuer: Some("buzz".to_owned()),
            audience: Some("org/beta".to_owned()),
            repos_claim: "aud".to_owned(),
            subject_repos: BTreeMap::from([(
                "dev-bob".to_owned(),
                BTreeSet::from(["org/alpha".to_owned(), "org/beta".to_owned()]),
            )]),
            subject_developers: BTreeMap::from([(
                "dev-bob".to_owned(),
                BTreeSet::from(["bob".to_owned()]),
            )]),
            clock_skew_secs: 10,
        })
        .unwrap();
        let aud_narrow_tok = Hs256JwtVerifier::sign_hs256(
            b"secret-key",
            &json!({
                "sub": "dev-bob",
                "iss": "buzz",
                "aud": ["org/beta"],
                "exp": now.unix_timestamp() + 120
            }),
        )
        .unwrap();
        let narrowed = aud_repos_verifier.verify(&aud_narrow_tok, now).unwrap();
        assert!(!narrowed.allows_repo("org/alpha"));
        assert!(narrowed.allows_repo("org/beta"));

        // Explicit `aud: null` with `repos_claim = "aud"` and no configured audience fails closed.
        let aud_no_expected_verifier = Hs256JwtVerifier::new(JwtAuthConfig {
            hs256_secret: "secret-key".to_owned(),
            issuer: Some("buzz".to_owned()),
            audience: None,
            repos_claim: "aud".to_owned(),
            subject_repos: BTreeMap::from([(
                "dev-bob".to_owned(),
                BTreeSet::from(["org/alpha".to_owned(), "org/beta".to_owned()]),
            )]),
            subject_developers: BTreeMap::from([(
                "dev-bob".to_owned(),
                BTreeSet::from(["bob".to_owned()]),
            )]),
            clock_skew_secs: 10,
        })
        .unwrap();
        let aud_null_tok = Hs256JwtVerifier::sign_hs256(
            b"secret-key",
            &json!({
                "sub": "dev-bob",
                "iss": "buzz",
                "aud": null,
                "exp": now.unix_timestamp() + 120
            }),
        )
        .unwrap();
        assert_eq!(
            aud_no_expected_verifier.verify(&aud_null_tok, now),
            Err(AuthError::InvalidToken)
        );

        // Typed header rejects non-HS256 algorithms and missing `alg`.
        let parsed_header: JwtHeader =
            serde_json::from_str(r#"{"alg":"HS256","typ":"JWT"}"#).unwrap();
        assert_eq!(parsed_header.alg, "HS256");
        assert_eq!(parsed_header.typ.as_deref(), Some("JWT"));
        assert!(serde_json::from_str::<JwtHeader>(r#"{"typ":"JWT"}"#).is_err());

        // AudClaim unit checks.
        assert!(AudClaim::Single("fleet".into()).contains("fleet"));
        assert!(!AudClaim::Single("other".into()).contains("fleet"));
        assert!(AudClaim::Multiple(vec!["a".into(), "fleet".into()]).contains("fleet"));
        assert!(!AudClaim::Multiple(vec!["a".into()]).contains("fleet"));
    }
}
