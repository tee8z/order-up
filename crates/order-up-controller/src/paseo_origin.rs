//! Cryptographic verification of daemon-captured Paseo originating-chat bindings.
//!
//! Runs submitted from a Paseo conversation carry:
//! - `X-Order-Up-Origin-Context`: base64url JSON `{v:1, owner, server_id, agent_id, workspace_id?, issued_at}`
//! - `X-Order-Up-Origin-Proof`: lowercase hex HMAC-SHA256 over the raw `X-Order-Up-Origin-Context` value
//! - `X-Order-Up-Submission-Id`: optional stable submission ID (`8..=128` safe ASCII chars)
//!
//! Model/worker/prompt payloads are NEVER trusted to supply an origin or
//! destination chat: any destination key in the JSON body is rejected.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub const HEADER_ORIGIN_CONTEXT: &str = "x-order-up-origin-context";
pub const HEADER_ORIGIN_PROOF: &str = "x-order-up-origin-proof";
pub const HEADER_SUBMISSION_ID: &str = "x-order-up-submission-id";
pub const ORIGIN_SECRET_ENV: &str = "ORDER_UP_ORIGIN_SECRET";
pub const ORIGIN_SECRET_FILE_ENV: &str = "ORDER_UP_ORIGIN_SECRET_FILE";
pub const ORIGIN_KEY_FILENAME: &str = ".order-up-origin.key";

/// Internal JSON key injected exclusively by `order-up-server` after header and
/// live Paseo verification. Any caller-supplied value under this key is stripped.
pub const INTERNAL_ORIGIN_FIELD: &str = "_verified_paseo_origin";

/// Body fields that untrusted callers/models must never supply to forge a
/// destination conversation or owner.
pub const FORBIDDEN_BODY_ORIGIN_KEYS: &[&str] = &[
    "origin",
    "paseo_origin",
    "paseo_agent_id",
    "conversation_agent_id",
    "paseo_server_id",
    "paseo_workspace_id",
    "destination",
    "chat_id",
    "parent_agent_id",
    "owner",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OriginError {
    BadRequest(String),
    Forbidden(String),
}

impl std::fmt::Display for OriginError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadRequest(msg) | Self::Forbidden(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for OriginError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginContextPayload {
    pub v: u32,
    pub owner: String,
    pub server_id: String,
    pub agent_id: String,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub issued_at: Option<i64>,
}

/// Verified originating Paseo conversation binding attached to an intake request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedPaseoOrigin {
    pub owner: String,
    pub server_id: String,
    pub conversation_agent_id: String,
    pub workspace_id: Option<String>,
    pub submission_id: String,
}

/// Reject any untrusted destination/origin fields present in a task submission body.
pub fn reject_untrusted_origin_fields(body: &Value) -> Result<(), OriginError> {
    let Some(obj) = body.as_object() else {
        return Ok(());
    };
    for key in FORBIDDEN_BODY_ORIGIN_KEYS {
        if obj.contains_key(*key) {
            return Err(OriginError::BadRequest(format!(
                "Origin or destination field `{key}` cannot be supplied in the request body."
            )));
        }
    }
    Ok(())
}

/// Validate an explicit submission ID (`8..=128` safe ASCII characters).
pub fn validate_submission_id(raw: &str) -> Result<String, OriginError> {
    let trimmed = raw.trim();
    if trimmed.len() < 8
        || trimmed.len() > 128
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return Err(OriginError::BadRequest(
            "submission_id must be 8 to 128 ASCII characters ([A-Za-z0-9._:-]).".to_owned(),
        ));
    }
    Ok(trimmed.to_owned())
}

pub fn origin_key_path(paseo_home: &Path) -> PathBuf {
    paseo_home.join(ORIGIN_KEY_FILENAME)
}

/// Load or atomically create the per-daemon shared HMAC secret (mode `0600`)
/// used by the trusted Paseo plugin and `order-up-server`.
///
/// When `ORDER_UP_ORIGIN_SECRET_FILE` is set and non-empty (e.g. a scoped
/// read-only Kubernetes Secret shared between separate `paseo-daemon` and
/// `order-up` containers), that file is authoritative and fails closed on
/// read/validation error rather than generating an unshared local key.
pub fn load_or_create_origin_secret(paseo_home: &Path) -> std::io::Result<String> {
    let secret_file = std::env::var_os(ORIGIN_SECRET_FILE_ENV).and_then(|v| {
        let s = v.to_string_lossy();
        let trimmed = s.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(PathBuf::from(trimmed))
        }
    });
    let env_secret = std::env::var(ORIGIN_SECRET_ENV).ok();
    load_or_create_origin_secret_with(paseo_home, secret_file.as_deref(), env_secret.as_deref())
}

pub fn load_or_create_origin_secret_with(
    paseo_home: &Path,
    secret_file: Option<&Path>,
    env_secret: Option<&str>,
) -> std::io::Result<String> {
    if let Some(path) = secret_file {
        let raw = fs::read_to_string(path)?;
        let trimmed = raw.trim();
        if trimmed.len() < 32
            || trimmed.len() > 4096
            || trimmed.bytes().any(|b| b.is_ascii_control())
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "configured origin secret file is invalid or too short",
            ));
        }
        return Ok(trimmed.to_owned());
    }
    if let Some(env_secret) = env_secret {
        let trimmed = env_secret.trim();
        if trimmed.len() >= 32 {
            return Ok(trimmed.to_owned());
        }
    }
    let path = origin_key_path(paseo_home);
    if let Ok(existing) = fs::read_to_string(&path) {
        let trimmed = existing.trim();
        if trimmed.len() >= 32 {
            return Ok(trimmed.to_owned());
        }
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut bytes = [0u8; 32];
    if !fill_random_bytes(&mut bytes) {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        bytes[..16].copy_from_slice(a.as_bytes());
        bytes[16..].copy_from_slice(b.as_bytes());
    }
    let secret = hex::encode(bytes);
    let tmp_path = paseo_home.join(format!("{ORIGIN_KEY_FILENAME}.tmp.{}", Uuid::new_v4()));
    {
        let mut opts = fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(secret.as_bytes())?;
        file.write_all(b"\n")?;
        file.sync_all()?;
    }
    match fs::hard_link(&tmp_path, &path) {
        Ok(()) => {
            let _ = fs::remove_file(&tmp_path);
            Ok(secret)
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(&tmp_path);
            let existing = fs::read_to_string(&path)?;
            let trimmed = existing.trim();
            if trimmed.len() >= 32 {
                Ok(trimmed.to_owned())
            } else {
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "existing origin secret file is too short",
                ))
            }
        }
        Err(_) => {
            // Fallback when hard_link is unsupported on a filesystem.
            fs::rename(&tmp_path, &path)?;
            Ok(secret)
        }
    }
}

fn fill_random_bytes(out: &mut [u8]) -> bool {
    use std::io::Read;
    fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(out))
        .is_ok()
}

/// RFC 2104 HMAC-SHA256 returned as lowercase hex.
pub fn compute_hmac_sha256_hex(secret: &[u8], message: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if secret.len() > BLOCK_SIZE {
        let digest = Sha256::digest(secret);
        key_block[..digest.len()].copy_from_slice(&digest);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }

    let mut o_key_pad = [0x5cu8; BLOCK_SIZE];
    let mut i_key_pad = [0x36u8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        o_key_pad[i] ^= key_block[i];
        i_key_pad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(i_key_pad);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(o_key_pad);
    outer.update(inner_hash);
    hex::encode(outer.finalize())
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Encode bytes as RFC 4648 base64url without padding.
pub fn encode_base64url(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    let mut i = 0;
    while i < input.len() {
        let b0 = input[i];
        let b1 = if i + 1 < input.len() { input[i + 1] } else { 0 };
        let b2 = if i + 2 < input.len() { input[i + 2] } else { 0 };
        out.push(ALPHABET[(b0 >> 2) as usize] as char);
        out.push(ALPHABET[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if i + 1 < input.len() {
            out.push(ALPHABET[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        }
        if i + 2 < input.len() {
            out.push(ALPHABET[(b2 & 0x3f) as usize] as char);
        }
        i += 3;
    }
    out
}

/// Decode RFC 4648 base64url (padding optional).
pub fn decode_base64url(input: &str) -> Result<Vec<u8>, OriginError> {
    let trimmed = input.trim().trim_end_matches('=');
    let mut out = Vec::with_capacity(trimmed.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u8;
    for b in trimmed.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => {
                return Err(OriginError::Forbidden(
                    "Malformed Paseo origin context encoding.".to_owned(),
                ))
            }
        };
        buf = (buf << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    if bits >= 6 || (bits > 0 && (buf & ((1u32 << bits) - 1)) != 0) {
        return Err(OriginError::Forbidden(
            "Malformed Paseo origin context trailing bits.".to_owned(),
        ));
    }
    Ok(out)
}

/// Sign an origin context payload for tests or trusted callers.
pub fn sign_origin_context(payload: &OriginContextPayload, secret: &str) -> (String, String) {
    let json = serde_json::to_vec(payload).expect("serialize origin context");
    let encoded = encode_base64url(&json);
    let proof = compute_hmac_sha256_hex(secret.as_bytes(), encoded.as_bytes());
    (encoded, proof)
}

/// Verify daemon-signed Paseo origin headers.
///
/// Returns `Ok(None)` when no origin headers are present (unbound submission).
/// Rejects partial, tampered, mismatched-owner, or mismatched-server headers.
pub fn verify_origin_headers(
    context_header: Option<&str>,
    proof_header: Option<&str>,
    submission_header: Option<&str>,
    secret: Option<&str>,
    expected_owner: &str,
    expected_server_id: Option<&str>,
) -> Result<Option<VerifiedPaseoOrigin>, OriginError> {
    let ctx_raw = context_header.map(str::trim).filter(|s| !s.is_empty());
    let proof_raw = proof_header.map(str::trim).filter(|s| !s.is_empty());
    if ctx_raw.is_none() && proof_raw.is_none() {
        return Ok(None);
    }
    let (Some(ctx_b64), Some(proof_hex)) = (ctx_raw, proof_raw) else {
        return Err(OriginError::Forbidden(
            "Incomplete Paseo origin binding headers.".to_owned(),
        ));
    };
    if ctx_b64.len() > 8192 || proof_hex.len() != 64 {
        return Err(OriginError::Forbidden(
            "Invalid Paseo origin binding header format.".to_owned(),
        ));
    }
    let Some(secret) = secret.filter(|s| s.len() >= 32) else {
        return Err(OriginError::Forbidden(
            "Paseo origin verification secret is unavailable.".to_owned(),
        ));
    };
    let expected_proof = compute_hmac_sha256_hex(secret.as_bytes(), ctx_b64.as_bytes());
    if !constant_time_eq(
        expected_proof.as_bytes(),
        proof_hex.to_ascii_lowercase().as_bytes(),
    ) {
        return Err(OriginError::Forbidden(
            "Invalid Paseo origin proof signature.".to_owned(),
        ));
    }

    let decoded = decode_base64url(ctx_b64)?;
    let parsed: OriginContextPayload = serde_json::from_slice(&decoded)
        .map_err(|_| OriginError::Forbidden("Malformed Paseo origin context JSON.".to_owned()))?;
    if parsed.v != 1 {
        return Err(OriginError::Forbidden(
            "Unsupported Paseo origin context version.".to_owned(),
        ));
    }
    let owner = parsed.owner.trim();
    if owner.is_empty() || owner != expected_owner {
        return Err(OriginError::Forbidden(
            "Paseo origin owner does not match this Order Up controller.".to_owned(),
        ));
    }
    let server_id = parsed.server_id.trim();
    if server_id.is_empty() {
        return Err(OriginError::Forbidden(
            "Paseo origin context is missing server_id.".to_owned(),
        ));
    }
    if let Some(expected_srv) = expected_server_id.filter(|s| !s.is_empty()) {
        if server_id != expected_srv {
            return Err(OriginError::Forbidden(
                "Paseo origin server_id does not match this daemon.".to_owned(),
            ));
        }
    }
    let agent_uuid = Uuid::parse_str(parsed.agent_id.trim()).map_err(|_| {
        OriginError::Forbidden("Paseo origin agent_id must be a valid UUID.".to_owned())
    })?;
    let workspace_id = parsed
        .workspace_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128 && !s.starts_with('-'))
        .map(ToOwned::to_owned);
    let submission_id = match submission_header.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => validate_submission_id(raw)?,
        None => Uuid::new_v4().to_string(),
    };

    Ok(Some(VerifiedPaseoOrigin {
        owner: owner.to_owned(),
        server_id: server_id.to_owned(),
        conversation_agent_id: agent_uuid.to_string(),
        workspace_id,
        submission_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc2104_hmac_sha256_vector() {
        // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        let mac = compute_hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            mac,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn base64url_roundtrip_and_origin_verification() {
        let secret = "a".repeat(64);
        let agent_id = Uuid::new_v4().to_string();
        let payload = OriginContextPayload {
            v: 1,
            owner: "tee8z".to_owned(),
            server_id: "srv_test123456".to_owned(),
            agent_id: agent_id.clone(),
            workspace_id: Some("wks_abc".to_owned()),
            issued_at: Some(1_760_000_000),
        };
        let (ctx, proof) = sign_origin_context(&payload, &secret);
        let verified = verify_origin_headers(
            Some(&ctx),
            Some(&proof),
            Some("sub-12345678"),
            Some(&secret),
            "tee8z",
            Some("srv_test123456"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(verified.owner, "tee8z");
        assert_eq!(verified.server_id, "srv_test123456");
        assert_eq!(verified.conversation_agent_id, agent_id);
        assert_eq!(verified.workspace_id.as_deref(), Some("wks_abc"));
        assert_eq!(verified.submission_id, "sub-12345678");

        // Forged proof rejected.
        let bad_proof = "0".repeat(64);
        assert!(matches!(
            verify_origin_headers(
                Some(&ctx),
                Some(&bad_proof),
                Some("sub-12345678"),
                Some(&secret),
                "tee8z",
                Some("srv_test123456"),
            ),
            Err(OriginError::Forbidden(_))
        ));

        // Mismatched owner rejected.
        assert!(matches!(
            verify_origin_headers(
                Some(&ctx),
                Some(&proof),
                Some("sub-12345678"),
                Some(&secret),
                "other-owner",
                Some("srv_test123456"),
            ),
            Err(OriginError::Forbidden(_))
        ));

        // Mismatched server rejected.
        assert!(matches!(
            verify_origin_headers(
                Some(&ctx),
                Some(&proof),
                Some("sub-12345678"),
                Some(&secret),
                "tee8z",
                Some("srv_different"),
            ),
            Err(OriginError::Forbidden(_))
        ));

        // Unbound request returns None.
        assert_eq!(
            verify_origin_headers(None, None, None, Some(&secret), "tee8z", None).unwrap(),
            None
        );
    }

    #[test]
    fn rejects_untrusted_origin_fields_in_body() {
        let clean = serde_json::json!({"target_id":"demo","title":"Fix","instructions":"Fix the test cleanly."});
        assert!(reject_untrusted_origin_fields(&clean).is_ok());

        for key in FORBIDDEN_BODY_ORIGIN_KEYS {
            let mut forged = clean.clone();
            forged
                .as_object_mut()
                .unwrap()
                .insert((*key).to_owned(), serde_json::json!("forged"));
            assert!(
                matches!(
                    reject_untrusted_origin_fields(&forged),
                    Err(OriginError::BadRequest(_))
                ),
                "expected rejection for body key `{key}`"
            );
        }
    }

    #[test]
    fn origin_secret_file_takes_precedence_and_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let paseo_home = dir.path().join("order-up-home");
        let secret_path = dir.path().join("origin.key");
        let shared = "9".repeat(64);
        fs::write(&secret_path, format!("{shared}\n")).unwrap();

        // Reads configured file without creating a local key in paseo_home.
        let loaded = load_or_create_origin_secret_with(
            &paseo_home,
            Some(&secret_path),
            Some(&"e".repeat(64)),
        )
        .unwrap();
        assert_eq!(loaded, shared);
        assert!(
            !origin_key_path(&paseo_home).exists(),
            "must not auto-create local key when ORDER_UP_ORIGIN_SECRET_FILE is set"
        );

        // Missing file fails closed (does not fall back to env or local create).
        let missing = dir.path().join("missing.key");
        let err =
            load_or_create_origin_secret_with(&paseo_home, Some(&missing), Some(&"e".repeat(64)))
                .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        assert!(!origin_key_path(&paseo_home).exists());

        // Short key fails closed.
        let short_path = dir.path().join("short.key");
        fs::write(&short_path, "too-short\n").unwrap();
        let err =
            load_or_create_origin_secret_with(&paseo_home, Some(&short_path), None).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(!origin_key_path(&paseo_home).exists());

        // Embedded control character fails closed.
        let ctrl_path = dir.path().join("ctrl.key");
        fs::write(
            &ctrl_path,
            format!("{}\n{}\n", "a".repeat(32), "b".repeat(32)),
        )
        .unwrap();
        let err =
            load_or_create_origin_secret_with(&paseo_home, Some(&ctrl_path), None).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(!origin_key_path(&paseo_home).exists());

        // Oversized key (>4096 bytes) fails closed.
        let big_path = dir.path().join("big.key");
        fs::write(&big_path, "x".repeat(4097)).unwrap();
        let err =
            load_or_create_origin_secret_with(&paseo_home, Some(&big_path), None).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(!origin_key_path(&paseo_home).exists());

        // Kubernetes-style relative symlink projection works.
        #[cfg(unix)]
        {
            let data_dir = dir.path().join("..data");
            fs::create_dir_all(&data_dir).unwrap();
            fs::write(data_dir.join("origin.key"), format!("{shared}\n")).unwrap();
            let projected = dir.path().join("projected-origin.key");
            std::os::unix::fs::symlink("..data/origin.key", &projected).unwrap();
            let from_symlink =
                load_or_create_origin_secret_with(&paseo_home, Some(&projected), None).unwrap();
            assert_eq!(from_symlink, shared);
        }

        // Unset secret_file falls back to env_secret, then local key creation.
        let env_val = "e".repeat(64);
        assert_eq!(
            load_or_create_origin_secret_with(&paseo_home, None, Some(&env_val)).unwrap(),
            env_val
        );
        let created = load_or_create_origin_secret_with(&paseo_home, None, None).unwrap();
        assert_eq!(created.len(), 64);
        assert!(origin_key_path(&paseo_home).exists());
    }
}
