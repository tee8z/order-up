//! Headless, credential-free verification through a dedicated SandboxClaim.
//!
//! Every dispatch commits a durable intent with a stable claim name before the
//! create request leaves the owner. A lost, ambiguous or interrupted create is
//! resolved by looking that name up and checking its ownership labels, never by
//! creating a second claim. The claim name is derived from the verification
//! identity (owner, repository, run, attempt, gate, revision and policy) and a
//! dispatch number, so a restarted controller adopts the same claim or replays
//! the same receipt instead of dispatching again.
use super::{
    parse_control_record_without_log, RemoteCiVerifier, VerificationEvidence, VerificationOutcome,
    Verifier, VerifierLimits, VerifierRequest, MAX_CONTROL_RECORD_BYTES,
};
use crate::cluster::{validate_k8s_dns_label, RemoteExecutionBackend, WorkerTaskHandle};
use crate::{AdapterError, AdapterResult};
use async_trait::async_trait;
use order_up_core::sandbox::{
    PendingSandboxClaimItem, PendingSandboxCursor, SandboxAttempt, SandboxCompletion,
    SandboxCreate, SandboxDisposition, SandboxPlacement, SandboxUpdate, PLACEMENT_REFRESH_NS,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use url::Url;

/// Infrastructure losses tolerated for one verification attempt before it
/// needs an owner. Capacity deferrals do not count.
const MAX_INFRA_LOSSES: usize = 3;
/// Dispatch numbers available to one verification attempt (three digits).
const MAX_DISPATCHES: u32 = 1000;
const DEFERRAL_BASE: Duration = Duration::from_secs(15);
const DEFERRAL_MAX: Duration = Duration::from_secs(300);
const INFRA_RETRY: Duration = Duration::from_secs(30);
/// Upper bound for a claim to reach a running verifier container. Kept
/// separate from, and never longer than half of, the run deadline.
const PROVISION_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const LABEL_PREFIX: &str = "order-up.dev/";

/// Controller-generated identity and the allowlisted inputs sent to a worker.
/// Contains no controller paths, credentials or candidate-supplied commands.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxTask {
    pub task_id: String,
    /// Explicit Git sources resolve from the worker's read-only registry.
    /// Never send the controller's remote or a local checkout path in a claim.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_url: Option<String>,
    pub request: VerifierRequest,
}

/// Scoped, HMAC-signed single-use artifact transfer URL descriptor minted by the controller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactUrlDescriptor {
    pub artifact_name: String,
    pub key: String,
    pub url: String,
    pub expires_at_unix: i64,
}

/// Pure RFC 2104 HMAC-SHA256 hex digest using `sha2::Sha256`.
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(key);
        key_block[..hashed.len()].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut i_pad = [0x36u8; BLOCK_SIZE];
    let mut o_pad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        i_pad[i] ^= key_block[i];
        o_pad[i] ^= key_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(i_pad);
    inner.update(message);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(o_pad);
    outer.update(inner_digest);
    hex::encode(outer.finalize())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn is_lower_hex_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn validate_artifact_key(key: &str) -> AdapterResult<()> {
    if key.is_empty()
        || key.len() > 256
        || key.starts_with('/')
        || key.ends_with('/')
        || key.contains("..")
        || key.contains("//")
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/'))
    {
        return Err(AdapterError::refused(
            None,
            format!("invalid artifact key `{key}`"),
        ));
    }
    Ok(())
}

fn validate_artifact_proxy_base_url(base_url: &str) -> AdapterResult<String> {
    if base_url.is_empty() || base_url.len() > 512 || base_url.chars().any(char::is_control) {
        return Err(AdapterError::refused(None, "invalid artifact_proxy_url"));
    }
    let parsed = Url::parse(base_url)
        .map_err(|_| AdapterError::refused(None, "invalid artifact_proxy_url"))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(AdapterError::refused(
            None,
            "artifact_proxy_url must be a credential-free http(s) base URL without query or fragment",
        ));
    }
    Ok(base_url.trim_end_matches('/').to_owned())
}

fn validate_signed_artifact_url(raw: &str, field: &str) -> AdapterResult<()> {
    if raw.is_empty() || raw.len() > 1024 || raw.chars().any(char::is_control) {
        return Err(AdapterError::refused(None, format!("invalid {field}")));
    }
    let parsed =
        Url::parse(raw).map_err(|_| AdapterError::refused(None, format!("invalid {field}")))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(AdapterError::refused(
            None,
            format!("{field} must be a credential-free http(s) URL"),
        ));
    }
    let lower = raw.to_ascii_lowercase();
    for forbidden in [
        "awsaccesskeyid",
        "aws_secret",
        "x-amz-credential",
        "x-amz-security-token",
        "akia",
    ] {
        if lower.contains(forbidden) {
            return Err(AdapterError::refused(
                None,
                format!("{field} must not carry raw cloud credentials"),
            ));
        }
    }
    Ok(())
}

/// Mint an HMAC-signed single-use artifact PUT URL for Stage A upload.
pub fn sign_artifact_put_url(
    base_url: &str,
    hmac_key: &[u8],
    artifact_key: &str,
    expires_at_unix: i64,
) -> AdapterResult<String> {
    if hmac_key.is_empty() {
        return Err(AdapterError::refused(
            None,
            "artifact HMAC key must not be empty",
        ));
    }
    let base = validate_artifact_proxy_base_url(base_url)?;
    validate_artifact_key(artifact_key)?;
    if expires_at_unix <= 0 {
        return Err(AdapterError::refused(
            None,
            "artifact URL expiry must be positive",
        ));
    }
    let payload = format!("PUT\n{artifact_key}\n{expires_at_unix}");
    let sig = hmac_sha256_hex(hmac_key, payload.as_bytes());
    Ok(format!(
        "{base}/v1/artifacts/{artifact_key}?op=put&exp={expires_at_unix}&sig={sig}"
    ))
}

/// Mint an HMAC-signed single-use artifact GET URL pinned to `expected_sha256` for Stage B download.
pub fn sign_artifact_get_url(
    base_url: &str,
    hmac_key: &[u8],
    artifact_key: &str,
    expected_sha256: &str,
    expires_at_unix: i64,
) -> AdapterResult<String> {
    if hmac_key.is_empty() {
        return Err(AdapterError::refused(
            None,
            "artifact HMAC key must not be empty",
        ));
    }
    let base = validate_artifact_proxy_base_url(base_url)?;
    validate_artifact_key(artifact_key)?;
    if !is_lower_hex_sha256(expected_sha256) {
        return Err(AdapterError::refused(
            None,
            "artifact_get_sha256 must be 64 lowercase hex characters",
        ));
    }
    if expires_at_unix <= 0 {
        return Err(AdapterError::refused(
            None,
            "artifact URL expiry must be positive",
        ));
    }
    let payload = format!("GET\n{artifact_key}\n{expected_sha256}\n{expires_at_unix}");
    let sig = hmac_sha256_hex(hmac_key, payload.as_bytes());
    Ok(format!(
        "{base}/v1/artifacts/{artifact_key}?op=get&sha256={expected_sha256}&exp={expires_at_unix}&sig={sig}"
    ))
}

/// Verify an HMAC-signed artifact URL signature in constant time.
pub fn verify_artifact_signature(
    hmac_key: &[u8],
    method: &str,
    artifact_key: &str,
    expected_sha256: Option<&str>,
    expires_at_unix: i64,
    sig_hex: &str,
    now_unix: i64,
) -> bool {
    if hmac_key.is_empty() || now_unix > expires_at_unix || sig_hex.len() != 64 {
        return false;
    }
    let payload = match (method, expected_sha256) {
        ("PUT", None) => format!("PUT\n{artifact_key}\n{expires_at_unix}"),
        ("GET", Some(sha)) if is_lower_hex_sha256(sha) => {
            format!("GET\n{artifact_key}\n{sha}\n{expires_at_unix}")
        }
        _ => return false,
    };
    let expected = hmac_sha256_hex(hmac_key, payload.as_bytes());
    constant_time_eq(expected.as_bytes(), sig_hex.as_bytes())
}

fn is_valid_stage_key(stage: &str) -> bool {
    let bytes = stage.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 32
        && bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Kubernetes label values: at most 63 characters, alphanumeric at both ends.
fn label_value(raw: &str) -> String {
    let clean: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || "-_.".contains(*c))
        .take(63)
        .collect();
    clean
        .trim_matches(|c: char| !c.is_ascii_alphanumeric())
        .to_owned()
}

impl SandboxTask {
    pub fn new(request: &VerifierRequest) -> AdapterResult<Self> {
        if !request.phase.is_sandbox_eligible()
            || request.part.is_some()
            || request.payload.contains_key("policy_revision")
            || request.payload.contains_key("reviewed_pr")
        {
            return Err(AdapterError::refused(None, "Sandbox verification requires base policy. Verification policy changes require manual review"));
        }
        let text = |key: &str| {
            request
                .payload
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
        };
        let repository = text("repository");
        if repository.split('/').count() != 2
            || repository.split('/').any(|s| {
                matches!(s, "" | "." | "..")
                    || !s
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
            })
        {
            return Err(AdapterError::refused(
                None,
                "expected owner/repository for sandbox verification",
            ));
        }
        for (value, len) in [
            (request.head.as_str(), 40),
            (text("base"), 40),
            (text("stage_hash"), 64),
            (text("profile_hash"), 64),
        ] {
            if value.len() != len || !value.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err(AdapterError::refused(
                    None,
                    "invalid sandbox verification revision or policy digest",
                ));
            }
        }
        let repository_url = match request.payload.get("enrolled_git_source") {
            None => Some(format!("https://github.com/{repository}.git")),
            Some(Value::Bool(true)) => None,
            _ => {
                return Err(AdapterError::refused(
                    None,
                    "invalid sandbox source selection",
                ))
            }
        };
        if let Some(tmpl_val) = request.payload.get("sandbox_template") {
            let tmpl = tmpl_val
                .as_str()
                .ok_or_else(|| AdapterError::refused(None, "sandbox_template must be a string"))?;
            validate_k8s_dns_label(tmpl, "sandbox_template")?;
        }
        if let Some(stage_val) = request.payload.get("stage") {
            let stage = stage_val
                .as_str()
                .ok_or_else(|| AdapterError::refused(None, "stage must be a string"))?;
            if !is_valid_stage_key(stage) {
                return Err(AdapterError::refused(
                    None,
                    format!("invalid sandbox verification stage `{stage}`"),
                ));
            }
        }
        if let Some(put_val) = request.payload.get("artifact_put_url") {
            let put_url = put_val
                .as_str()
                .ok_or_else(|| AdapterError::refused(None, "artifact_put_url must be a string"))?;
            validate_signed_artifact_url(put_url, "artifact_put_url")?;
        }
        let has_get_url = request.payload.contains_key("artifact_get_url");
        let has_get_sha = request.payload.contains_key("artifact_get_sha256");
        if has_get_url != has_get_sha {
            return Err(AdapterError::refused(
                None,
                "artifact_get_url and artifact_get_sha256 must be provided together",
            ));
        }
        if let Some(get_val) = request.payload.get("artifact_get_url") {
            let get_url = get_val
                .as_str()
                .ok_or_else(|| AdapterError::refused(None, "artifact_get_url must be a string"))?;
            validate_signed_artifact_url(get_url, "artifact_get_url")?;
        }
        if let Some(sha_val) = request.payload.get("artifact_get_sha256") {
            let sha = sha_val.as_str().ok_or_else(|| {
                AdapterError::refused(None, "artifact_get_sha256 must be a string")
            })?;
            if !is_lower_hex_sha256(sha) {
                return Err(AdapterError::refused(
                    None,
                    "artifact_get_sha256 must be 64 lowercase hex characters",
                ));
            }
        }
        let mut payload = serde_json::Map::new();
        for (key, value) in &request.payload {
            if matches!(
                key.as_str(),
                "repository"
                    | "enrolled_git_source"
                    | "base"
                    | "profile_hash"
                    | "stage_hash"
                    | "manifest"
                    | "stage"
                    | "sandbox_template"
                    | "artifact_put_url"
                    | "artifact_get_url"
                    | "artifact_get_sha256"
                    | "tier"
                    | "run_id"
                    | "task_kind"
                    | "regression_test"
                    | "regression_workspace"
            ) {
                payload.insert(key.clone(), value.clone());
            }
        }
        let mut input = VerifierRequest {
            head: request.head.clone(),
            phase: request.phase,
            target_id: request.target_id.clone(),
            expected_stages: request.expected_stages.clone(),
            part: request.part,
            browser: request.browser.clone(),
            attempt: request.attempt,
            round: request.round,
            generation: request.generation,
            result_format: None,
            payload,
        };
        // The identity covers run, attempt, gate, stage, template, input artifact digest,
        // revision and policy. Ephemeral signed artifact URLs (which carry expiry timestamps)
        // are excluded from the task_id hash so a restarted controller derives the exact same
        // claim name and adopts/replays cleanly.
        let put_url = input.payload.remove("artifact_put_url");
        let get_url = input.payload.remove("artifact_get_url");
        let digest = Sha256::digest(json!(&input).to_string().as_bytes());
        if let Some(value) = put_url {
            input.payload.insert("artifact_put_url".to_owned(), value);
        }
        if let Some(value) = get_url {
            input.payload.insert("artifact_get_url".to_owned(), value);
        }
        Ok(Self {
            task_id: format!("verify-{}-0", hex::encode(&digest[..12])),
            repository_url,
            request: input,
        })
    }

    /// Optional per-stage `SandboxTemplate` / `SandboxWarmPool` name requested by this task.
    pub fn sandbox_template(&self) -> Option<&str> {
        self.request
            .payload
            .get("sandbox_template")
            .and_then(Value::as_str)
    }

    /// Optional single-stage key requested by this task.
    pub fn stage(&self) -> Option<&str> {
        self.request.payload.get("stage").and_then(Value::as_str)
    }

    /// The identity part of the task ID, shared by every dispatch.
    fn prefix(&self) -> &str {
        task_prefix(&self.task_id)
    }

    fn with_task_id(&self, task_id: String) -> Self {
        let mut task = self.clone();
        task.task_id = task_id;
        task
    }

    #[cfg(test)]
    fn dispatch(&self, n: u32) -> Self {
        self.with_task_id(format!("{}-{n}", self.prefix()))
    }

    /// Ownership labels for the claim. Recovery adopts a claim only when every
    /// label matches the durable intent.
    pub fn labels(&self) -> BTreeMap<String, String> {
        let text = |key: &str| {
            self.request
                .payload
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
        };
        let (owner, repo) = text("repository").split_once('/').unwrap_or_default();
        let head = &self.request.head[..self.request.head.len().min(12)];
        let attempt = self.request.attempt.unwrap_or_default().to_string();
        let intent = self.prefix().trim_start_matches("verify-");
        let mut labels: BTreeMap<String, String> = [
            ("owner", owner),
            ("repo", repo),
            ("head", head),
            ("run", text("run_id")),
            ("attempt", attempt.as_str()),
            ("gate", self.request.phase.as_str()),
            ("intent", intent),
        ]
        .into_iter()
        .map(|(key, value)| (format!("{LABEL_PREFIX}{key}"), label_value(value)))
        .collect();
        if let Some(stage) = self.stage() {
            labels.insert(format!("{LABEL_PREFIX}stage"), label_value(stage));
        }
        if let Some(template) = self.sandbox_template() {
            labels.insert(format!("{LABEL_PREFIX}template"), label_value(template));
        }
        labels
    }

    /// Bind the existing control record to this claim and its exact base policy.
    pub fn receipt(&self, control: Value) -> Value {
        json!({
            "task_id":self.task_id, "base": self.request.payload["base"],
            "stage_hash": self.request.payload["stage_hash"],
            "profile_hash": self.request.payload["profile_hash"], "control":control
        })
    }

    fn validate(&self, result: &SandboxResult) -> AdapterResult<VerificationOutcome> {
        if result.message.len() > MAX_CONTROL_RECORD_BYTES {
            return Err(AdapterError::malformed("oversized sandbox result"));
        }
        let receipt: Value = serde_json::from_str(&result.message)
            .map_err(|_| AdapterError::malformed("missing or malformed sandbox result"))?;
        let Some(obj) = receipt.as_object() else {
            return Err(AdapterError::malformed(
                "sandbox result belongs to another claim or policy",
            ));
        };
        let expected_base = self.request.payload.get("base").unwrap_or(&Value::Null);
        let expected_stage_hash = self
            .request
            .payload
            .get("stage_hash")
            .unwrap_or(&Value::Null);
        let expected_profile_hash = self
            .request
            .payload
            .get("profile_hash")
            .unwrap_or(&Value::Null);
        let Some(control) = obj.get("control") else {
            return Err(AdapterError::malformed(
                "sandbox result belongs to another claim or policy",
            ));
        };
        if obj.len() != 5
            || obj.get("task_id").and_then(Value::as_str) != Some(self.task_id.as_str())
            || obj.get("base") != Some(expected_base)
            || obj.get("stage_hash") != Some(expected_stage_hash)
            || obj.get("profile_hash") != Some(expected_profile_hash)
        {
            return Err(AdapterError::malformed(
                "sandbox result belongs to another claim or policy",
            ));
        }
        // A worker cannot reference bytes in a controller log. Validate
        // against an empty cursor both live and during recovery.
        let mut evidence = parse_control_record_without_log(
            control.to_string().as_bytes(),
            &self.request,
            result.exit_code,
        )?;
        if evidence.passed {
            Ok(VerificationOutcome::Passed(Some(evidence)))
        } else {
            evidence.tail = format!(
                "Sandbox verification failed at {}",
                evidence.failed_stage.as_deref().unwrap_or("unknown stage")
            );
            Ok(VerificationOutcome::StageFailed(evidence))
        }
    }

    fn owns(&self, handle: &WorkerTaskHandle, create: &SandboxCreate) -> bool {
        handle.task_id == self.task_id
            && handle.claim_name == format!("worker-{}", self.task_id)
            && !handle.namespace.is_empty()
            && handle.namespace == create.namespace
            && handle
                .claim_uid
                .as_deref()
                .is_some_and(|uid| !uid.is_empty())
    }
}

pub enum SandboxPoll {
    Active(SandboxPlacement),
    Finished(SandboxResult),
}

/// Kubernetes supplies the process exit code independently of the result bytes.
pub struct SandboxResult {
    pub exit_code: i32,
    pub message: String,
    pub worker: Option<String>,
    pub node_name: Option<String>,
}

/// Writes must acknowledge a durable local commit. An unknown outcome must
/// return an error so the worker remains available for reconciliation.
#[async_trait]
pub trait SandboxJournal: Send + Sync {
    async fn record(&self, attempt: &SandboxAttempt, update: SandboxUpdate) -> AdapterResult<()>;
    async fn pending(
        &self,
        after: PendingSandboxCursor,
    ) -> AdapterResult<Vec<PendingSandboxClaimItem>>;
    /// Every dispatch of one verification identity, in dispatch order.
    async fn dispatches(
        &self,
        prefix: &str,
    ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>>;
}

fn task_prefix(id: &str) -> &str {
    id.rsplit_once('-').map_or(id, |(prefix, _)| prefix)
}

pub struct RemoteSandboxVerifier {
    backend: Arc<dyn RemoteExecutionBackend>,
    template: String,
    allowed_templates: BTreeSet<String>,
    journal: Arc<dyn SandboxJournal>,
    active: Mutex<BTreeMap<String, Weak<Operation>>>,
    cursor: AtomicI64,
}

/// Serialize decisions for one verification identity, across all dispatches.
/// A foreground request interrupts only the sweep's read-only network calls.
/// Never interrupt an in-flight journal write or UID-bound cleanup.
#[derive(Default)]
struct Operation {
    serial: tokio::sync::Mutex<()>,
    foreground: CancellationToken,
    stop: CancellationToken,
}

/// What to do for one verification identity, decided from durable receipts.
enum Plan {
    Fresh(SandboxTask),
    /// An earlier dispatch is unfinished: a crashed owner, or an intent whose
    /// create outcome is still unknown. Resume it instead of dispatching.
    Adopt(SandboxTask, Box<SandboxAttempt>),
    /// The attempt already has a conclusive receipt. Never dispatch again.
    Replay(SandboxCompletion),
}

enum Lookup {
    Found(WorkerTaskHandle),
    Absent,
    /// The stable name is held by a claim this intent does not own.
    Foreign,
    Unknown(AdapterError),
}

fn now_ns() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp_nanos() as i64
}

fn cancelled() -> AdapterError {
    AdapterError::Cancelled {
        operation: "sandbox verification".into(),
    }
}

fn expired() -> AdapterError {
    AdapterError::unavailable("sandbox verification expired")
}

fn deferral_backoff(deferrals: u32) -> Duration {
    DEFERRAL_BASE
        .saturating_mul(1 << deferrals.min(5))
        .min(DEFERRAL_MAX)
}

/// The API server refused the create, so no claim can exist.
fn definite_rejection(err: &AdapterError) -> bool {
    err.is_refused() || matches!(err.status_code(), Some(422 | 429))
}

/// Namespace quota or API throttling: wait for capacity. Any other refusal
/// (RBAC, invalid template or request) needs an owner.
fn capacity_signal(err: &AdapterError) -> bool {
    match err {
        AdapterError::Refused {
            status: Some(403),
            message,
        } => message.contains("exceeded quota"),
        AdapterError::Refused { .. }
        | AdapterError::Conflict {
            status: Some(422), ..
        } => false,
        _ => true,
    }
}

fn replay(completion: &SandboxCompletion) -> AdapterResult<VerificationOutcome> {
    let evidence: VerificationEvidence = completion
        .evidence
        .clone()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(|| AdapterError::malformed("stored sandbox evidence is unreadable"))?;
    Ok(match completion.outcome {
        SandboxDisposition::Passed => VerificationOutcome::Passed(Some(evidence)),
        _ => VerificationOutcome::StageFailed(evidence),
    })
}

impl RemoteSandboxVerifier {
    pub fn new(
        backend: Arc<dyn RemoteExecutionBackend>,
        template: &str,
        journal: Arc<dyn SandboxJournal>,
    ) -> AdapterResult<Self> {
        validate_k8s_dns_label(template, "remote_verifier_template")?;
        Ok(Self {
            backend,
            template: template.to_owned(),
            allowed_templates: BTreeSet::new(),
            journal,
            active: Mutex::default(),
            cursor: AtomicI64::new(PendingSandboxCursor::start().0),
        })
    }

    /// Enforce an explicit allowlist of `SandboxTemplate` / `SandboxWarmPool` names.
    /// When configured, any task requesting a `sandbox_template` outside this set is refused.
    pub fn with_allowed_templates<I, S>(mut self, templates: I) -> AdapterResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut allowed = BTreeSet::new();
        for raw in templates {
            let tmpl = raw.into();
            validate_k8s_dns_label(&tmpl, "sandbox_templates")?;
            allowed.insert(tmpl);
        }
        if !allowed.is_empty() {
            allowed.insert(self.template.clone());
        }
        self.allowed_templates = allowed;
        Ok(self)
    }

    fn resolve_template<'a>(&'a self, task: &'a SandboxTask) -> AdapterResult<&'a str> {
        let tmpl = task.sandbox_template().unwrap_or(self.template.as_str());
        validate_k8s_dns_label(tmpl, "sandbox_template")?;
        if tmpl != self.template.as_str() {
            if tmpl.contains("warmer") {
                return Err(AdapterError::refused(
                    None,
                    format!("sandbox_template `{tmpl}` is restricted to trusted main warmers"),
                ));
            }
            if !self.allowed_templates.contains(tmpl) {
                return Err(AdapterError::refused(
                    None,
                    format!("sandbox_template `{tmpl}` is not allowlisted"),
                ));
            }
        }
        Ok(tmpl)
    }

    fn operation(&self, prefix: &str) -> Arc<Operation> {
        let mut active = self.active.lock().unwrap_or_else(|p| p.into_inner());
        active.retain(|_, op| op.strong_count() != 0);
        if let Some(op) = active.get(prefix).and_then(Weak::upgrade) {
            return op;
        }
        let op = Arc::new(Operation::default());
        active.insert(prefix.to_owned(), Arc::downgrade(&op));
        op
    }

    /// Choose the dispatch for this identity from its durable receipts.
    /// Returns the plan and the number of consecutive capacity deferrals.
    async fn plan(&self, base: &SandboxTask) -> AdapterResult<(Plan, u32)> {
        let expected_template = self.resolve_template(base)?;
        let prefix = base.prefix();
        let prior = self.journal.dispatches(&format!("{prefix}-")).await?;
        let (mut losses, mut deferrals) = (0, 0);
        for n in 0..MAX_DISPATCHES {
            let task_id = format!("{prefix}-{n}");
            let Some((attempt, result)) = prior.iter().find(|(a, _)| a.task_id == task_id) else {
                return Ok((Plan::Fresh(base.with_task_id(task_id)), deferrals));
            };
            // A historical result under a different pool or namespace cannot
            // authorize this configuration. Leave live old claims to recovery
            // and never reuse their dispatch numbers.
            if !attempt.create.as_ref().is_some_and(|create| {
                create.namespace == self.backend.verifier_namespace()
                    && create.template == expected_template
            }) {
                if result.is_none() {
                    return Err(AdapterError::refused(
                        None,
                        "Pending verifier claim belongs to a previous sandbox configuration",
                    ));
                }
                continue;
            }
            match result.as_ref().map(|r| r.outcome) {
                None => {
                    return Ok((
                        Plan::Adopt(base.with_task_id(task_id), Box::new(attempt.clone())),
                        deferrals,
                    ));
                }
                Some(SandboxDisposition::Passed | SandboxDisposition::StageFailed) => {
                    let completion = result.clone().expect("conclusive receipt");
                    return Ok((Plan::Replay(completion), deferrals));
                }
                Some(SandboxDisposition::Deferred) => deferrals += 1,
                Some(SandboxDisposition::InfraLoss) => (losses, deferrals) = (losses + 1, 0),
                Some(SandboxDisposition::Cancelled) => deferrals = 0,
            }
            if losses >= MAX_INFRA_LOSSES {
                return Err(AdapterError::refused(
                    None,
                    format!("Sandbox infrastructure was lost {losses} times for this verification attempt"),
                ));
            }
        }
        Err(AdapterError::refused(
            None,
            "Sandbox dispatch budget exhausted for this verification attempt",
        ))
    }

    async fn lookup(&self, task: &SandboxTask, attempt: &SandboxAttempt) -> Lookup {
        let Some(create) = &attempt.create else {
            // No proof of ownership for an unbound legacy intent.
            return Lookup::Foreign;
        };
        let deadline =
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(attempt.lease_expires_at_ns))
                .expect("an i64 nanosecond timestamp fits in OffsetDateTime");
        let find = self.backend.find_verifier(create, task, deadline);
        match tokio::time::timeout(LOOKUP_TIMEOUT, find).await {
            Ok(Ok(Some(handle))) if task.owns(&handle, create) => Lookup::Found(handle),
            Ok(Ok(Some(_))) => Lookup::Foreign,
            Ok(Ok(None)) => Lookup::Absent,
            Ok(Err(err)) if err.is_conflict() => Lookup::Foreign,
            Ok(Err(err)) => Lookup::Unknown(err),
            Err(_) => Lookup::Unknown(AdapterError::unavailable("verifier claim lookup timed out")),
        }
    }

    async fn cleanup(&self, attempt: &SandboxAttempt) {
        let Some(handle) = &attempt.claim else { return };
        // Failed DELETEs and unknown release commits stay on the retry list.
        if matches!(
            tokio::time::timeout(Duration::from_secs(5), self.backend.cancel_verifier(handle))
                .await,
            Ok(Ok(()))
        ) {
            let _ = self.journal.record(attempt, SandboxUpdate::Released).await;
        }
    }

    /// Commit the terminal record, then release the claim. Infrastructure
    /// outcomes become [`AdapterError::SandboxInfra`], never stage evidence.
    async fn finish(
        &self,
        attempt: &SandboxAttempt,
        task: &SandboxTask,
        result: AdapterResult<SandboxResult>,
        deferrals: u32,
    ) -> AdapterResult<VerificationOutcome> {
        let at = now_ns();
        let result = if attempt.cancel_requested {
            Err(cancelled())
        } else {
            result
        };
        let observed = result.as_ref().ok();
        let mut completion = SandboxCompletion {
            outcome: SandboxDisposition::InfraLoss,
            observed_at_ns: at,
            worker: observed.and_then(|r| r.worker.clone()),
            node_name: observed.and_then(|r| r.node_name.clone()),
            exit_code: observed.map(|r| r.exit_code),
            evidence: None,
        };
        let outcome = result.and_then(|r| {
            if at >= attempt.lease_expires_at_ns {
                return Err(expired());
            }
            task.validate(&r)
        });
        let outcome = match outcome {
            Ok(VerificationOutcome::Passed(Some(ref ev))) => {
                completion.outcome = SandboxDisposition::Passed;
                completion.evidence = Some(json!(ev));
                outcome
            }
            Ok(VerificationOutcome::StageFailed(ref ev)) => {
                completion.outcome = SandboxDisposition::StageFailed;
                completion.evidence = Some(json!(ev));
                outcome
            }
            Ok(VerificationOutcome::Passed(None)) => Err(AdapterError::SandboxInfra {
                retry_after: INFRA_RETRY,
                message: "Sandbox infrastructure loss: missing sandbox evidence".into(),
            }),
            Err(err @ AdapterError::Cancelled { .. }) => {
                completion.outcome = SandboxDisposition::Cancelled;
                Err(err)
            }
            Err(err) if attempt.claim.is_none() && !matches!(err, AdapterError::SandboxLost(_)) => {
                completion.outcome = SandboxDisposition::Deferred;
                if capacity_signal(&err) {
                    Err(AdapterError::SandboxInfra {
                        retry_after: deferral_backoff(deferrals),
                        message: format!(
                            "Waiting for sandbox capacity, no claim was created: {err}"
                        ),
                    })
                } else {
                    Err(err)
                }
            }
            Err(err) => Err(AdapterError::SandboxInfra {
                retry_after: INFRA_RETRY,
                message: format!("Sandbox infrastructure loss, not a verification failure: {err}"),
            }),
        };
        self.journal
            .record(attempt, SandboxUpdate::Finished(completion))
            .await?;
        self.cleanup(attempt).await;
        outcome
    }

    async fn note_cancellation(
        &self,
        attempt: &mut SandboxAttempt,
        cancel: &CancellationToken,
    ) -> AdapterResult<()> {
        if cancel.is_cancelled() && !attempt.cancel_requested {
            attempt.cancel_requested = true;
            self.journal
                .record(attempt, SandboxUpdate::CancelRequested)
                .await?;
        }
        Ok(())
    }

    /// Resume an adopted dispatch or create its claim, then supervise it.
    async fn dispatch(
        &self,
        task: SandboxTask,
        adopted: Option<SandboxAttempt>,
        limits: VerifierLimits,
        cancel: CancellationToken,
        deferrals: u32,
    ) -> AdapterResult<VerificationOutcome> {
        let resumed = adopted.is_some();
        let resolved_template = self.resolve_template(&task)?.to_owned();
        let mut attempt = match adopted {
            Some(attempt) => attempt,
            None => {
                let started = now_ns();
                let attempt = SandboxAttempt {
                    task_id: task.task_id.clone(),
                    request: json!(task.request),
                    started_at_ns: started,
                    cancel_requested: false,
                    create: Some(SandboxCreate {
                        marker: uuid::Uuid::new_v4(),
                        namespace: self.backend.verifier_namespace().to_owned(),
                        template: resolved_template,
                    }),
                    lease_expires_at_ns: started
                        .saturating_add(limits.timeout.as_nanos().min(i64::MAX as u128) as i64),
                    claim: None,
                    claimed_at_ns: None,
                };
                // Durable intent before the create request leaves the owner.
                self.journal.record(&attempt, SandboxUpdate::Intent).await?;
                attempt
            }
        };
        let deadline =
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(attempt.lease_expires_at_ns))
                .map_err(|_| AdapterError::malformed("invalid sandbox lease"))?;
        let remaining = (deadline - OffsetDateTime::now_utc())
            .try_into()
            .unwrap_or(Duration::ZERO);
        let timer = tokio::time::sleep(remaining);
        tokio::pin!(timer);
        if attempt.claim.is_none() {
            let found = if resumed {
                // Never POST from a replay. A 404 can race an in-flight create
                // from the previous process. Keep the original name and lease.
                self.note_cancellation(&mut attempt, &cancel).await?;
                self.lookup(&task, &attempt).await
            } else {
                let create = attempt.create.as_ref().expect("fresh create intent");
                let spawn = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(cancelled()),
                    _ = &mut timer => Err(expired()),
                    result = self.backend.spawn_verifier(create, &task, deadline) => result,
                };
                match spawn {
                    Ok(handle) if task.owns(&handle, create) => Lookup::Found(handle),
                    Err(err) if definite_rejection(&err) => {
                        return self.finish(&attempt, &task, Err(err), deferrals).await;
                    }
                    _ => {
                        // Persist cancellation before a second network call.
                        self.note_cancellation(&mut attempt, &cancel).await?;
                        self.lookup(&task, &attempt).await
                    }
                }
            };
            self.note_cancellation(&mut attempt, &cancel).await?;
            match found {
                Lookup::Found(handle) => {
                    attempt.claimed_at_ns = Some(now_ns());
                    attempt.claim = Some(handle);
                    self.journal
                        .record(&attempt, SandboxUpdate::Claimed)
                        .await?;
                }
                Lookup::Unknown(_) | Lookup::Absent if attempt.cancel_requested => {
                    // Reconciliation will still search for a late claim.
                    return Err(cancelled());
                }
                Lookup::Unknown(err) => {
                    return Err(AdapterError::SandboxInfra {
                        retry_after: INFRA_RETRY,
                        message: format!(
                            "Sandbox claim lookup failed, retaining pending intent: {err}"
                        ),
                    })
                }
                Lookup::Absent if now_ns() < attempt.lease_expires_at_ns => {
                    return Err(AdapterError::SandboxInfra {
                        retry_after: INFRA_RETRY,
                        message: "Sandbox create outcome unknown, awaiting the original claim"
                            .into(),
                    });
                }
                Lookup::Absent | Lookup::Foreign => {
                    let cause =
                        AdapterError::SandboxLost("verifier claim absent at expiry or foreign");
                    return self.finish(&attempt, &task, Err(cause), deferrals).await;
                }
            }
        }
        if attempt.cancel_requested {
            return self
                .finish(&attempt, &task, Err(cancelled()), deferrals)
                .await;
        }
        let handle = attempt.claim.clone().expect("bound claim");
        let claimed_at = attempt.claimed_at_ns.unwrap_or(attempt.started_at_ns);
        let provision_by = claimed_at.saturating_add(
            PROVISION_TIMEOUT
                .min(limits.timeout / 2)
                .as_nanos()
                .min(i64::MAX as u128) as i64,
        );
        let poll = async {
            let mut previous: Option<(SandboxPlacement, i64)> = None;
            let mut provisioned = false;
            loop {
                let mut cursor = crate::cluster::VerifierCursor::default();
                match self.backend.observe_verifier(&handle, &mut cursor).await {
                    Ok(SandboxPoll::Finished(result)) => return Ok(result),
                    Err(err @ AdapterError::SandboxLost(_)) => return Err(err),
                    Ok(SandboxPoll::Active(placement)) => {
                        let observed_at_ns = now_ns();
                        provisioned |= placement.running;
                        let changed = previous.as_ref().is_none_or(|(last, at)| {
                            last != &placement
                                || observed_at_ns.saturating_sub(*at) >= PLACEMENT_REFRESH_NS
                        });
                        // Observation failures must not turn into terminal verification evidence.
                        if changed
                            && self
                                .journal
                                .record(
                                    &attempt,
                                    SandboxUpdate::Observed {
                                        placement: placement.clone(),
                                        observed_at_ns,
                                    },
                                )
                                .await
                                .is_ok()
                        {
                            previous = Some((placement, observed_at_ns));
                        }
                        if !provisioned && observed_at_ns >= provision_by {
                            return Err(AdapterError::SandboxLost(
                                "verifier provisioning deadline exceeded",
                            ));
                        }
                    }
                    Err(_) => {}
                }
                let retry = limits.poll_interval.max(Duration::from_secs(1));
                let now = now_ns();
                let mut next = previous.as_ref().map_or(retry, |(_, last)| {
                    let due = last.saturating_add(PLACEMENT_REFRESH_NS);
                    Duration::from_nanos(due.saturating_sub(now).max(0) as u64)
                });
                if !provisioned {
                    next = next.min(Duration::from_nanos(
                        provision_by.saturating_sub(now).max(0) as u64,
                    ));
                }
                // An overdue observation can fail to persist. Back off instead
                // of spinning until the journal or API recovers.
                if next.is_zero() {
                    next = retry;
                }
                self.backend
                    .wait_for_change(&handle, cursor, retry, next)
                    .await;
            }
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(cancelled()),
            _ = &mut timer => Err(expired()),
            result = poll => result,
        };
        self.note_cancellation(&mut attempt, &cancel).await?;
        self.finish(&attempt, &task, result, deferrals).await
    }
}

#[async_trait]
impl Verifier for RemoteSandboxVerifier {
    async fn probe(&self, _: &str) -> AdapterResult<Option<Value>> {
        Ok(Some(json!({"protocol":2, "stages":true})))
    }

    async fn reconcile(&self) -> AdapterResult<()> {
        // One bounded page per sweep. Never create a claim, post status or
        // promote an interrupted run during replay.
        let after = PendingSandboxCursor(self.cursor.load(Ordering::Acquire));
        let pending = self.journal.pending(after).await?;
        if pending.is_empty() {
            self.cursor
                .store(PendingSandboxCursor::start().0, Ordering::Release);
        }
        for item in pending {
            self.cursor.store(item.cursor().0, Ordering::Release);
            let (mut attempt, committed) = match item {
                PendingSandboxClaimItem::Valid(claim) => (claim.attempt, claim.committed),
                PendingSandboxClaimItem::Invalid(invalid) => {
                    eprintln!(
                        "warning: skipping invalid pending sandbox receipt `{}` (cursor {}) during reconciliation: {}",
                        invalid.task_id, invalid.cursor.0, invalid.error
                    );
                    continue;
                }
            };
            let op = self.operation(task_prefix(&attempt.task_id));
            let Ok(_guard) = op.serial.try_lock() else {
                continue;
            };
            if op.foreground.is_cancelled() {
                continue;
            }
            if committed {
                self.cleanup(&attempt).await;
                continue;
            }
            let Ok(request) = serde_json::from_value(attempt.request.clone()) else {
                eprintln!(
                    "warning: skipping pending sandbox receipt `{}` with invalid verifier request during reconciliation",
                    attempt.task_id
                );
                continue;
            };
            let Ok(mut task) = SandboxTask::new(&request) else {
                eprintln!(
                    "warning: skipping pending sandbox receipt `{}` with invalid sandbox task during reconciliation",
                    attempt.task_id
                );
                continue;
            };
            task.task_id.clone_from(&attempt.task_id);
            if attempt.claim.is_none() {
                // Interrupted between intent and binding: the create may or
                // may not have landed. Adopt only a claim this intent owns.
                let found = tokio::select! {
                    biased;
                    _ = op.foreground.cancelled() => continue,
                    found = self.lookup(&task, &attempt) => found,
                };
                let cause = match found {
                    Lookup::Found(handle) => {
                        attempt.claimed_at_ns = Some(now_ns());
                        attempt.claim = Some(handle);
                        if self
                            .journal
                            .record(&attempt, SandboxUpdate::Claimed)
                            .await
                            .is_err()
                        {
                            continue;
                        }
                        None
                    }
                    Lookup::Absent if now_ns() < attempt.lease_expires_at_ns => continue,
                    Lookup::Absent => Some(AdapterError::SandboxLost(
                        "verifier claim absent at lease expiry",
                    )),
                    Lookup::Foreign => Some(AdapterError::SandboxLost(
                        "verifier claim name held by another owner",
                    )),
                    Lookup::Unknown(_) => continue,
                };
                if let Some(cause) = cause {
                    let _ = self.finish(&attempt, &task, Err(cause), 0).await;
                    continue;
                }
            }
            let handle = attempt
                .claim
                .clone()
                .ok_or_else(|| AdapterError::malformed("unbound sandbox claim"))?;
            let result = if attempt.cancel_requested {
                Err(cancelled())
            } else if now_ns() >= attempt.lease_expires_at_ns {
                Err(expired())
            } else {
                let observation = tokio::select! {
                    biased;
                    _ = op.foreground.cancelled() => continue,
                    observation = self.backend.poll_verifier(&handle) => observation,
                };
                match observation {
                    Ok(SandboxPoll::Active(placement)) => {
                        let _ = self
                            .journal
                            .record(
                                &attempt,
                                SandboxUpdate::Observed {
                                    placement,
                                    observed_at_ns: now_ns(),
                                },
                            )
                            .await;
                        continue;
                    }
                    Ok(SandboxPoll::Finished(result)) => Ok(result),
                    Err(err @ AdapterError::SandboxLost(_)) => Err(err),
                    Err(_) => continue,
                }
            };
            // The outcome is historical only. A failed commit remains pending.
            let _ = self.finish(&attempt, &task, result, 0).await;
        }
        Ok(())
    }

    async fn run(
        &self,
        request: &VerifierRequest,
        log_path: &Path,
        limits: VerifierLimits,
        cancel: CancellationToken,
    ) -> AdapterResult<VerificationOutcome> {
        let base = SandboxTask::new(request)?;
        let op = self.operation(base.prefix());
        op.foreground.cancel();
        let run = async {
            // Re-read the journal after taking over from a sweep or another
            // caller, even when our cancellation arrived during backoff.
            let _guard = op.serial.lock().await;
            match self.plan(&base).await? {
                (Plan::Replay(_) | Plan::Fresh(_), _) if op.stop.is_cancelled() => Err(cancelled()),
                (Plan::Replay(completion), _) => replay(&completion),
                (Plan::Fresh(task), deferrals) => {
                    self.dispatch(task, None, limits, op.stop.clone(), deferrals)
                        .await
                }
                (Plan::Adopt(task, attempt), deferrals) => {
                    self.dispatch(task, Some(*attempt), limits, op.stop.clone(), deferrals)
                        .await
                }
            }
        };
        tokio::pin!(run);
        let outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                op.stop.cancel();
                run.await
            }
            result = &mut run => result,
        };
        if let Err(err) = &outcome {
            let action = match err {
                AdapterError::SandboxInfra { .. } => "deferred",
                AdapterError::Cancelled { .. } => "cancelled",
                _ => "failed",
            };
            RemoteCiVerifier::append_log(
                log_path,
                &format!("Sandbox verification {action}: {err}"),
            );
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{WorkerClaimSummary, WorkerTaskRequest};
    use std::sync::atomic::{AtomicBool, Ordering};

    // One persisted attempt, interrupted while the background sweep is reading
    // either the claim (unbound) or the pod (bound).
    struct Recovery {
        task: SandboxTask,
        handle: WorkerTaskHandle,
        row: Mutex<(SandboxAttempt, Option<SandboxCompletion>)>,
        first_read: AtomicBool,
        released: AtomicBool,
    }

    impl Recovery {
        fn new(bound: bool) -> Arc<Self> {
            let request = serde_json::from_value(json!({
                "repository":"example/demo", "head":"a".repeat(40), "base":"b".repeat(40),
                "stage_hash":"c".repeat(64), "profile_hash":"d".repeat(64),
                "expected_stages":["unit"], "attempt":1, "run_id":"run"
            }))
            .unwrap();
            let task = SandboxTask::new(&request).unwrap();
            let handle = WorkerTaskHandle {
                claim_name: format!("worker-{}", task.task_id),
                task_id: task.task_id.clone(),
                claim_uid: Some("original".into()),
                sandbox_name: None,
                namespace: "kitchen".into(),
            };
            let at = now_ns();
            let attempt = SandboxAttempt {
                task_id: task.task_id.clone(),
                request: json!(task.request),
                started_at_ns: at,
                lease_expires_at_ns: at + 60_000_000_000,
                create: Some(SandboxCreate {
                    namespace: handle.namespace.clone(),
                    template: "checks".into(),
                    marker: uuid::Uuid::new_v4(),
                }),
                cancel_requested: false,
                claimed_at_ns: bound.then_some(at),
                claim: bound.then(|| handle.clone()),
            };
            Arc::new(Self {
                task,
                handle,
                row: Mutex::new((attempt, None)),
                first_read: AtomicBool::new(true),
                released: AtomicBool::new(false),
            })
        }

        async fn read(&self) {
            if self.first_read.swap(false, Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
        }
    }

    #[async_trait]
    impl SandboxJournal for Recovery {
        async fn record(
            &self,
            attempt: &SandboxAttempt,
            update: SandboxUpdate,
        ) -> AdapterResult<()> {
            let mut row = self.row.lock().unwrap();
            match update {
                SandboxUpdate::Claimed | SandboxUpdate::CancelRequested => row.0 = attempt.clone(),
                SandboxUpdate::Finished(result) => {
                    assert_eq!(&row.0, attempt);
                    assert!(row.1.replace(result).is_none());
                }
                SandboxUpdate::Released => assert!(self.released.load(Ordering::SeqCst)),
                _ => panic!("unexpected recovery update"),
            }
            Ok(())
        }

        async fn pending(
            &self,
            _: PendingSandboxCursor,
        ) -> AdapterResult<Vec<PendingSandboxClaimItem>> {
            Ok(vec![PendingSandboxClaimItem::valid(
                PendingSandboxCursor(1),
                self.row.lock().unwrap().0.clone(),
                false,
            )])
        }

        async fn dispatches(
            &self,
            _: &str,
        ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>> {
            Ok(vec![self.row.lock().unwrap().clone()])
        }
    }

    #[async_trait]
    impl RemoteExecutionBackend for Recovery {
        fn verifier_namespace(&self) -> &str {
            "kitchen"
        }
        async fn spawn_worker(&self, _: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
            unreachable!()
        }
        async fn worker_status(&self, _: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
            unreachable!()
        }
        async fn cancel_worker(&self, _: &str) -> AdapterResult<()> {
            unreachable!()
        }
        async fn spawn_verifier(
            &self,
            _: &SandboxCreate,
            _: &SandboxTask,
            _: OffsetDateTime,
        ) -> AdapterResult<WorkerTaskHandle> {
            panic!("recovery must never create a second claim")
        }

        async fn find_verifier(
            &self,
            _: &SandboxCreate,
            _: &SandboxTask,
            _: OffsetDateTime,
        ) -> AdapterResult<Option<WorkerTaskHandle>> {
            self.read().await;
            Ok(Some(self.handle.clone()))
        }

        async fn poll_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
            self.read().await;
            assert_eq!(handle, &self.handle);
            assert!(!self.row.lock().unwrap().0.cancel_requested);
            Ok(SandboxPoll::Finished(SandboxResult {
                worker: None,
                node_name: None,
                exit_code: 0,
                message: self
                    .task
                    .receipt(json!({
                        "head":self.task.request.head,"phase":self.task.request.phase,"passed":true
                    }))
                    .to_string(),
            }))
        }

        async fn cancel_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<()> {
            assert_eq!(handle, &self.handle);
            assert!(self.row.lock().unwrap().1.is_some());
            assert!(!self.released.swap(true, Ordering::SeqCst));
            Ok(())
        }
    }

    #[tokio::test]
    async fn sandbox_retry_and_cancellation_take_over_reconciliation() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        for (bound, cancel) in [(true, true), (false, true), (true, false), (false, false)] {
            let worker = Recovery::new(bound);
            let verifier =
                RemoteSandboxVerifier::new(worker.clone(), "checks", worker.clone()).unwrap();
            let token = CancellationToken::new();
            if cancel {
                token.cancel();
            }
            let retry = verifier.run(&worker.task.request, &log, VerifierLimits::default(), token);
            let (sweep, outcome) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(biased; verifier.reconcile(), retry)
            })
            .await
            .unwrap();
            sweep.unwrap();
            assert!(worker.released.load(Ordering::SeqCst));
            let (attempt, result) = worker.row.lock().unwrap().clone();
            assert_eq!(attempt.cancel_requested, cancel);
            if cancel {
                assert!(matches!(outcome, Err(AdapterError::Cancelled { .. })));
                assert_eq!(result.unwrap().outcome, SandboxDisposition::Cancelled);
            } else {
                assert!(
                    matches!(outcome, Ok(VerificationOutcome::Passed(_))),
                    "{outcome:?}"
                );
                assert_eq!(result.unwrap().outcome, SandboxDisposition::Passed);
                assert!(matches!(
                    verifier.plan(&worker.task).await.unwrap().0,
                    Plan::Replay(_)
                ));
                for changed in ["namespace", "template"] {
                    let mut other = attempt.clone();
                    let create = other.create.as_mut().unwrap();
                    if changed == "namespace" {
                        create.namespace = "other".into();
                    } else {
                        create.template = "other".into();
                    }
                    worker.row.lock().unwrap().0 = other;
                    let next = verifier.plan(&worker.task).await.unwrap().0;
                    assert!(
                        matches!(next, Plan::Fresh(task) if task.task_id == worker.task.dispatch(1).task_id)
                    );
                }
            }
        }
    }

    #[test]
    fn sandbox_task_resolves_per_stage_template_labels_and_artifact_urls() {
        let key = b"super-secret-hmac-key";
        let sha = "e".repeat(64);
        let put_url = sign_artifact_put_url(
            "http://artifact-proxy.order-up-ci.svc:8080",
            key,
            "run1/build/nextest.tar.zst",
            1_900_000_000,
        )
        .unwrap();
        let get_url = sign_artifact_get_url(
            "http://artifact-proxy.order-up-ci.svc:8080",
            key,
            "run1/build/nextest.tar.zst",
            &sha,
            1_900_000_000,
        )
        .unwrap();
        assert!(!put_url.contains("super-secret-hmac-key"));
        assert!(!get_url.contains("super-secret-hmac-key"));

        let parsed_put = Url::parse(&put_url).unwrap();
        let put_sig = parsed_put
            .query_pairs()
            .find(|(k, _)| k == "sig")
            .unwrap()
            .1;
        assert!(verify_artifact_signature(
            key,
            "PUT",
            "run1/build/nextest.tar.zst",
            None,
            1_900_000_000,
            &put_sig,
            1_800_000_000,
        ));
        assert!(!verify_artifact_signature(
            key,
            "PUT",
            "run1/build/nextest.tar.zst",
            None,
            1_900_000_000,
            &put_sig,
            1_900_000_001,
        ));

        let req_a: VerifierRequest = serde_json::from_value(json!({
            "repository": "example/demo",
            "head": "a".repeat(40),
            "base": "b".repeat(40),
            "stage_hash": "c".repeat(64),
            "profile_hash": "d".repeat(64),
            "expected_stages": ["build"],
            "stage": "build",
            "sandbox_template": "ci-rust",
            "artifact_put_url": put_url,
            "aws_secret_access_key": "must-be-stripped",
            "attempt": 1,
            "run_id": "run1"
        }))
        .unwrap();
        let task_a = SandboxTask::new(&req_a).unwrap();
        assert_eq!(task_a.sandbox_template(), Some("ci-rust"));
        assert_eq!(task_a.stage(), Some("build"));
        assert!(!task_a.request.payload.contains_key("aws_secret_access_key"));
        assert!(task_a.request.payload.contains_key("artifact_put_url"));
        let labels = task_a.labels();
        assert_eq!(labels["order-up.dev/stage"], "build");
        assert_eq!(labels["order-up.dev/template"], "ci-rust");

        // Re-minting with a later expiry produces the EXACT same deterministic task_id.
        let put_url_later = sign_artifact_put_url(
            "http://artifact-proxy.order-up-ci.svc:8080",
            key,
            "run1/build/nextest.tar.zst",
            1_900_003_600,
        )
        .unwrap();
        let mut req_a2 = req_a.clone();
        req_a2
            .payload
            .insert("artifact_put_url".into(), json!(put_url_later));
        assert_eq!(task_a.task_id, SandboxTask::new(&req_a2).unwrap().task_id);

        // Changing stage or sandbox_template changes task_id.
        let req_b: VerifierRequest = serde_json::from_value(json!({
            "repository": "example/demo",
            "head": "a".repeat(40),
            "base": "b".repeat(40),
            "stage_hash": "c".repeat(64),
            "profile_hash": "d".repeat(64),
            "expected_stages": ["db-tests"],
            "stage": "db-tests",
            "sandbox_template": "ci-test-services",
            "artifact_get_url": get_url,
            "artifact_get_sha256": sha,
            "attempt": 1,
            "run_id": "run1"
        }))
        .unwrap();
        let task_b = SandboxTask::new(&req_b).unwrap();
        assert_ne!(task_a.task_id, task_b.task_id);

        // Reject missing artifact_get_sha256 or raw credentials in URL.
        let mut bad_no_sha = req_b.clone();
        bad_no_sha.payload.remove("artifact_get_sha256");
        assert!(SandboxTask::new(&bad_no_sha).is_err());

        let mut bad_creds = req_a.clone();
        bad_creds.payload.insert(
            "artifact_put_url".into(),
            json!("https://user:pass@artifact-proxy/v1/artifacts/x"),
        );
        assert!(SandboxTask::new(&bad_creds).is_err());

        let mut bad_aws = req_a.clone();
        bad_aws.payload.insert(
            "artifact_put_url".into(),
            json!("https://s3.amazonaws.com/bucket/key?AWSAccessKeyId=AKIA12345"),
        );
        assert!(SandboxTask::new(&bad_aws).is_err());

        // Validate control receipt with artifact_sha256 and timings_ms.
        let receipt = task_a
            .receipt(json!({
                "head": task_a.request.head,
                "phase": task_a.request.phase,
                "passed": true,
                "artifact_sha256": "f".repeat(64),
                "timings_ms": {
                    "git_fetch_ms": 120,
                    "git_checkout_ms": 35,
                    "mtime_normalize_ms": 18,
                    "seed_reflink_ms": 42,
                    "artifact_put_ms": 210
                }
            }))
            .to_string();
        let outcome = task_a
            .validate(&SandboxResult {
                exit_code: 0,
                message: receipt,
                worker: Some("pod-1".into()),
                node_name: Some("node-1".into()),
            })
            .unwrap();
        match outcome {
            VerificationOutcome::Passed(Some(ev)) => {
                assert_eq!(ev.artifact_sha256.as_deref(), Some("f".repeat(64).as_str()));
                assert_eq!(ev.timings_ms.get("git_fetch_ms"), Some(&120));
                assert_eq!(ev.timings_ms.get("seed_reflink_ms"), Some(&42));
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
    }

    #[tokio::test]
    async fn remote_sandbox_verifier_routes_per_stage_template_and_enforces_allowlist() {
        struct CaptureBackend {
            seen_templates: Mutex<Vec<String>>,
            rows: Mutex<Vec<(SandboxAttempt, Option<SandboxCompletion>)>>,
        }

        #[async_trait]
        impl SandboxJournal for CaptureBackend {
            async fn record(
                &self,
                attempt: &SandboxAttempt,
                update: SandboxUpdate,
            ) -> AdapterResult<()> {
                let mut rows = self.rows.lock().unwrap();
                match update {
                    SandboxUpdate::Intent => rows.push((attempt.clone(), None)),
                    SandboxUpdate::Claimed | SandboxUpdate::CancelRequested => {
                        if let Some((a, _)) =
                            rows.iter_mut().find(|(a, _)| a.task_id == attempt.task_id)
                        {
                            *a = attempt.clone();
                        }
                    }
                    SandboxUpdate::Finished(c) => {
                        if let Some((_, res)) =
                            rows.iter_mut().find(|(a, _)| a.task_id == attempt.task_id)
                        {
                            *res = Some(c);
                        }
                    }
                    SandboxUpdate::Observed { .. } | SandboxUpdate::Released => {}
                }
                Ok(())
            }
            async fn pending(
                &self,
                _: PendingSandboxCursor,
            ) -> AdapterResult<Vec<PendingSandboxClaimItem>> {
                Ok(Vec::new())
            }
            async fn dispatches(
                &self,
                prefix: &str,
            ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>> {
                Ok(self
                    .rows
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(a, _)| a.task_id.starts_with(prefix))
                    .cloned()
                    .collect())
            }
        }

        #[async_trait]
        impl RemoteExecutionBackend for CaptureBackend {
            fn verifier_namespace(&self) -> &str {
                "order-up-ci"
            }
            async fn spawn_worker(&self, _: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
                unreachable!()
            }
            async fn worker_status(&self, _: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
                unreachable!()
            }
            async fn cancel_worker(&self, _: &str) -> AdapterResult<()> {
                unreachable!()
            }
            async fn spawn_verifier(
                &self,
                create: &SandboxCreate,
                task: &SandboxTask,
                _: OffsetDateTime,
            ) -> AdapterResult<WorkerTaskHandle> {
                self.seen_templates
                    .lock()
                    .unwrap()
                    .push(create.template.clone());
                Ok(WorkerTaskHandle {
                    claim_name: format!("worker-{}", task.task_id),
                    task_id: task.task_id.clone(),
                    namespace: create.namespace.clone(),
                    claim_uid: Some("uid-1".into()),
                    sandbox_name: Some("sb-1".into()),
                })
            }
            async fn poll_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
                let (attempt, _) = self
                    .rows
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(a, _)| a.task_id == handle.task_id)
                    .unwrap()
                    .clone();
                let req: VerifierRequest = serde_json::from_value(attempt.request).unwrap();
                let mut task = SandboxTask::new(&req).unwrap();
                task.task_id.clone_from(&attempt.task_id);
                Ok(SandboxPoll::Finished(SandboxResult {
                    worker: Some("pod-1".into()),
                    node_name: Some("node-1".into()),
                    exit_code: 0,
                    message: task
                        .receipt(json!({
                            "head": req.head,
                            "phase": req.phase,
                            "passed": true
                        }))
                        .to_string(),
                }))
            }
            async fn cancel_verifier(&self, _: &WorkerTaskHandle) -> AdapterResult<()> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("sandbox.log");
        let backend = Arc::new(CaptureBackend {
            seen_templates: Mutex::new(Vec::new()),
            rows: Mutex::new(Vec::new()),
        });
        let verifier = RemoteSandboxVerifier::new(backend.clone(), "ci-rust", backend.clone())
            .unwrap()
            .with_allowed_templates(["ci-rust", "ci-test-services"])
            .unwrap();

        let allowed_req: VerifierRequest = serde_json::from_value(json!({
            "repository": "example/demo",
            "head": "a".repeat(40),
            "base": "b".repeat(40),
            "stage_hash": "c".repeat(64),
            "profile_hash": "d".repeat(64),
            "expected_stages": ["db"],
            "stage": "db",
            "sandbox_template": "ci-test-services",
            "attempt": 1,
            "run_id": "run-tmpl"
        }))
        .unwrap();
        let outcome = verifier
            .run(
                &allowed_req,
                &log,
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(matches!(outcome, VerificationOutcome::Passed(_)));
        assert_eq!(
            *backend.seen_templates.lock().unwrap(),
            vec!["ci-test-services".to_owned()]
        );

        // Non-allowlisted template must be refused before any claim is created.
        let mut denied_req = allowed_req.clone();
        denied_req
            .payload
            .insert("sandbox_template".into(), json!("ci-untrusted"));
        let err = verifier
            .run(
                &denied_req,
                &log,
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(err.is_refused(), "{err:?}");
        assert_eq!(backend.seen_templates.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn reconcile_skips_invalid_pending_receipt_and_advances_cursor_for_siblings() {
        use order_up_core::sandbox::InvalidPendingSandboxClaim;

        struct SandwichBackend {
            items: Mutex<Vec<PendingSandboxClaimItem>>,
            page_size: usize,
            seen_cursors: Mutex<Vec<PendingSandboxCursor>>,
            cancelled: Mutex<Vec<String>>,
            released: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl SandboxJournal for SandwichBackend {
            async fn record(
                &self,
                attempt: &SandboxAttempt,
                update: SandboxUpdate,
            ) -> AdapterResult<()> {
                if matches!(update, SandboxUpdate::Released) {
                    self.released.lock().unwrap().push(attempt.task_id.clone());
                }
                Ok(())
            }

            async fn pending(
                &self,
                after: PendingSandboxCursor,
            ) -> AdapterResult<Vec<PendingSandboxClaimItem>> {
                self.seen_cursors.lock().unwrap().push(after);
                let released = self.released.lock().unwrap();
                Ok(self
                    .items
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|item| {
                        item.cursor() > after && !released.iter().any(|id| id == item.task_id())
                    })
                    .take(self.page_size)
                    .cloned()
                    .collect())
            }

            async fn dispatches(
                &self,
                _: &str,
            ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>> {
                Ok(Vec::new())
            }
        }

        #[async_trait]
        impl RemoteExecutionBackend for SandwichBackend {
            fn verifier_namespace(&self) -> &str {
                "order-up-ci"
            }
            async fn spawn_worker(&self, _: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
                unreachable!()
            }
            async fn worker_status(&self, _: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
                unreachable!()
            }
            async fn cancel_worker(&self, _: &str) -> AdapterResult<()> {
                unreachable!()
            }
            async fn spawn_verifier(
                &self,
                _: &SandboxCreate,
                _: &SandboxTask,
                _: OffsetDateTime,
            ) -> AdapterResult<WorkerTaskHandle> {
                unreachable!()
            }
            async fn poll_verifier(&self, _: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
                unreachable!()
            }
            async fn cancel_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<()> {
                self.cancelled.lock().unwrap().push(handle.task_id.clone());
                Ok(())
            }
        }

        let committed_claim = |cursor: i64, task_id: &str, uid: &str| {
            PendingSandboxClaimItem::valid(
                PendingSandboxCursor(cursor),
                SandboxAttempt {
                    task_id: task_id.to_owned(),
                    request: json!({}),
                    started_at_ns: 100,
                    lease_expires_at_ns: 1_000,
                    create: None,
                    cancel_requested: false,
                    claim: Some(WorkerTaskHandle {
                        claim_name: format!("worker-{task_id}"),
                        task_id: task_id.to_owned(),
                        namespace: "order-up-ci".to_owned(),
                        claim_uid: Some(uid.to_owned()),
                        sandbox_name: None,
                    }),
                    claimed_at_ns: Some(110),
                },
                true,
            )
        };
        let invalid_middle = PendingSandboxClaimItem::Invalid(InvalidPendingSandboxClaim {
            cursor: PendingSandboxCursor(2),
            task_id: "<non-utf8 rowid=2>".to_owned(),
            error: "corrupt stored receipt".to_owned(),
        });

        // Case 1: Invalid receipt sandwiched between two valid claims in the same page.
        let same_page = Arc::new(SandwichBackend {
            items: Mutex::new(vec![
                committed_claim(1, "verify-a-001", "uid-a"),
                invalid_middle.clone(),
                committed_claim(3, "verify-c-001", "uid-c"),
            ]),
            page_size: 16,
            seen_cursors: Mutex::new(Vec::new()),
            cancelled: Mutex::new(Vec::new()),
            released: Mutex::new(Vec::new()),
        });
        let verifier =
            RemoteSandboxVerifier::new(same_page.clone(), "ci-rust", same_page.clone()).unwrap();
        verifier.reconcile().await.unwrap();
        assert_eq!(
            *same_page.cancelled.lock().unwrap(),
            vec!["verify-a-001", "verify-c-001"]
        );
        assert_eq!(
            *same_page.released.lock().unwrap(),
            vec!["verify-a-001", "verify-c-001"]
        );
        assert_eq!(
            PendingSandboxCursor(verifier.cursor.load(Ordering::Acquire)),
            PendingSandboxCursor(3)
        );

        // Case 2: Page ends on the invalid receipt; next sweep cursor advances past it to sibling C.
        let across_pages = Arc::new(SandwichBackend {
            items: Mutex::new(vec![
                committed_claim(1, "verify-a-001", "uid-a"),
                invalid_middle,
                committed_claim(3, "verify-c-001", "uid-c"),
            ]),
            page_size: 2,
            seen_cursors: Mutex::new(Vec::new()),
            cancelled: Mutex::new(Vec::new()),
            released: Mutex::new(Vec::new()),
        });
        let paged_verifier =
            RemoteSandboxVerifier::new(across_pages.clone(), "ci-rust", across_pages.clone())
                .unwrap();
        paged_verifier.reconcile().await.unwrap();
        assert_eq!(*across_pages.released.lock().unwrap(), vec!["verify-a-001"]);
        assert_eq!(
            PendingSandboxCursor(paged_verifier.cursor.load(Ordering::Acquire)),
            PendingSandboxCursor(2)
        );

        paged_verifier.reconcile().await.unwrap();
        assert_eq!(
            *across_pages.released.lock().unwrap(),
            vec!["verify-a-001", "verify-c-001"]
        );
        assert_eq!(
            PendingSandboxCursor(paged_verifier.cursor.load(Ordering::Acquire)),
            PendingSandboxCursor(3)
        );
        assert_eq!(
            *across_pages.seen_cursors.lock().unwrap(),
            vec![PendingSandboxCursor::start(), PendingSandboxCursor(2)]
        );
    }
}
