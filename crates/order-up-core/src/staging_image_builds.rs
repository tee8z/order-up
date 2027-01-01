//! Strict domain contract for owner-approved staging image builds.
//!
//! Only two immutable build kinds are supported:
//! - `buzz_agent` -> `voltagecloud/ghost-kitchen`, `.github/workflows/images.yml`, `main`
//! - `private_worker` -> `voltagecloud/voltage-terraform`,
//!   `.github/workflows/build-private-staging-worker.yml`, `master`
//!
//! Arbitrary repositories, workflows, refs, inputs, or agent-supplied approval
//! booleans are rejected at the boundary. Evidence artifacts are strictly
//! attributed, bounded, sanitized, and held whenever scans are absent,
//! incomplete, or flagged. This module never performs promotion.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::error::{OrderUpError, Result};
use crate::expediter::parse_json_no_duplicate_keys;

pub const BUZZ_AGENT_REPOSITORY: &str = "voltagecloud/ghost-kitchen";
pub const BUZZ_AGENT_WORKFLOW: &str = ".github/workflows/images.yml";
pub const BUZZ_AGENT_REF_NAME: &str = "main";
pub const BUZZ_AGENT_GIT_REF: &str = "refs/heads/main";

pub const PRIVATE_WORKER_REPOSITORY: &str = "voltagecloud/voltage-terraform";
pub const PRIVATE_WORKER_WORKFLOW: &str = ".github/workflows/build-private-staging-worker.yml";
pub const PRIVATE_WORKER_REF_NAME: &str = "master";
pub const PRIVATE_WORKER_GIT_REF: &str = "refs/heads/master";

pub const EVIDENCE_ARTIFACT_NAME: &str = "staging-image-build-v1";
pub const EVIDENCE_FILENAME: &str = "staging-image-build-v1.json";
pub const EVIDENCE_SCHEMA_VERSION: u32 = 1;
pub const MAX_EVIDENCE_JSON_BYTES: usize = 64 * 1024;
pub const MAX_TAG_LEN: usize = 128;
pub const MAX_SEVERITY_KEYS: usize = 16;
pub const MAX_SEVERITY_KEY_LEN: usize = 32;
pub const CANONICAL_SEVERITY_KEYS: [&str; 6] = [
    "critical",
    "high",
    "medium",
    "low",
    "informational",
    "undefined",
];
pub const DEFAULT_APPROVAL_TTL_SECS: i64 = 600;
pub const MAX_APPROVAL_TTL_SECS: i64 = 3600;

/// Supported staging image build kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StagingImageBuildKind {
    BuzzAgent,
    PrivateWorker,
}

impl StagingImageBuildKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BuzzAgent => "buzz_agent",
            Self::PrivateWorker => "private_worker",
        }
    }

    pub fn from_column(raw: &str) -> Option<Self> {
        match raw {
            "buzz_agent" => Some(Self::BuzzAgent),
            "private_worker" => Some(Self::PrivateWorker),
            _ => None,
        }
    }

    pub fn repository(self) -> &'static str {
        match self {
            Self::BuzzAgent => BUZZ_AGENT_REPOSITORY,
            Self::PrivateWorker => PRIVATE_WORKER_REPOSITORY,
        }
    }

    pub fn workflow(self) -> &'static str {
        match self {
            Self::BuzzAgent => BUZZ_AGENT_WORKFLOW,
            Self::PrivateWorker => PRIVATE_WORKER_WORKFLOW,
        }
    }

    pub fn workflow_filename(self) -> &'static str {
        match self {
            Self::BuzzAgent => "images.yml",
            Self::PrivateWorker => "build-private-staging-worker.yml",
        }
    }

    pub fn ref_name(self) -> &'static str {
        match self {
            Self::BuzzAgent => BUZZ_AGENT_REF_NAME,
            Self::PrivateWorker => PRIVATE_WORKER_REF_NAME,
        }
    }

    pub fn git_ref(self) -> &'static str {
        match self {
            Self::BuzzAgent => BUZZ_AGENT_GIT_REF,
            Self::PrivateWorker => PRIVATE_WORKER_GIT_REF,
        }
    }
}

/// Exact 40-character lowercase ASCII hexadecimal SHA-1 (commit or tree).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct LowerHex40(String);

impl LowerHex40 {
    pub fn parse(raw: &str, field: &str) -> Result<Self> {
        if raw.len() == 40 && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            Ok(Self(raw.to_owned()))
        } else {
            Err(OrderUpError::InvalidInput(format!(
                "{field} must be exactly 40 lowercase hex characters"
            )))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Exact `sha256:` followed by 64 lowercase ASCII hexadecimal characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct Sha256Digest(String);

impl Sha256Digest {
    pub fn parse(raw: &str, field: &str) -> Result<Self> {
        let Some(hex_part) = raw.strip_prefix("sha256:") else {
            return Err(OrderUpError::InvalidInput(format!(
                "{field} must start with 'sha256:' followed by 64 lowercase hex characters"
            )));
        };
        if hex_part.len() == 64
            && hex_part
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            Ok(Self(raw.to_owned()))
        } else {
            Err(OrderUpError::InvalidInput(format!(
                "{field} must be 'sha256:' followed by 64 lowercase hex characters"
            )))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Canonical lowercase hyphenated UUID string (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct CanonicalUuid(String);

impl CanonicalUuid {
    pub fn parse(raw: &str, field: &str) -> Result<Self> {
        let parsed = Uuid::parse_str(raw).map_err(|_| {
            OrderUpError::InvalidInput(format!("{field} must be a canonical lowercase UUID"))
        })?;
        if parsed.is_nil() {
            return Err(OrderUpError::InvalidInput(format!(
                "{field} must be a non-nil canonical lowercase UUID"
            )));
        }
        let canonical = parsed.hyphenated().to_string();
        if raw != canonical {
            return Err(OrderUpError::InvalidInput(format!(
                "{field} must be a canonical lowercase hyphenated UUID"
            )));
        }
        Ok(Self(canonical))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Positive decimal run ID string (`[1-9][0-9]*`).
pub fn validate_decimal_run_id(raw: &str) -> Result<String> {
    if raw.is_empty()
        || raw.len() > 20
        || !raw.bytes().all(|b| b.is_ascii_digit())
        || raw.starts_with('0')
    {
        return Err(OrderUpError::InvalidInput(
            "run_id must be a positive decimal integer string".to_owned(),
        ));
    }
    raw.parse::<u64>().ok().filter(|&v| v > 0).ok_or_else(|| {
        OrderUpError::InvalidInput("run_id must be a positive decimal integer string".to_owned())
    })?;
    Ok(raw.to_owned())
}

/// Sanitized, bounded OCI image tag (`1..=128` ASCII `[A-Za-z0-9._-]`, not starting with `.` or `-`).
pub fn validate_image_tag(raw: &str) -> Result<String> {
    if raw.is_empty() || raw.len() > MAX_TAG_LEN {
        return Err(OrderUpError::InvalidInput(format!(
            "tag must be 1..={MAX_TAG_LEN} characters"
        )));
    }
    let first = raw.as_bytes()[0];
    if !first.is_ascii_alphanumeric() && first != b'_' {
        return Err(OrderUpError::InvalidInput(
            "tag must start with an ASCII alphanumeric character or '_'".to_owned(),
        ));
    }
    if !raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(OrderUpError::InvalidInput(
            "tag contains disallowed characters".to_owned(),
        ));
    }
    Ok(raw.to_owned())
}

/// Strict wire request payload accepted by staging image build endpoints.
///
/// Only `kind`, `expected_sha`, `request_id`, and private-worker pins are
/// accepted. Unknown fields (including arbitrary inputs, refs, repositories,
/// workflows, or agent-supplied approval booleans) are rejected.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStagingImageBuildRequest {
    kind: StagingImageBuildKind,
    expected_sha: String,
    request_id: String,
    #[serde(default)]
    expected_worker_tree: Option<String>,
    #[serde(default)]
    expected_parent_digest: Option<String>,
}

/// Resolved immutable `buzz_agent` staging image build intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuzzAgentBuildIntent {
    request_id: CanonicalUuid,
    expected_sha: LowerHex40,
}

impl BuzzAgentBuildIntent {
    pub fn new(request_id: CanonicalUuid, expected_sha: LowerHex40) -> Self {
        Self {
            request_id,
            expected_sha,
        }
    }

    pub fn request_id(&self) -> &CanonicalUuid {
        &self.request_id
    }

    pub fn expected_sha(&self) -> &LowerHex40 {
        &self.expected_sha
    }

    pub fn workflow_dispatch_inputs(&self) -> BTreeMap<String, String> {
        let mut inputs = BTreeMap::new();
        inputs.insert("request_id".to_owned(), self.request_id.as_str().to_owned());
        inputs.insert(
            "expected_sha".to_owned(),
            self.expected_sha.as_str().to_owned(),
        );
        inputs.insert("publish".to_owned(), "true".to_owned());
        inputs.insert("buzz_agent".to_owned(), "true".to_owned());
        inputs.insert("paseo_daemon_order_up".to_owned(), "false".to_owned());
        inputs.insert("paseo_daemon".to_owned(), "false".to_owned());
        inputs.insert("buzz_sandbox_reaper".to_owned(), "false".to_owned());
        inputs.insert("order_up_fleet".to_owned(), "false".to_owned());
        inputs.insert("ci_rust".to_owned(), "false".to_owned());
        inputs.insert("ci_test_runner".to_owned(), "false".to_owned());
        inputs.insert("ci_order_up".to_owned(), "false".to_owned());
        inputs.insert("republish_skills".to_owned(), "false".to_owned());
        inputs
    }
}

/// Resolved immutable `private_worker` staging image build intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateWorkerBuildIntent {
    request_id: CanonicalUuid,
    expected_sha: LowerHex40,
    expected_worker_tree: LowerHex40,
    expected_parent_digest: Sha256Digest,
}

impl PrivateWorkerBuildIntent {
    pub fn new(
        request_id: CanonicalUuid,
        expected_sha: LowerHex40,
        expected_worker_tree: LowerHex40,
        expected_parent_digest: Sha256Digest,
    ) -> Self {
        Self {
            request_id,
            expected_sha,
            expected_worker_tree,
            expected_parent_digest,
        }
    }

    pub fn request_id(&self) -> &CanonicalUuid {
        &self.request_id
    }

    pub fn expected_sha(&self) -> &LowerHex40 {
        &self.expected_sha
    }

    pub fn expected_worker_tree(&self) -> &LowerHex40 {
        &self.expected_worker_tree
    }

    pub fn expected_parent_digest(&self) -> &Sha256Digest {
        &self.expected_parent_digest
    }

    pub fn workflow_dispatch_inputs(&self) -> BTreeMap<String, String> {
        let mut inputs = BTreeMap::new();
        inputs.insert("request_id".to_owned(), self.request_id.as_str().to_owned());
        inputs.insert(
            "expected_sha".to_owned(),
            self.expected_sha.as_str().to_owned(),
        );
        inputs.insert(
            "expected_worker_tree".to_owned(),
            self.expected_worker_tree.as_str().to_owned(),
        );
        inputs.insert(
            "expected_parent_digest".to_owned(),
            self.expected_parent_digest.as_str().to_owned(),
        );
        inputs
    }
}

/// Wrapped-struct enum representing one fully validated, immutable staging image
/// build intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedStagingImageBuildIntent {
    BuzzAgent(BuzzAgentBuildIntent),
    PrivateWorker(PrivateWorkerBuildIntent),
}

impl ResolvedStagingImageBuildIntent {
    /// Strictly parses raw JSON text, rejecting duplicate object keys, non-object
    /// shapes, unknown fields, and invalid pins.
    pub fn parse_json_str(raw: &str) -> Result<Self> {
        let value = parse_json_no_duplicate_keys(raw)
            .map_err(|e| OrderUpError::InvalidInput(format!("invalid staging build JSON: {e}")))?;
        Self::parse_value(&value)
    }

    /// Strictly validates a JSON object value into an immutable intent.
    pub fn parse_value(value: &Value) -> Result<Self> {
        if !value.is_object() {
            return Err(OrderUpError::InvalidInput(
                "staging image build payload must be a JSON object".to_owned(),
            ));
        }
        let raw: RawStagingImageBuildRequest =
            serde_json::from_value(value.clone()).map_err(|e| {
                OrderUpError::InvalidInput(format!("invalid staging image build request: {e}"))
            })?;
        let request_id = CanonicalUuid::parse(&raw.request_id, "request_id")?;
        let expected_sha = LowerHex40::parse(&raw.expected_sha, "expected_sha")?;
        match raw.kind {
            StagingImageBuildKind::BuzzAgent => {
                if raw.expected_worker_tree.is_some() || raw.expected_parent_digest.is_some() {
                    return Err(OrderUpError::InvalidInput(
                        "buzz_agent does not accept expected_worker_tree or expected_parent_digest"
                            .to_owned(),
                    ));
                }
                Ok(Self::BuzzAgent(BuzzAgentBuildIntent::new(
                    request_id,
                    expected_sha,
                )))
            }
            StagingImageBuildKind::PrivateWorker => {
                let worker_tree_raw = raw.expected_worker_tree.as_deref().ok_or_else(|| {
                    OrderUpError::InvalidInput(
                        "private_worker requires expected_worker_tree".to_owned(),
                    )
                })?;
                let parent_digest_raw = raw.expected_parent_digest.as_deref().ok_or_else(|| {
                    OrderUpError::InvalidInput(
                        "private_worker requires expected_parent_digest".to_owned(),
                    )
                })?;
                let expected_worker_tree =
                    LowerHex40::parse(worker_tree_raw, "expected_worker_tree")?;
                let expected_parent_digest =
                    Sha256Digest::parse(parent_digest_raw, "expected_parent_digest")?;
                Ok(Self::PrivateWorker(PrivateWorkerBuildIntent::new(
                    request_id,
                    expected_sha,
                    expected_worker_tree,
                    expected_parent_digest,
                )))
            }
        }
    }

    pub fn kind(&self) -> StagingImageBuildKind {
        match self {
            Self::BuzzAgent(_) => StagingImageBuildKind::BuzzAgent,
            Self::PrivateWorker(_) => StagingImageBuildKind::PrivateWorker,
        }
    }

    pub fn request_id(&self) -> &CanonicalUuid {
        match self {
            Self::BuzzAgent(inner) => inner.request_id(),
            Self::PrivateWorker(inner) => inner.request_id(),
        }
    }

    pub fn expected_sha(&self) -> &LowerHex40 {
        match self {
            Self::BuzzAgent(inner) => inner.expected_sha(),
            Self::PrivateWorker(inner) => inner.expected_sha(),
        }
    }

    pub fn expected_worker_tree(&self) -> Option<&LowerHex40> {
        match self {
            Self::BuzzAgent(_) => None,
            Self::PrivateWorker(inner) => Some(inner.expected_worker_tree()),
        }
    }

    pub fn expected_parent_digest(&self) -> Option<&Sha256Digest> {
        match self {
            Self::BuzzAgent(_) => None,
            Self::PrivateWorker(inner) => Some(inner.expected_parent_digest()),
        }
    }

    pub fn repository(&self) -> &'static str {
        self.kind().repository()
    }

    pub fn workflow(&self) -> &'static str {
        self.kind().workflow()
    }

    pub fn workflow_filename(&self) -> &'static str {
        self.kind().workflow_filename()
    }

    pub fn ref_name(&self) -> &'static str {
        self.kind().ref_name()
    }

    pub fn git_ref(&self) -> &'static str {
        self.kind().git_ref()
    }

    pub fn workflow_dispatch_inputs(&self) -> BTreeMap<String, String> {
        match self {
            Self::BuzzAgent(inner) => inner.workflow_dispatch_inputs(),
            Self::PrivateWorker(inner) => inner.workflow_dispatch_inputs(),
        }
    }

    /// Deduplication key for the same logical build regardless of `request_id`.
    ///
    /// Used to atomically deduplicate concurrent requests with different
    /// `request_id`s targeting the exact same build.
    pub fn build_key(&self) -> String {
        let mut h = Sha256::new();
        h.update(b"order-up:staging-image-build-key:v1\0");
        h.update(self.kind().as_str().as_bytes());
        h.update(b"\0");
        h.update(self.repository().as_bytes());
        h.update(b"\0");
        h.update(self.workflow().as_bytes());
        h.update(b"\0");
        h.update(self.git_ref().as_bytes());
        h.update(b"\0");
        h.update(self.expected_sha().as_str().as_bytes());
        h.update(b"\0");
        if let Some(tree) = self.expected_worker_tree() {
            h.update(tree.as_str().as_bytes());
        }
        h.update(b"\0");
        if let Some(parent) = self.expected_parent_digest() {
            h.update(parent.as_str().as_bytes());
        }
        hex::encode(h.finalize())
    }

    /// Immutable intent hash bound to one exact `request_id` and all resolved
    /// target parameters. One-time owner approvals bind to this exact hash.
    pub fn intent_hash(&self) -> String {
        let mut h = Sha256::new();
        h.update(b"order-up:staging-image-build-intent:v1\0");
        h.update(self.request_id().as_str().as_bytes());
        h.update(b"\0");
        h.update(self.build_key().as_bytes());
        hex::encode(h.finalize())
    }
}

/// Persisted lifecycle status of a staging image build request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StagingImageBuildStatus {
    Dispatching,
    Dispatched,
    Uncertain,
    Succeeded,
    HeldScan,
    Failed,
    Rejected,
}

impl StagingImageBuildStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dispatching => "dispatching",
            Self::Dispatched => "dispatched",
            Self::Uncertain => "uncertain",
            Self::Succeeded => "succeeded",
            Self::HeldScan => "held_scan",
            Self::Failed => "failed",
            Self::Rejected => "rejected",
        }
    }

    /// Client-facing wire status aligned with Ghost Kitchen #310 (`held` for
    /// scan-held builds, preserving truthful `uncertain` for ambiguous dispatches).
    pub fn wire_str(self) -> &'static str {
        match self {
            Self::HeldScan => "held",
            other => other.as_str(),
        }
    }

    pub fn from_column(raw: &str) -> Option<Self> {
        match raw {
            "dispatching" => Some(Self::Dispatching),
            "dispatched" => Some(Self::Dispatched),
            "uncertain" => Some(Self::Uncertain),
            "succeeded" => Some(Self::Succeeded),
            "held_scan" | "held" => Some(Self::HeldScan),
            "failed" => Some(Self::Failed),
            "rejected" => Some(Self::Rejected),
            _ => None,
        }
    }

    /// Active statuses that hold the unique `build_key` slot and block
    /// concurrent or duplicate dispatches.
    pub fn is_active(self) -> bool {
        matches!(self, Self::Dispatching | Self::Dispatched | Self::Uncertain)
    }
}

/// Metadata of a GitHub Actions workflow run observed during reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedWorkflowRun {
    pub run_id: String,
    pub run_attempt: u32,
    pub repository: String,
    pub workflow_path: String,
    pub head_branch: String,
    pub head_sha: String,
    pub actor_login: String,
    pub event: String,
    pub status: String,
    pub conclusion: Option<String>,
    pub html_url: String,
    pub created_at_unix: i64,
}

/// Verifies that an observed GitHub workflow run is authentically attributed to
/// the expected repository, workflow, ref, SHA, event, and trusted actor.
pub fn verify_observed_run_attribution(
    run: &ObservedWorkflowRun,
    intent: &ResolvedStagingImageBuildIntent,
    trusted_actors: &BTreeSet<String>,
) -> Result<()> {
    validate_decimal_run_id(&run.run_id)?;
    if run.run_attempt == 0 {
        return Err(OrderUpError::InvalidData(
            "observed workflow run_attempt must be >= 1".to_owned(),
        ));
    }
    if trusted_actors.is_empty() {
        return Err(OrderUpError::Forbidden(
            "no trusted GitHub actors configured for staging image builds".to_owned(),
        ));
    }
    let actor_lower = run.actor_login.trim().to_ascii_lowercase();
    if actor_lower.is_empty()
        || !trusted_actors
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(&actor_lower))
    {
        return Err(OrderUpError::Forbidden(format!(
            "workflow run actor '{}' is not in trusted_actors allowlist",
            sanitize_short_text(&run.actor_login, 64)
        )));
    }
    if run.event != "workflow_dispatch" {
        return Err(OrderUpError::InvalidData(format!(
            "workflow run event '{}' is not workflow_dispatch",
            sanitize_short_text(&run.event, 32)
        )));
    }
    if run.repository != intent.repository() {
        return Err(OrderUpError::InvalidData(format!(
            "workflow repository mismatch: expected '{}', observed '{}'",
            intent.repository(),
            sanitize_short_text(&run.repository, 128)
        )));
    }
    if run.workflow_path != intent.workflow() {
        return Err(OrderUpError::InvalidData(format!(
            "workflow path mismatch: expected '{}', observed '{}'",
            intent.workflow(),
            sanitize_short_text(&run.workflow_path, 128)
        )));
    }
    if run.head_branch != intent.ref_name() {
        return Err(OrderUpError::InvalidData(format!(
            "workflow head_branch mismatch: expected '{}', observed '{}'",
            intent.ref_name(),
            sanitize_short_text(&run.head_branch, 64)
        )));
    }
    if run.head_sha != intent.expected_sha().as_str() {
        return Err(OrderUpError::InvalidData(format!(
            "workflow head_sha mismatch: expected '{}', observed '{}'",
            intent.expected_sha().as_str(),
            sanitize_short_text(&run.head_sha, 64)
        )));
    }
    Ok(())
}

/// Sanitize short untrusted text for error/status messages (strips control chars,
/// caps length).
pub fn sanitize_short_text(raw: &str, max_chars: usize) -> String {
    raw.chars()
        .filter(|c| !c.is_control())
        .take(max_chars)
        .collect::<String>()
        .trim()
        .to_owned()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawScanEvidence {
    status: String,
    #[serde(default)]
    severity_counts: Option<BTreeMap<String, Option<u64>>>,
    requires_follow_up: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStagingImageBuildEvidence {
    schema_version: u32,
    request_id: String,
    kind: StagingImageBuildKind,
    repository: String,
    workflow: String,
    #[serde(rename = "ref")]
    git_ref: String,
    sha: String,
    run_id: String,
    run_attempt: u32,
    tag: String,
    digest: String,
    ecr_digest: String,
    scan: Option<RawScanEvidence>,
    #[serde(default)]
    worker_tree: Option<String>,
    #[serde(default)]
    parent_digest: Option<String>,
}

/// Sanitized, validated vulnerability scan evidence normalized to lowercase
/// status and severity keys for client-facing responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedScanEvidence {
    pub status: String,
    pub severity_counts: Option<BTreeMap<String, Option<u64>>>,
    pub requires_follow_up: bool,
}

impl VerifiedScanEvidence {
    /// Evaluates whether the scan clears the staging image hold and returns
    /// machine-readable hold reason codes matching `^[a-z0-9_.:/-]{1,80}$`.
    pub fn hold_reason_codes(&self) -> Vec<String> {
        let mut reasons = Vec::new();
        if self.status != "complete" {
            reasons.push(format!("scan_status:{}", self.status));
        }
        if self.requires_follow_up {
            reasons.push("scan_requires_follow_up".to_owned());
        }
        let Some(counts) = self.severity_counts.as_ref() else {
            reasons.push("scan_counts_null".to_owned());
            return reasons;
        };
        let mut missing_any = false;
        for &required in &CANONICAL_SEVERITY_KEYS {
            if !counts.contains_key(required) {
                missing_any = true;
            }
        }
        if missing_any {
            reasons.push("scan_counts_incomplete".to_owned());
        }
        for (key, maybe_count) in counts {
            if !CANONICAL_SEVERITY_KEYS.contains(&key.as_str()) {
                reasons.push(format!("scan_severity_unknown:{key}"));
                continue;
            }
            match *maybe_count {
                None => reasons.push(format!("scan_count_null:{key}")),
                Some(count) if count > 0 => reasons.push(format!("scan_findings:{key}")),
                Some(_) => {}
            }
        }
        reasons
    }

    /// Evaluates whether the scan clears the staging image hold.
    ///
    /// Conservative fail-closed rule: clears the hold ONLY when:
    /// - normalized `status == "complete"`
    /// - `requires_follow_up == false`
    /// - `severity_counts` is present (not `null`), contains all 6 canonical
    ///   lowercase keys (`critical`, `high`, `medium`, `low`, `informational`,
    ///   `undefined`), has no `null` (unverified) counts, has no unrecognized
    ///   keys, and every count is strictly `0` (zero findings).
    ///
    /// Missing, sparse, null, incomplete, or non-zero findings never clear the hold.
    pub fn evaluate_hold(&self) -> std::result::Result<(), String> {
        if self.status != "complete" {
            return Err(format!(
                "scan status '{}' does not clear staging hold",
                self.status
            ));
        }
        if self.requires_follow_up {
            return Err("scan requires_follow_up=true; staging hold remains active".to_owned());
        }
        let Some(counts) = self.severity_counts.as_ref() else {
            return Err(
                "scan severity_counts is null/unverified; staging hold remains active".to_owned(),
            );
        };
        let mut missing_keys = Vec::new();
        for &required in &CANONICAL_SEVERITY_KEYS {
            if !counts.contains_key(required) {
                missing_keys.push(required);
            }
        }
        if !missing_keys.is_empty() {
            return Err(format!(
                "scan severity_counts is incomplete/sparse (missing {}); never infer missing counts are clean",
                missing_keys.join(",")
            ));
        }
        for (key, maybe_count) in counts {
            if !CANONICAL_SEVERITY_KEYS.contains(&key.as_str()) {
                return Err(format!(
                    "scan reported unrecognized severity key '{key}'; staging hold remains active"
                ));
            }
            let Some(count) = *maybe_count else {
                return Err(format!(
                    "scan severity count for '{key}' is null/unverified; staging hold remains active"
                ));
            };
            if count > 0 {
                return Err(format!(
                    "scan reported {key}={count} finding(s); staging hold remains active"
                ));
            }
        }
        Ok(())
    }
}

/// Verified, attributed, and sanitized `staging-image-build-v1.json` wire payload.
///
/// Serializes strictly the 13 (`buzz_agent`) or 15 (`private_worker`) schema v1
/// fields with zero extra keys, matching the strict client evidence validator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerifiedStagingImageBuildEvidence {
    pub schema_version: u32,
    pub request_id: String,
    pub kind: StagingImageBuildKind,
    pub repository: String,
    pub workflow: String,
    #[serde(rename = "ref")]
    pub git_ref: String,
    pub sha: String,
    pub run_id: String,
    pub run_attempt: u32,
    pub tag: String,
    pub digest: String,
    pub ecr_digest: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scan: Option<VerifiedScanEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_tree: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_digest: Option<String>,
}

/// Full outcome of verifying an evidence artifact against build intent and run
/// attribution. `promoted` is always `false`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceVerificationOutcome {
    pub evidence: VerifiedStagingImageBuildEvidence,
    pub promoted: bool,
    pub hold_cleared: bool,
    pub hold_reason: Option<String>,
    pub hold_reasons: Vec<String>,
}

/// Strictly parses, bounds, sanitizes, and attributes `staging-image-build-v1.json`
/// against the immutable build intent and observed GitHub workflow run.
pub fn parse_and_verify_evidence(
    raw_json: &str,
    intent: &ResolvedStagingImageBuildIntent,
    observed_run: &ObservedWorkflowRun,
    trusted_actors: &BTreeSet<String>,
) -> Result<EvidenceVerificationOutcome> {
    if raw_json.len() > MAX_EVIDENCE_JSON_BYTES {
        return Err(OrderUpError::InvalidData(format!(
            "evidence JSON exceeds maximum size of {MAX_EVIDENCE_JSON_BYTES} bytes"
        )));
    }
    verify_observed_run_attribution(observed_run, intent, trusted_actors)?;

    let value = parse_json_no_duplicate_keys(raw_json)
        .map_err(|e| OrderUpError::InvalidData(format!("malformed evidence JSON: {e}")))?;
    if !value.is_object() {
        return Err(OrderUpError::InvalidData(
            "evidence JSON must be an object".to_owned(),
        ));
    }
    let raw: RawStagingImageBuildEvidence = serde_json::from_value(value)
        .map_err(|e| OrderUpError::InvalidData(format!("invalid evidence schema: {e}")))?;

    if raw.schema_version != EVIDENCE_SCHEMA_VERSION {
        return Err(OrderUpError::InvalidData(format!(
            "unsupported evidence schema_version: expected {EVIDENCE_SCHEMA_VERSION}, got {}",
            raw.schema_version
        )));
    }
    let request_id = CanonicalUuid::parse(&raw.request_id, "evidence.request_id")?;
    if request_id.as_str() != intent.request_id().as_str() {
        return Err(OrderUpError::InvalidData(
            "evidence request_id does not match build intent".to_owned(),
        ));
    }
    if raw.kind != intent.kind() {
        return Err(OrderUpError::InvalidData(
            "evidence kind does not match build intent".to_owned(),
        ));
    }
    if raw.repository != intent.repository() {
        return Err(OrderUpError::InvalidData(
            "evidence repository does not match build intent".to_owned(),
        ));
    }
    if raw.workflow != intent.workflow() {
        return Err(OrderUpError::InvalidData(
            "evidence workflow does not match build intent".to_owned(),
        ));
    }
    if raw.git_ref != intent.git_ref() {
        return Err(OrderUpError::InvalidData(
            "evidence ref does not match build intent".to_owned(),
        ));
    }
    let sha = LowerHex40::parse(&raw.sha, "evidence.sha")?;
    if sha.as_str() != intent.expected_sha().as_str() {
        return Err(OrderUpError::InvalidData(
            "evidence sha does not match build intent".to_owned(),
        ));
    }
    let run_id = validate_decimal_run_id(&raw.run_id)?;
    if run_id != observed_run.run_id {
        return Err(OrderUpError::InvalidData(
            "evidence run_id does not match observed workflow run".to_owned(),
        ));
    }
    if raw.run_attempt == 0 || raw.run_attempt != observed_run.run_attempt {
        return Err(OrderUpError::InvalidData(
            "evidence run_attempt does not match observed workflow run".to_owned(),
        ));
    }
    let tag = validate_image_tag(&raw.tag)?;
    let digest = Sha256Digest::parse(&raw.digest, "evidence.digest")?;
    let ecr_digest = Sha256Digest::parse(&raw.ecr_digest, "evidence.ecr_digest")?;
    if digest != ecr_digest {
        return Err(OrderUpError::InvalidData(
            "evidence digest does not match ecr_digest".to_owned(),
        ));
    }

    let (worker_tree, parent_digest) = match intent {
        ResolvedStagingImageBuildIntent::BuzzAgent(_) => {
            if raw.worker_tree.is_some() || raw.parent_digest.is_some() {
                return Err(OrderUpError::InvalidData(
                    "buzz_agent evidence must not include worker_tree or parent_digest".to_owned(),
                ));
            }
            (None, None)
        }
        ResolvedStagingImageBuildIntent::PrivateWorker(expected) => {
            let wt_raw = raw.worker_tree.as_deref().ok_or_else(|| {
                OrderUpError::InvalidData("private_worker evidence requires worker_tree".to_owned())
            })?;
            let pd_raw = raw.parent_digest.as_deref().ok_or_else(|| {
                OrderUpError::InvalidData(
                    "private_worker evidence requires parent_digest".to_owned(),
                )
            })?;
            let wt = LowerHex40::parse(wt_raw, "evidence.worker_tree")?;
            let pd = Sha256Digest::parse(pd_raw, "evidence.parent_digest")?;
            if wt.as_str() != expected.expected_worker_tree().as_str() {
                return Err(OrderUpError::InvalidData(
                    "evidence worker_tree does not match build intent".to_owned(),
                ));
            }
            if pd.as_str() != expected.expected_parent_digest().as_str() {
                return Err(OrderUpError::InvalidData(
                    "evidence parent_digest does not match build intent".to_owned(),
                ));
            }
            (Some(wt.as_str().to_owned()), Some(pd.as_str().to_owned()))
        }
    };

    let (scan, hold_cleared, hold_reason, hold_reasons) = match raw.scan {
        None => (
            None,
            false,
            Some("scan evidence is absent; staging hold remains active".to_owned()),
            vec!["scan_missing".to_owned()],
        ),
        Some(raw_scan) => {
            let status = normalize_scan_token(&raw_scan.status, 32)?;
            let severity_counts = match raw_scan.severity_counts {
                None => None,
                Some(raw_map) => {
                    if raw_map.len() > MAX_SEVERITY_KEYS {
                        return Err(OrderUpError::InvalidData(format!(
                            "scan.severity_counts exceeds {MAX_SEVERITY_KEYS} entries"
                        )));
                    }
                    let mut normalized = BTreeMap::new();
                    for (k, v) in raw_map {
                        let key = normalize_scan_token(&k, MAX_SEVERITY_KEY_LEN)?;
                        if normalized.insert(key.clone(), v).is_some() {
                            return Err(OrderUpError::InvalidData(format!(
                                "scan.severity_counts contains duplicate severity key '{key}' after case normalization"
                            )));
                        }
                    }
                    Some(normalized)
                }
            };
            let verified_scan = VerifiedScanEvidence {
                status,
                severity_counts,
                requires_follow_up: raw_scan.requires_follow_up,
            };
            let codes = verified_scan.hold_reason_codes();
            match verified_scan.evaluate_hold() {
                Ok(()) => (Some(verified_scan), true, None, Vec::new()),
                Err(reason) => (Some(verified_scan), false, Some(reason), codes),
            }
        }
    };

    Ok(EvidenceVerificationOutcome {
        evidence: VerifiedStagingImageBuildEvidence {
            schema_version: EVIDENCE_SCHEMA_VERSION,
            request_id: request_id.as_str().to_owned(),
            kind: intent.kind(),
            repository: intent.repository().to_owned(),
            workflow: intent.workflow().to_owned(),
            git_ref: intent.git_ref().to_owned(),
            sha: sha.as_str().to_owned(),
            run_id,
            run_attempt: raw.run_attempt,
            tag,
            digest: digest.as_str().to_owned(),
            ecr_digest: ecr_digest.as_str().to_owned(),
            scan,
            worker_tree,
            parent_digest,
        },
        promoted: false,
        hold_cleared,
        hold_reason,
        hold_reasons,
    })
}

/// Strictly re-verifies a persisted `buzz_agent` evidence JSON record to prove
/// that an approved `private_worker` `expected_parent_digest` has a trusted,
/// complete, zero-finding `buzz_agent` build before any `private_worker` dispatch.
pub fn verify_persisted_buzz_agent_parent_evidence(
    evidence_json: &str,
    expected_request_id: &str,
    expected_sha: &str,
    expected_parent_digest: &str,
) -> Result<()> {
    let value = parse_json_no_duplicate_keys(evidence_json)
        .map_err(|e| OrderUpError::InvalidData(format!("malformed parent evidence JSON: {e}")))?;
    let ev: VerifiedStagingImageBuildEvidence = serde_json::from_value(value)
        .map_err(|e| OrderUpError::InvalidData(format!("invalid parent evidence schema: {e}")))?;
    if ev.schema_version != EVIDENCE_SCHEMA_VERSION
        || ev.kind != StagingImageBuildKind::BuzzAgent
        || ev.repository != BUZZ_AGENT_REPOSITORY
        || ev.workflow != BUZZ_AGENT_WORKFLOW
        || ev.git_ref != BUZZ_AGENT_GIT_REF
        || ev.request_id != expected_request_id
        || ev.sha != expected_sha
        || ev.worker_tree.is_some()
        || ev.parent_digest.is_some()
    {
        return Err(OrderUpError::Forbidden(
            "persisted buzz_agent parent evidence does not match canonical buzz_agent contract"
                .to_owned(),
        ));
    }
    if ev.digest != expected_parent_digest || ev.ecr_digest != expected_parent_digest {
        return Err(OrderUpError::Forbidden(
            "persisted buzz_agent parent digest does not match expected_parent_digest".to_owned(),
        ));
    }
    let Some(scan) = ev.scan.as_ref() else {
        return Err(OrderUpError::Forbidden(
            "persisted buzz_agent parent evidence has no scan".to_owned(),
        ));
    };
    scan.evaluate_hold().map_err(|reason| {
        OrderUpError::Forbidden(format!(
            "persisted buzz_agent parent scan is not clean: {reason}"
        ))
    })
}

fn normalize_scan_token(raw: &str, max_len: usize) -> Result<String> {
    if raw.is_empty() || raw.len() > max_len {
        return Err(OrderUpError::InvalidData(format!(
            "scan token must be 1..={max_len} characters"
        )));
    }
    if !raw
        .bytes()
        .all(|b| b.is_ascii_alphabetic() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
    {
        return Err(OrderUpError::InvalidData(
            "scan token must contain only ASCII [A-Za-z0-9_-]".to_owned(),
        ));
    }
    Ok(raw.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_UUID: &str = "11111111-2222-4333-8444-abcdefabcdef";
    const SAMPLE_SHA: &str = "0123456789abcdef0123456789abcdef01234567";
    const SAMPLE_TREE: &str = "fedcba9876543210fedcba9876543210fedcba98";
    const SAMPLE_DIGEST: &str =
        "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const SAMPLE_ECR_DIGEST: &str =
        "sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

    fn sample_actors() -> BTreeSet<String> {
        BTreeSet::from(["voltage-staging-builder[bot]".to_owned()])
    }

    fn sample_run(intent: &ResolvedStagingImageBuildIntent) -> ObservedWorkflowRun {
        ObservedWorkflowRun {
            run_id: "987654321".to_owned(),
            run_attempt: 1,
            repository: intent.repository().to_owned(),
            workflow_path: intent.workflow().to_owned(),
            head_branch: intent.ref_name().to_owned(),
            head_sha: intent.expected_sha().as_str().to_owned(),
            actor_login: "voltage-staging-builder[bot]".to_owned(),
            event: "workflow_dispatch".to_owned(),
            status: "completed".to_owned(),
            conclusion: Some("success".to_owned()),
            html_url: format!(
                "https://github.com/{}/actions/runs/987654321",
                intent.repository()
            ),
            created_at_unix: 1_700_000_100,
        }
    }

    #[test]
    fn buzz_agent_request_maps_to_exact_inputs_and_rejects_extra_fields() {
        let json = format!(
            r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}"}}"#
        );
        let intent = ResolvedStagingImageBuildIntent::parse_json_str(&json).unwrap();
        assert_eq!(intent.repository(), "voltagecloud/ghost-kitchen");
        assert_eq!(intent.workflow(), ".github/workflows/images.yml");
        assert_eq!(intent.ref_name(), "main");
        assert_eq!(intent.git_ref(), "refs/heads/main");
        let inputs = intent.workflow_dispatch_inputs();
        assert_eq!(inputs.len(), 12);
        assert_eq!(inputs.get("request_id").unwrap(), SAMPLE_UUID);
        assert_eq!(inputs.get("expected_sha").unwrap(), SAMPLE_SHA);
        assert_eq!(inputs.get("publish").unwrap(), "true");
        assert_eq!(inputs.get("buzz_agent").unwrap(), "true");
        for off in [
            "paseo_daemon_order_up",
            "paseo_daemon",
            "buzz_sandbox_reaper",
            "order_up_fleet",
            "ci_rust",
            "ci_test_runner",
            "ci_order_up",
            "republish_skills",
        ] {
            assert_eq!(
                inputs.get(off).unwrap(),
                "false",
                "input {off} must be false"
            );
        }

        // Reject arbitrary inputs, refs, approval booleans, or private pins on buzz_agent.
        for bad in [
            format!(
                r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}","approved":true}}"#
            ),
            format!(
                r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}","ref":"dev"}}"#
            ),
            format!(
                r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}","workflow":"other.yml"}}"#
            ),
            format!(
                r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}","expected_worker_tree":"{SAMPLE_TREE}"}}"#
            ),
            format!(
                r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}","request_id":"{SAMPLE_UUID}"}}"#
            ),
            format!(
                r#"{{"kind":"buzz_agent","expected_sha":"{}","request_id":"{SAMPLE_UUID}"}}"#,
                SAMPLE_SHA.to_uppercase()
            ),
            format!(
                r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{}"}}"#,
                SAMPLE_UUID.to_uppercase()
            ),
        ] {
            assert!(
                ResolvedStagingImageBuildIntent::parse_json_str(&bad).is_err(),
                "must reject {bad}"
            );
        }
    }

    #[test]
    fn private_worker_requires_exact_pins_and_dedupes_build_key_across_request_ids() {
        let uuid2 = "22222222-3333-4444-8555-666666666666";
        let req1 = format!(
            r#"{{"kind":"private_worker","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}","expected_worker_tree":"{SAMPLE_TREE}","expected_parent_digest":"{SAMPLE_DIGEST}"}}"#
        );
        let req2 = format!(
            r#"{{"kind":"private_worker","expected_sha":"{SAMPLE_SHA}","request_id":"{uuid2}","expected_worker_tree":"{SAMPLE_TREE}","expected_parent_digest":"{SAMPLE_DIGEST}"}}"#
        );
        let i1 = ResolvedStagingImageBuildIntent::parse_json_str(&req1).unwrap();
        let i2 = ResolvedStagingImageBuildIntent::parse_json_str(&req2).unwrap();
        assert_eq!(i1.repository(), "voltagecloud/voltage-terraform");
        assert_eq!(
            i1.workflow(),
            ".github/workflows/build-private-staging-worker.yml"
        );
        assert_eq!(i1.ref_name(), "master");
        assert_eq!(i1.git_ref(), "refs/heads/master");
        assert_eq!(i1.build_key(), i2.build_key());
        assert_ne!(i1.intent_hash(), i2.intent_hash());

        let inputs = i1.workflow_dispatch_inputs();
        assert_eq!(inputs.len(), 4);
        assert_eq!(inputs.get("expected_worker_tree").unwrap(), SAMPLE_TREE);
        assert_eq!(inputs.get("expected_parent_digest").unwrap(), SAMPLE_DIGEST);

        // Missing pin fails closed.
        let missing_tree = format!(
            r#"{{"kind":"private_worker","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}","expected_parent_digest":"{SAMPLE_DIGEST}"}}"#
        );
        assert!(ResolvedStagingImageBuildIntent::parse_json_str(&missing_tree).is_err());
    }

    #[test]
    fn evidence_verification_handles_both_producer_shapes_and_conservative_holds() {
        let actors = sample_actors();

        // 1. Ghost Kitchen #310 producer shape: lowercase "complete" + 6 lowercase keys, all 0.
        let gk_req = format!(
            r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}"}}"#
        );
        let gk_intent = ResolvedStagingImageBuildIntent::parse_json_str(&gk_req).unwrap();
        let gk_run = sample_run(&gk_intent);
        let gk_clean = format!(
            r#"{{
                "schema_version": 1,
                "request_id": "{SAMPLE_UUID}",
                "kind": "buzz_agent",
                "repository": "voltagecloud/ghost-kitchen",
                "workflow": ".github/workflows/images.yml",
                "ref": "refs/heads/main",
                "sha": "{SAMPLE_SHA}",
                "run_id": "987654321",
                "run_attempt": 1,
                "tag": "gk-{SAMPLE_SHA}",
                "digest": "{SAMPLE_DIGEST}",
                "ecr_digest": "{SAMPLE_DIGEST}",
                "scan": {{
                    "status": "complete",
                    "severity_counts": {{
                        "critical": 0,
                        "high": 0,
                        "medium": 0,
                        "low": 0,
                        "informational": 0,
                        "undefined": 0
                    }},
                    "requires_follow_up": false
                }}
            }}"#
        );
        let verified_gk =
            parse_and_verify_evidence(&gk_clean, &gk_intent, &gk_run, &actors).unwrap();
        assert!(verified_gk.hold_cleared);
        assert!(verified_gk.hold_reason.is_none());
        assert!(verified_gk.hold_reasons.is_empty());
        assert!(!verified_gk.promoted);
        assert_eq!(
            verified_gk.evidence.scan.as_ref().unwrap().status,
            "complete"
        );

        // Digest != ecr_digest is rejected.
        let digest_mismatch = gk_clean.replace(
            &format!(r#""ecr_digest": "{SAMPLE_DIGEST}""#),
            &format!(r#""ecr_digest": "{SAMPLE_ECR_DIGEST}""#),
        );
        assert!(parse_and_verify_evidence(&digest_mismatch, &gk_intent, &gk_run, &actors).is_err());

        // 2. Terraform #1482 producer shape: uppercase "COMPLETE" + uppercase keys -> normalized lowercase.
        let tf_req = format!(
            r#"{{"kind":"private_worker","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}","expected_worker_tree":"{SAMPLE_TREE}","expected_parent_digest":"{SAMPLE_DIGEST}"}}"#
        );
        let tf_intent = ResolvedStagingImageBuildIntent::parse_json_str(&tf_req).unwrap();
        let tf_run = sample_run(&tf_intent);
        let tf_clean = format!(
            r#"{{
                "schema_version": 1,
                "request_id": "{SAMPLE_UUID}",
                "kind": "private_worker",
                "repository": "voltagecloud/voltage-terraform",
                "workflow": ".github/workflows/build-private-staging-worker.yml",
                "ref": "refs/heads/master",
                "sha": "{SAMPLE_SHA}",
                "run_id": "987654321",
                "run_attempt": 1,
                "tag": "staging-20270101",
                "digest": "{SAMPLE_DIGEST}",
                "ecr_digest": "{SAMPLE_DIGEST}",
                "worker_tree": "{SAMPLE_TREE}",
                "parent_digest": "{SAMPLE_DIGEST}",
                "scan": {{
                    "status": "COMPLETE",
                    "severity_counts": {{
                        "CRITICAL": 0,
                        "HIGH": 0,
                        "MEDIUM": 0,
                        "LOW": 0,
                        "INFORMATIONAL": 0,
                        "UNDEFINED": 0
                    }},
                    "requires_follow_up": false
                }}
            }}"#
        );
        let verified_tf =
            parse_and_verify_evidence(&tf_clean, &tf_intent, &tf_run, &actors).unwrap();
        assert!(verified_tf.hold_cleared);
        assert!(verified_tf.hold_reason.is_none());
        assert!(!verified_tf.promoted);
        let tf_scan = verified_tf.evidence.scan.as_ref().unwrap();
        assert_eq!(tf_scan.status, "complete");
        assert!(tf_scan
            .severity_counts
            .as_ref()
            .unwrap()
            .contains_key("critical"));

        // Any finding (even LOW=1) keeps conservative hold.
        let low_finding = tf_clean.replace(r#""LOW": 0"#, r#""LOW": 1"#);
        let held = parse_and_verify_evidence(&low_finding, &tf_intent, &tf_run, &actors).unwrap();
        assert!(!held.hold_cleared);
        assert!(held.hold_reason.as_deref().unwrap().contains("low=1"));

        // Sparse Terraform severity_counts ({}) keeps conservative hold (never infer missing is clean).
        let sparse_tf = format!(
            r#"{{
                "schema_version": 1,
                "request_id": "{SAMPLE_UUID}",
                "kind": "private_worker",
                "repository": "voltagecloud/voltage-terraform",
                "workflow": ".github/workflows/build-private-staging-worker.yml",
                "ref": "refs/heads/master",
                "sha": "{SAMPLE_SHA}",
                "run_id": "987654321",
                "run_attempt": 1,
                "tag": "staging-20270101",
                "digest": "{SAMPLE_DIGEST}",
                "ecr_digest": "{SAMPLE_DIGEST}",
                "worker_tree": "{SAMPLE_TREE}",
                "parent_digest": "{SAMPLE_DIGEST}",
                "scan": {{"status": "COMPLETE", "severity_counts": {{}}, "requires_follow_up": false}}
            }}"#
        );
        let held_sparse =
            parse_and_verify_evidence(&sparse_tf, &tf_intent, &tf_run, &actors).unwrap();
        assert!(!held_sparse.hold_cleared);
        assert!(held_sparse
            .hold_reason
            .as_deref()
            .unwrap()
            .contains("incomplete/sparse"));

        // Null Terraform severity_counts keeps conservative hold.
        let null_counts =
            sparse_tf.replace(r#""severity_counts": {}"#, r#""severity_counts": null"#);
        let held_null =
            parse_and_verify_evidence(&null_counts, &tf_intent, &tf_run, &actors).unwrap();
        assert!(!held_null.hold_cleared);
        assert!(held_null
            .hold_reason
            .as_deref()
            .unwrap()
            .contains("null/unverified"));

        // Null individual count value keeps conservative hold.
        let null_entry = tf_clean.replace(r#""CRITICAL": 0"#, r#""CRITICAL": null"#);
        let held_null_entry =
            parse_and_verify_evidence(&null_entry, &tf_intent, &tf_run, &actors).unwrap();
        assert!(!held_null_entry.hold_cleared);
        assert!(held_null_entry
            .hold_reason
            .as_deref()
            .unwrap()
            .contains("null/unverified"));

        // Follow-up required never clears hold.
        let follow_up = tf_clean.replace(
            r#""requires_follow_up": false"#,
            r#""requires_follow_up": true"#,
        );
        let held = parse_and_verify_evidence(&follow_up, &tf_intent, &tf_run, &actors).unwrap();
        assert!(!held.hold_cleared);

        // Absent scan never clears hold.
        let absent = sparse_tf.replace(
            r#""scan": {"status": "COMPLETE", "severity_counts": {}, "requires_follow_up": false}"#,
            r#""scan": null"#,
        );
        let held = parse_and_verify_evidence(&absent, &tf_intent, &tf_run, &actors).unwrap();
        assert!(!held.hold_cleared);

        // Untrusted actor fails attribution.
        let mut bad_run = tf_run.clone();
        bad_run.actor_login = "random-user".to_owned();
        assert!(parse_and_verify_evidence(&tf_clean, &tf_intent, &bad_run, &actors).is_err());

        // Mismatched worker_tree fails verification.
        let bad_tree = tf_clean.replace(
            &format!(r#""worker_tree": "{SAMPLE_TREE}""#),
            &format!(r#""worker_tree": "{SAMPLE_SHA}""#),
        );
        assert!(parse_and_verify_evidence(&bad_tree, &tf_intent, &tf_run, &actors).is_err());
    }
}
