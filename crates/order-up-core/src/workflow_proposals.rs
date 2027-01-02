//! Owner-authorized workflow draft proposals (controller-side contract).
//!
//! Coordinates with Ghost Kitchen #281 (`kind: 24212`, `buzz:workflow-draft:v1`)
//! while adding the v2 controller contract (`buzz:workflow-draft:v2`) for
//! isolated workflow proposals with recoverable private candidates, post-proposal
//! authentic owner approval, durable single-use consumption, and strict
//! `draft_only = true` + `merge_mode = "human_manual"` enforcement.
//!
//! Off by default. Never grants worker tokens, self-approval, ready promotion,
//! or automated merge.

use std::collections::HashSet;
use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::expediter::parse_json_no_duplicate_keys;

pub mod bip340;

/// Ephemeral Nostr event kind reserved for owner-signed workflow draft
/// authorizations (Ghost Kitchen #281).
pub const KIND: u16 = 24212;

/// Domain-separating purpose string for v1 workflow draft authorizations.
pub const PURPOSE_V1: &str = "buzz:workflow-draft:v1";

/// Schema version for v1 workflow draft authorizations.
pub const VERSION_V1: u32 = 1;

/// Domain-separating purpose string for v2 workflow draft authorizations.
pub const PURPOSE_V2: &str = "buzz:workflow-draft:v2";

/// Schema version for v2 workflow draft authorizations.
pub const VERSION_V2: u32 = 2;

/// Only supported merge mode for owner-authorized workflow drafts.
pub const MERGE_MODE: &str = "human_manual";

/// Maximum accepted byte length of signed event JSON content.
pub const MAX_CONTENT_BYTES: usize = 8 * 1024;

/// Maximum remaining lifetime accepted on a workflow draft authorization (4 hours).
pub const MAX_LIFETIME_SECS: u64 = 4 * 60 * 60;

/// Maximum accepted clock skew for `event.created_at` ahead of `now`.
pub const MAX_CREATED_AT_SKEW_SECS: u64 = 60;

/// Maximum length of scope identifiers (`kitchen`, `run`, `session`, `attempt`, `project`).
pub const MAX_SCOPE_ID_BYTES: usize = 64;

/// Maximum accepted repository string length.
pub const MAX_REPOSITORY_BYTES: usize = 256;

/// Maximum number of exact paths in a single v2 workflow draft proposal.
pub const MAX_PROPOSAL_PATHS: usize = 32;

/// Maximum retained patch size (16 MiB, matching Ghost Kitchen `job-git.py`).
pub const MAX_PATCH_BYTES: usize = 16 * 1024 * 1024;

/// Task kind marker for workflow proposal runs so auto-promote and land-queue
/// logic unconditionally treat them as draft-only and human-manual.
pub const WORKFLOW_PROPOSAL_TASK: &str = "workflow-proposal";

/// Fixed sanitized reason emitted for policy-denied workflow reviews in
/// `status = "review_only"` metadata (no raw findings allowed).
pub const PUBLICATION_POLICY_DENIED_REASON: &str = "publication_policy_denied";

/// Exact bounded static review dimensions emitted by Ghost Kitchen
/// `review_workflow_yaml` / `ProposalStore.public_metadata` for passing entries.
/// Never used as a source of authority; independent controller policy review always runs.
pub const ALLOWED_REVIEW_CHECKED_DIMENSIONS: &[&str] = &[
    "permissions",
    "triggers",
    "runner",
    "external_actions",
    "reusable_workflows",
    "oidc",
    "environments",
    "pr_push_safety",
];

/// Bounded status reported in worker `propose-workflow` completion JSON and
/// private `ProposalStore` metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerProposalStatus {
    Proposed,
    ReviewOnly,
}

impl WorkerProposalStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Proposed => "proposed",
            Self::ReviewOnly => "review_only",
        }
    }

    pub fn from_column(raw: &str) -> Option<Self> {
        match raw {
            "proposed" => Some(Self::Proposed),
            "review_only" => Some(Self::ReviewOnly),
            _ => None,
        }
    }
}

/// Strictly sanitized per-path review entry carried in bounded completion JSON
/// and private `ProposalStore` metadata. Raw findings or unknown keys are rejected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerProposalReviewEntry {
    pub path: String,
    pub passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checked_dimensions: Option<Vec<String>>,
}

/// Validates canonical decimal attempt identifiers (`"1"`, `"2"`, ...; no leading zeros).
pub fn is_canonical_attempt(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 10
        && !s.starts_with('0')
        && s.bytes().all(|b| b.is_ascii_digit())
        && s.parse::<u64>().is_ok_and(|n| n >= 1)
}

/// Validates sanitized `reviews` entries against `status` and `paths`.
///
/// - For `Proposed`: empty `reviews` is allowed for old-peer compatibility; any
///   present entry must have `passed == true`, `reason == None`, optional bounded
///   `checked_dimensions` (subset of `ALLOWED_REVIEW_CHECKED_DIMENSIONS`, non-empty,
///   no duplicates), and a unique path inside `paths`.
/// - For `ReviewOnly`: `reviews` must be non-empty, contain unique paths inside
///   `paths`, forbid raw findings (`passed == false` requires exact reason
///   `"publication_policy_denied"` and `checked_dimensions == None`; `passed == true`
///   requires `reason == None` and optional bounded `checked_dimensions`), and
///   include at least one denied entry.
pub fn validate_worker_proposal_reviews(
    status: WorkerProposalStatus,
    paths: &[String],
    reviews: &[WorkerProposalReviewEntry],
) -> Result<(), String> {
    let mut seen = HashSet::new();
    let mut denied_count = 0usize;
    for entry in reviews {
        if !paths.iter().any(|p| p == &entry.path) {
            return Err(format!(
                "review entry path `{}` is not in proposal paths",
                entry.path
            ));
        }
        if !seen.insert(entry.path.as_str()) {
            return Err(format!("duplicate review entry for path `{}`", entry.path));
        }
        if entry.passed {
            if entry.reason.is_some() {
                return Err("passing review entry must not include a reason".to_owned());
            }
            if let Some(ref dims) = entry.checked_dimensions {
                if dims.is_empty() || dims.len() > ALLOWED_REVIEW_CHECKED_DIMENSIONS.len() {
                    return Err(
                        "passing review checked_dimensions must be non-empty and bounded"
                            .to_owned(),
                    );
                }
                let mut seen_dims = HashSet::new();
                for dim in dims {
                    if !ALLOWED_REVIEW_CHECKED_DIMENSIONS.contains(&dim.as_str()) {
                        return Err(format!(
                            "passing review contains unexpected checked_dimension `{dim}`"
                        ));
                    }
                    if !seen_dims.insert(dim.as_str()) {
                        return Err(format!(
                            "passing review contains duplicate checked_dimension `{dim}`"
                        ));
                    }
                }
            }
        } else {
            if status != WorkerProposalStatus::ReviewOnly {
                return Err(
                    "status=\"proposed\" reviews may only contain passed=true entries without reason"
                        .to_owned(),
                );
            }
            if entry.reason.as_deref() != Some(PUBLICATION_POLICY_DENIED_REASON)
                || entry.checked_dimensions.is_some()
            {
                return Err(
                    "status=\"review_only\" denied reviews must use {path,passed:false,reason:\"publication_policy_denied\"} without raw findings"
                        .to_owned(),
                );
            }
            denied_count += 1;
        }
    }
    if status == WorkerProposalStatus::ReviewOnly && denied_count == 0 {
        return Err(
            "status=\"review_only\" requires at least one {path,passed:false,reason:\"publication_policy_denied\"} review entry"
                .to_owned(),
        );
    }
    Ok(())
}

/// Extracts the canonical sorted unique list of denied paths (`passed == false`)
/// from validated review entries.
pub fn canonical_denied_paths(reviews: &[WorkerProposalReviewEntry]) -> Vec<String> {
    let mut denied: Vec<String> = reviews
        .iter()
        .filter(|r| !r.passed)
        .map(|r| r.path.clone())
        .collect();
    denied.sort();
    denied.dedup();
    denied
}

/// Target-level workflow proposal policy (`[targets.<id>.workflow_proposals]`).
/// Strictly disabled by default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetWorkflowProposalsConfig {
    /// Explicit opt-in required before this target can accept workflow proposals.
    #[serde(default)]
    pub enabled: bool,
    /// Optional explicit upper bound on approval lifetime in seconds (`<= MAX_LIFETIME_SECS`).
    #[serde(default = "default_max_approval_lifetime_secs")]
    pub max_approval_lifetime_secs: u64,
    /// Optional allowlist of exact non-workflow CI test paths permitted alongside
    /// workflow edits for this target. Empty means only workflow paths are allowed
    /// unless explicitly listed here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_ci_test_paths: Vec<String>,
}

const fn default_max_approval_lifetime_secs() -> u64 {
    MAX_LIFETIME_SECS
}

impl Default for TargetWorkflowProposalsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_approval_lifetime_secs: default_max_approval_lifetime_secs(),
            allowed_ci_test_paths: Vec::new(),
        }
    }
}

impl TargetWorkflowProposalsConfig {
    pub fn effective_max_lifetime_secs(&self) -> u64 {
        self.max_approval_lifetime_secs.clamp(1, MAX_LIFETIME_SECS)
    }

    /// Validates that every configured `allowed_ci_test_paths` entry is a safe,
    /// non-protected exact repo-relative path (never `.github/**`, `.git/**`, etc.).
    pub fn validate(&self) -> Result<(), WorkflowDraftError> {
        if self.max_approval_lifetime_secs == 0
            || self.max_approval_lifetime_secs > MAX_LIFETIME_SECS
        {
            return Err(WorkflowDraftError::InvalidField(
                "max_approval_lifetime_secs",
            ));
        }
        for path in &self.allowed_ci_test_paths {
            if !is_valid_ci_test_path(path) {
                return Err(WorkflowDraftError::InvalidField("allowed_ci_test_paths"));
            }
        }
        Ok(())
    }
}

/// Authority role recorded in audit logs and enforced at controller boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowProposalActorRole {
    Worker,
    Observer,
    Verifier,
    Owner,
    Publisher,
    Controller,
}

impl WorkflowProposalActorRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::Observer => "observer",
            Self::Verifier => "verifier",
            Self::Owner => "owner",
            Self::Publisher => "publisher",
            Self::Controller => "controller",
        }
    }

    pub fn from_column(raw: &str) -> Option<Self> {
        match raw {
            "worker" => Some(Self::Worker),
            "observer" => Some(Self::Observer),
            "verifier" => Some(Self::Verifier),
            "owner" => Some(Self::Owner),
            "publisher" => Some(Self::Publisher),
            "controller" => Some(Self::Controller),
            _ => None,
        }
    }
}

/// Lifecycle state of a controller workflow proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowProposalState {
    Proposed,
    ReviewOnly,
    Verified,
    Approved,
    Publishing,
    Published,
    PublishUncertain,
    Failed,
    Expired,
}

impl WorkflowProposalState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Proposed => "proposed",
            Self::ReviewOnly => "review_only",
            Self::Verified => "verified",
            Self::Approved => "approved",
            Self::Publishing => "publishing",
            Self::Published => "published",
            Self::PublishUncertain => "publish_uncertain",
            Self::Failed => "failed",
            Self::Expired => "expired",
        }
    }

    pub fn from_column(raw: &str) -> Option<Self> {
        match raw {
            "proposed" => Some(Self::Proposed),
            "review_only" => Some(Self::ReviewOnly),
            "verified" => Some(Self::Verified),
            "approved" => Some(Self::Approved),
            "publishing" => Some(Self::Publishing),
            "published" => Some(Self::Published),
            "publish_uncertain" => Some(Self::PublishUncertain),
            "failed" => Some(Self::Failed),
            "expired" => Some(Self::Expired),
            _ => None,
        }
    }

    /// True when the proposal is permanently denied for publication and retained
    /// exclusively for restricted owner review.
    pub const fn is_permanent_review_only(self) -> bool {
        matches!(self, Self::ReviewOnly)
    }
}

/// Top-level typed failure category required for audit and recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowProposalFailureKind {
    Policy,
    Permission,
    Sign,
    Push,
    PullRequest,
}

impl WorkflowProposalFailureKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Policy => "policy",
            Self::Permission => "permission",
            Self::Sign => "sign",
            Self::Push => "push",
            Self::PullRequest => "pull_request",
        }
    }

    pub fn from_column(raw: &str) -> Option<Self> {
        match raw {
            "policy" => Some(Self::Policy),
            "permission" => Some(Self::Permission),
            "sign" => Some(Self::Sign),
            "push" => Some(Self::Push),
            "pull_request" => Some(Self::PullRequest),
            _ => None,
        }
    }
}

impl fmt::Display for WorkflowProposalFailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Typed refusal reasons for owner-signed workflow draft verification.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkflowDraftError {
    #[error("workflow draft event has wrong kind")]
    WrongKind,
    #[error("workflow draft signature verification failed")]
    InvalidSignature,
    #[error("workflow draft signer does not match enrolled developer owner")]
    OwnerMismatch,
    #[error("workflow draft event tags are invalid")]
    BadTag,
    #[error("workflow draft payload exceeds maximum size")]
    ContentTooLarge,
    #[error("workflow draft payload is malformed")]
    MalformedPayload,
    #[error("workflow draft payload version is unsupported")]
    UnsupportedVersion,
    #[error("workflow draft payload purpose is invalid")]
    WrongPurpose,
    #[error("workflow draft payload does not match launch scope")]
    ScopeMismatch,
    #[error("workflow draft field is invalid: {0}")]
    InvalidField(&'static str),
    #[error("workflow draft authorization is expired")]
    Expired,
    #[error("workflow draft created_at exceeds allowed clock skew")]
    Stale,
    #[error("workflow draft approval predates the proposal")]
    PredatesProposal,
    #[error("workflow draft expiry exceeds maximum allowed lifetime")]
    ExpiryTooLong,
    #[error("workflow draft approval event was already consumed")]
    Replayed,
    #[error("could not build workflow draft event")]
    Build,
}

/// Scope identifiers matching Ghost Kitchen `buzz_sdk::job_events::ScopeIds`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeIds {
    pub kitchen: String,
    pub run: String,
    pub session: String,
    pub attempt: String,
    pub project: String,
}

impl ScopeIds {
    pub fn validate(&self) -> Result<(), WorkflowDraftError> {
        [
            &self.kitchen,
            &self.run,
            &self.session,
            &self.attempt,
            &self.project,
        ]
        .iter()
        .all(|v| is_valid_scope_id(v))
        .then_some(())
        .ok_or(WorkflowDraftError::ScopeMismatch)
    }
}

fn deserialize_non_null_opt<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    String::deserialize(deserializer).map(Some)
}

/// NIP-01 Nostr event envelope for kind `24212` workflow draft authorizations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NostrWorkflowDraftEvent {
    pub id: String,
    pub pubkey: String,
    pub created_at: u64,
    pub kind: u16,
    pub tags: Vec<Vec<String>>,
    pub content: String,
    pub sig: String,
}

impl NostrWorkflowDraftEvent {
    /// Strictly parses a kind `24212` JSON event, rejecting duplicate keys,
    /// non-object JSON shapes, and unknown fields.
    pub fn from_json_strict(raw: &str) -> Result<Self, WorkflowDraftError> {
        let value =
            parse_json_no_duplicate_keys(raw).map_err(|_| WorkflowDraftError::MalformedPayload)?;
        if !value.is_object() {
            return Err(WorkflowDraftError::MalformedPayload);
        }
        serde_json::from_str(raw).map_err(|_| WorkflowDraftError::MalformedPayload)
    }

    /// Computes the canonical NIP-01 event ID digest:
    /// `sha256([0, pubkey, created_at, kind, tags, content])`.
    pub fn compute_id_bytes(&self) -> Result<[u8; 32], WorkflowDraftError> {
        let serialized = serde_json::to_string(&(
            0u8,
            &self.pubkey,
            self.created_at,
            self.kind,
            &self.tags,
            &self.content,
        ))
        .map_err(|_| WorkflowDraftError::Build)?;
        Ok(Sha256::digest(serialized.as_bytes()).into())
    }

    /// Verifies event ID integrity and BIP-340 Schnorr signature.
    pub fn verify_signature(&self) -> Result<(), WorkflowDraftError> {
        if !is_lower_hex(&self.id, 64)
            || !is_lower_hex(&self.pubkey, 64)
            || !is_lower_hex(&self.sig, 128)
        {
            return Err(WorkflowDraftError::InvalidSignature);
        }
        let expected_id = self.compute_id_bytes()?;
        if hex::encode(expected_id) != self.id {
            return Err(WorkflowDraftError::InvalidSignature);
        }
        let pubkey_bytes: [u8; 32] = hex::decode(&self.pubkey)
            .ok()
            .and_then(|b| b.try_into().ok())
            .ok_or(WorkflowDraftError::InvalidSignature)?;
        let sig_bytes: [u8; 64] = hex::decode(&self.sig)
            .ok()
            .and_then(|b| b.try_into().ok())
            .ok_or(WorkflowDraftError::InvalidSignature)?;
        if !bip340::verify_schnorr(&pubkey_bytes, &expected_id, &sig_bytes) {
            return Err(WorkflowDraftError::InvalidSignature);
        }
        Ok(())
    }
}

/// Ghost Kitchen #281 v1 signed workflow draft payload (`buzz:workflow-draft:v1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedWorkflowDraftPayloadV1 {
    pub version: u32,
    pub purpose: String,
    pub developer: String,
    pub owner: String,
    pub agent: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    pub scope: ScopeIds,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub path: String,
    pub content_sha256: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_opt"
    )]
    pub template_path: Option<String>,
    pub branch: String,
    pub expires: u64,
    pub merge_mode: String,
}

/// Normalized v1 workflow draft scope (matching Ghost Kitchen #281).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedWorkflowDraftV1 {
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub path: String,
    pub content_sha256: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_opt"
    )]
    pub template_path: Option<String>,
    pub run: String,
    pub branch: String,
    pub owner: String,
    pub expires: u64,
    pub merge_mode: String,
}

/// Controller v2 signed workflow draft payload (`buzz:workflow-draft:v2`).
///
/// Same outer binding and scope as v1, replacing `path`/`content_sha256`/
/// `template_path` with `paths`, `candidate_tree`, `patch_sha256`, and
/// `draft_only: true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedWorkflowDraftPayloadV2 {
    pub version: u32,
    pub purpose: String,
    pub developer: String,
    pub owner: String,
    pub agent: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    pub scope: ScopeIds,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub paths: Vec<String>,
    pub candidate_tree: String,
    pub patch_sha256: String,
    pub branch: String,
    pub expires: u64,
    pub draft_only: bool,
    pub merge_mode: String,
}

/// Normalized v2 workflow draft scope delivered to the trusted publisher.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedWorkflowDraftV2 {
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub paths: Vec<String>,
    pub candidate_tree: String,
    pub patch_sha256: String,
    pub run: String,
    pub branch: String,
    pub owner: String,
    pub expires: u64,
    pub draft_only: bool,
    pub merge_mode: String,
}

/// Wrapped-struct enum partitioning verified v1 and v2 workflow draft payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifiedWorkflowDraftPayload {
    V1(NormalizedWorkflowDraftV1),
    V2(NormalizedWorkflowDraftV2),
}

impl VerifiedWorkflowDraftPayload {
    pub fn expires(&self) -> u64 {
        match self {
            Self::V1(v1) => v1.expires,
            Self::V2(v2) => v2.expires,
        }
    }

    pub fn repository(&self) -> &str {
        match self {
            Self::V1(v1) => &v1.repository,
            Self::V2(v2) => &v2.repository,
        }
    }

    pub fn base(&self) -> &str {
        match self {
            Self::V1(v1) => &v1.base,
            Self::V2(v2) => &v2.base,
        }
    }

    pub fn branch(&self) -> &str {
        match self {
            Self::V1(v1) => &v1.branch,
            Self::V2(v2) => &v2.branch,
        }
    }
}

/// Expected outer launch context for v1 verification.
#[derive(Debug, Clone, Copy)]
pub struct ExpectedWorkflowDraftV1<'a> {
    pub developer: &'a str,
    pub owner_pubkey: &'a str,
    pub agent_pubkey: &'a str,
    pub channel_id: Uuid,
    pub thread_root: &'a str,
    pub scope: &'a ScopeIds,
    pub repository: &'a str,
    pub base_ref: &'a str,
    pub base: &'a str,
    pub max_expires: Option<u64>,
    pub now: u64,
}

/// Expected controller proposal context for v2 verification.
#[derive(Debug, Clone, Copy)]
pub struct ExpectedWorkflowDraftV2<'a> {
    pub developer: &'a str,
    pub owner_pubkey: &'a str,
    pub agent_pubkey: &'a str,
    pub channel_id: Uuid,
    pub thread_root: &'a str,
    pub scope: &'a ScopeIds,
    pub repository: &'a str,
    pub base_ref: &'a str,
    pub base: &'a str,
    pub branch: &'a str,
    pub paths: &'a [String],
    pub candidate_tree: &'a str,
    pub patch_sha256: &'a str,
    /// Proposal creation timestamp; authentic owner approval must be at or after this time.
    pub proposal_created_at: u64,
    pub max_expires: Option<u64>,
    pub now: u64,
}

/// Linear non-`Clone` proof that an owner-signed kind `24212` workflow draft
/// event passed every cryptographic, temporal, scope, and content check.
///
/// Must be durably consumed once via [`Self::into_consumed`] or
/// [`Self::consume_with`] before publisher handoff.
#[derive(Debug)]
pub struct VerifiedWorkflowDraftApproval {
    event_id: String,
    owner_pubkey: String,
    created_at: u64,
    payload: VerifiedWorkflowDraftPayload,
}

impl VerifiedWorkflowDraftApproval {
    pub fn event_id(&self) -> &str {
        &self.event_id
    }

    pub fn owner_pubkey(&self) -> &str {
        &self.owner_pubkey
    }

    pub fn created_at(&self) -> u64 {
        self.created_at
    }

    pub fn expires(&self) -> u64 {
        self.payload.expires()
    }

    pub fn payload(&self) -> &VerifiedWorkflowDraftPayload {
        &self.payload
    }

    pub fn into_consumed<E>(
        self,
        record_use: impl FnOnce(&str, &str, u64) -> Result<(), E>,
    ) -> Result<ConsumedWorkflowDraftApproval, E> {
        record_use(&self.event_id, &self.owner_pubkey, self.payload.expires())?;
        Ok(ConsumedWorkflowDraftApproval {
            event_id: self.event_id,
            owner_pubkey: self.owner_pubkey,
            created_at: self.created_at,
            payload: self.payload,
        })
    }

    pub async fn consume_with<F, Fut, E>(
        self,
        record_use: F,
    ) -> Result<ConsumedWorkflowDraftApproval, E>
    where
        F: FnOnce(String, String, u64) -> Fut,
        Fut: std::future::Future<Output = Result<(), E>>,
    {
        record_use(
            self.event_id.clone(),
            self.owner_pubkey.clone(),
            self.payload.expires(),
        )
        .await?;
        Ok(ConsumedWorkflowDraftApproval {
            event_id: self.event_id,
            owner_pubkey: self.owner_pubkey,
            created_at: self.created_at,
            payload: self.payload,
        })
    }
}

/// Linear non-`Clone` proof that a [`VerifiedWorkflowDraftApproval`] has been
/// durably recorded as consumed once for replay protection.
#[derive(Debug)]
pub struct ConsumedWorkflowDraftApproval {
    event_id: String,
    owner_pubkey: String,
    created_at: u64,
    payload: VerifiedWorkflowDraftPayload,
}

impl ConsumedWorkflowDraftApproval {
    pub fn event_id(&self) -> &str {
        &self.event_id
    }

    pub fn owner_pubkey(&self) -> &str {
        &self.owner_pubkey
    }

    pub fn created_at(&self) -> u64 {
        self.created_at
    }

    pub fn payload(&self) -> &VerifiedWorkflowDraftPayload {
        &self.payload
    }
}

/// Signs a v1 payload with a raw 32-byte secret key (strictly test-only).
#[cfg(any(test, feature = "test-support"))]
pub fn sign_v1_event_with_secret(
    secret_key: &[u8; 32],
    payload: &SignedWorkflowDraftPayloadV1,
    created_at: u64,
    aux_rand: &[u8; 32],
) -> Result<NostrWorkflowDraftEvent, WorkflowDraftError> {
    let content = serde_json::to_string(payload).map_err(|_| WorkflowDraftError::Build)?;
    sign_event_raw(
        secret_key,
        PURPOSE_V1,
        payload.expires,
        created_at,
        content,
        aux_rand,
    )
}

/// Signs a v2 payload with a raw 32-byte secret key (strictly test-only).
#[cfg(any(test, feature = "test-support"))]
pub fn sign_v2_event_with_secret(
    secret_key: &[u8; 32],
    payload: &SignedWorkflowDraftPayloadV2,
    created_at: u64,
    aux_rand: &[u8; 32],
) -> Result<NostrWorkflowDraftEvent, WorkflowDraftError> {
    let content = serde_json::to_string(payload).map_err(|_| WorkflowDraftError::Build)?;
    sign_event_raw(
        secret_key,
        PURPOSE_V2,
        payload.expires,
        created_at,
        content,
        aux_rand,
    )
}

#[cfg(any(test, feature = "test-support"))]
fn sign_event_raw(
    secret_key: &[u8; 32],
    purpose: &str,
    expires: u64,
    created_at: u64,
    content: String,
    aux_rand: &[u8; 32],
) -> Result<NostrWorkflowDraftEvent, WorkflowDraftError> {
    if content.len() > MAX_CONTENT_BYTES {
        return Err(WorkflowDraftError::ContentTooLarge);
    }
    let pk_bytes = bip340::xonly_pubkey_from_secret(secret_key).ok_or(WorkflowDraftError::Build)?;
    let pubkey = hex::encode(pk_bytes);
    let tags = vec![
        vec!["purpose".to_owned(), purpose.to_owned()],
        vec!["expiration".to_owned(), expires.to_string()],
    ];
    let mut event = NostrWorkflowDraftEvent {
        id: String::new(),
        pubkey,
        created_at,
        kind: KIND,
        tags,
        content,
        sig: String::new(),
    };
    let id_bytes = event.compute_id_bytes()?;
    let sig_bytes =
        bip340::sign_schnorr(secret_key, &id_bytes, aux_rand).ok_or(WorkflowDraftError::Build)?;
    event.id = hex::encode(id_bytes);
    event.sig = hex::encode(sig_bytes);
    Ok(event)
}

fn verify_event_envelope(
    event: &NostrWorkflowDraftEvent,
    expected_owner_pubkey: &str,
    expected_agent_pubkey: &str,
    expected_channel_id: Uuid,
    expected_thread_root: &str,
    expected_purpose: &str,
) -> Result<u64, WorkflowDraftError> {
    if event.kind != KIND {
        return Err(WorkflowDraftError::WrongKind);
    }
    if !is_lower_hex(expected_owner_pubkey, 64)
        || !is_lower_hex(expected_agent_pubkey, 64)
        || !is_lower_hex(expected_thread_root, 64)
        || expected_channel_id.is_nil()
        || expected_owner_pubkey == expected_agent_pubkey
    {
        return Err(WorkflowDraftError::ScopeMismatch);
    }
    if event.pubkey != expected_owner_pubkey {
        return Err(WorkflowDraftError::OwnerMismatch);
    }
    event.verify_signature()?;
    if event.content.len() > MAX_CONTENT_BYTES {
        return Err(WorkflowDraftError::ContentTooLarge);
    }

    let mut seen: HashSet<&str> = HashSet::new();
    let mut has_purpose = false;
    let mut tag_expiration: Option<u64> = None;
    for tag in &event.tags {
        let name = tag.first().map(String::as_str).unwrap_or_default();
        if !seen.insert(name) {
            return Err(WorkflowDraftError::BadTag);
        }
        match tag.as_slice() {
            [k, v] if k == "purpose" && v == expected_purpose => has_purpose = true,
            [k, v] if k == "expiration" => {
                let canonical = v == "0" || (!v.starts_with('0') && !v.starts_with('+'));
                let parsed = v
                    .parse::<u64>()
                    .ok()
                    .filter(|_| canonical)
                    .ok_or(WorkflowDraftError::BadTag)?;
                tag_expiration = Some(parsed);
            }
            _ => return Err(WorkflowDraftError::BadTag),
        }
    }
    let Some(tag_exp) = tag_expiration else {
        return Err(WorkflowDraftError::BadTag);
    };
    if !has_purpose {
        return Err(WorkflowDraftError::BadTag);
    }
    Ok(tag_exp)
}

fn decode_strict_payload<T: for<'de> Deserialize<'de>>(
    content: &str,
) -> Result<T, WorkflowDraftError> {
    let val =
        parse_json_no_duplicate_keys(content).map_err(|_| WorkflowDraftError::MalformedPayload)?;
    if !val.is_object() {
        return Err(WorkflowDraftError::MalformedPayload);
    }
    serde_json::from_str(content).map_err(|_| WorkflowDraftError::MalformedPayload)
}

/// Verifies a Ghost Kitchen #281 v1 owner-signed workflow draft event.
pub fn verify_v1_event(
    event: &NostrWorkflowDraftEvent,
    expected: &ExpectedWorkflowDraftV1<'_>,
) -> Result<VerifiedWorkflowDraftApproval, WorkflowDraftError> {
    let tag_exp = verify_event_envelope(
        event,
        expected.owner_pubkey,
        expected.agent_pubkey,
        expected.channel_id,
        expected.thread_root,
        PURPOSE_V1,
    )?;
    let payload: SignedWorkflowDraftPayloadV1 = decode_strict_payload(&event.content)?;
    if payload.version != VERSION_V1 {
        return Err(WorkflowDraftError::UnsupportedVersion);
    }
    if payload.purpose != PURPOSE_V1 {
        return Err(WorkflowDraftError::WrongPurpose);
    }
    if payload.owner != expected.owner_pubkey {
        return Err(WorkflowDraftError::OwnerMismatch);
    }
    if payload.expires != tag_exp {
        return Err(WorkflowDraftError::BadTag);
    }
    check_timestamps(
        event.created_at,
        None,
        payload.expires,
        expected.max_expires,
        expected.now,
    )?;
    expected.scope.validate()?;
    payload.scope.validate()?;
    if payload.developer != expected.developer
        || payload.agent != expected.agent_pubkey
        || payload.channel_id != expected.channel_id
        || payload.thread_root != expected.thread_root
        || payload.scope != *expected.scope
    {
        return Err(WorkflowDraftError::ScopeMismatch);
    }
    if !is_valid_repository(&payload.repository) || payload.repository != expected.repository {
        return Err(WorkflowDraftError::InvalidField("repository"));
    }
    if !is_valid_base_ref(&payload.base_ref) || payload.base_ref != expected.base_ref {
        return Err(WorkflowDraftError::InvalidField("base_ref"));
    }
    if !is_valid_oid(&payload.base) || payload.base != expected.base {
        return Err(WorkflowDraftError::InvalidField("base"));
    }
    if !is_valid_workflow_path(&payload.path) {
        return Err(WorkflowDraftError::InvalidField("path"));
    }
    if !is_valid_sha256(&payload.content_sha256) {
        return Err(WorkflowDraftError::InvalidField("content_sha256"));
    }
    if let Some(tpl) = payload.template_path.as_deref() {
        if !is_valid_template_path(tpl) || tpl == payload.path {
            return Err(WorkflowDraftError::InvalidField("template_path"));
        }
    }
    if !is_valid_run_id(&payload.scope.run) {
        return Err(WorkflowDraftError::InvalidField("run"));
    }
    let expected_branch = expected_branch_for_run(&payload.scope.run);
    if !is_valid_branch(&payload.branch) || payload.branch != expected_branch {
        return Err(WorkflowDraftError::InvalidField("branch"));
    }
    if payload.merge_mode != MERGE_MODE {
        return Err(WorkflowDraftError::InvalidField("merge_mode"));
    }

    Ok(VerifiedWorkflowDraftApproval {
        event_id: event.id.clone(),
        owner_pubkey: payload.owner.clone(),
        created_at: event.created_at,
        payload: VerifiedWorkflowDraftPayload::V1(NormalizedWorkflowDraftV1 {
            repository: payload.repository,
            base_ref: payload.base_ref,
            base: payload.base,
            path: payload.path,
            content_sha256: payload.content_sha256,
            template_path: payload.template_path,
            run: payload.scope.run,
            branch: payload.branch,
            owner: payload.owner,
            expires: payload.expires,
            merge_mode: payload.merge_mode,
        }),
    })
}

/// Verifies a controller v2 owner-signed workflow draft event against an
/// exact proposal scope, candidate tree, patch digest, and post-proposal time.
pub fn verify_v2_event(
    event: &NostrWorkflowDraftEvent,
    expected: &ExpectedWorkflowDraftV2<'_>,
) -> Result<VerifiedWorkflowDraftApproval, WorkflowDraftError> {
    let tag_exp = verify_event_envelope(
        event,
        expected.owner_pubkey,
        expected.agent_pubkey,
        expected.channel_id,
        expected.thread_root,
        PURPOSE_V2,
    )?;
    let payload: SignedWorkflowDraftPayloadV2 = decode_strict_payload(&event.content)?;
    if payload.version != VERSION_V2 {
        return Err(WorkflowDraftError::UnsupportedVersion);
    }
    if payload.purpose != PURPOSE_V2 {
        return Err(WorkflowDraftError::WrongPurpose);
    }
    if payload.owner != expected.owner_pubkey {
        return Err(WorkflowDraftError::OwnerMismatch);
    }
    if payload.expires != tag_exp {
        return Err(WorkflowDraftError::BadTag);
    }
    check_timestamps(
        event.created_at,
        Some(expected.proposal_created_at),
        payload.expires,
        expected.max_expires,
        expected.now,
    )?;
    expected.scope.validate()?;
    payload.scope.validate()?;
    if payload.developer != expected.developer
        || payload.agent != expected.agent_pubkey
        || payload.channel_id != expected.channel_id
        || payload.thread_root != expected.thread_root
        || payload.scope != *expected.scope
    {
        return Err(WorkflowDraftError::ScopeMismatch);
    }
    if !is_valid_repository(&payload.repository) || payload.repository != expected.repository {
        return Err(WorkflowDraftError::InvalidField("repository"));
    }
    if !is_valid_base_ref(&payload.base_ref) || payload.base_ref != expected.base_ref {
        return Err(WorkflowDraftError::InvalidField("base_ref"));
    }
    if !is_valid_oid(&payload.base) || payload.base != expected.base {
        return Err(WorkflowDraftError::InvalidField("base"));
    }
    validate_v2_paths(&payload.paths)?;
    if payload.paths.as_slice() != expected.paths {
        return Err(WorkflowDraftError::InvalidField("paths"));
    }
    if !is_valid_oid(&payload.candidate_tree) || payload.candidate_tree != expected.candidate_tree {
        return Err(WorkflowDraftError::InvalidField("candidate_tree"));
    }
    if !is_valid_sha256(&payload.patch_sha256) || payload.patch_sha256 != expected.patch_sha256 {
        return Err(WorkflowDraftError::InvalidField("patch_sha256"));
    }
    if !is_valid_run_id(&payload.scope.run) {
        return Err(WorkflowDraftError::InvalidField("run"));
    }
    let expected_branch = expected_branch_for_run(&payload.scope.run);
    if !is_valid_branch(&payload.branch)
        || payload.branch != expected.branch
        || payload.branch != expected_branch
    {
        return Err(WorkflowDraftError::InvalidField("branch"));
    }
    if !payload.draft_only {
        return Err(WorkflowDraftError::InvalidField("draft_only"));
    }
    if payload.merge_mode != MERGE_MODE {
        return Err(WorkflowDraftError::InvalidField("merge_mode"));
    }

    Ok(VerifiedWorkflowDraftApproval {
        event_id: event.id.clone(),
        owner_pubkey: payload.owner.clone(),
        created_at: event.created_at,
        payload: VerifiedWorkflowDraftPayload::V2(NormalizedWorkflowDraftV2 {
            repository: payload.repository,
            base_ref: payload.base_ref,
            base: payload.base,
            paths: payload.paths,
            candidate_tree: payload.candidate_tree,
            patch_sha256: payload.patch_sha256,
            run: payload.scope.run,
            branch: payload.branch,
            owner: payload.owner,
            expires: payload.expires,
            draft_only: payload.draft_only,
            merge_mode: payload.merge_mode,
        }),
    })
}

fn check_timestamps(
    created_at: u64,
    min_created_at: Option<u64>,
    expires: u64,
    max_expires: Option<u64>,
    now: u64,
) -> Result<(), WorkflowDraftError> {
    if created_at > now.saturating_add(MAX_CREATED_AT_SKEW_SECS) {
        return Err(WorkflowDraftError::Stale);
    }
    if let Some(min_ts) = min_created_at {
        if created_at < min_ts {
            return Err(WorkflowDraftError::PredatesProposal);
        }
    }
    if created_at >= expires {
        return Err(WorkflowDraftError::Expired);
    }
    if expires == 0 || now >= expires {
        return Err(WorkflowDraftError::Expired);
    }
    if expires.saturating_sub(now) > MAX_LIFETIME_SECS {
        return Err(WorkflowDraftError::ExpiryTooLong);
    }
    if let Some(bound) = max_expires {
        if expires > bound {
            return Err(WorkflowDraftError::ExpiryTooLong);
        }
    }
    Ok(())
}

/// Explicit owner-scoped workflow proposal authorization for a specific
/// `(run_id, attempt)`. Never inferred from task text or worker input.
/// Attached to `PendingJobBind` at dispatch time and promoted into a full
/// `WorkflowProposalAssignment` only after `bind_thread` verifies the real
/// `(agent, channel_id, thread_root)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowProposalScope {
    pub run_id: String,
    pub attempt: String,
    pub target_id: String,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub branch: String,
    /// Exact sorted unique paths authorized for this isolated run/attempt.
    pub allowed_paths: Vec<String>,
    pub expires_at: u64,
    pub active: bool,
}

/// Trusted controller assignment binding an active run/attempt, job session,
/// agent, channel, thread, base commit, managed branch, and exact owner-approved
/// path scope before any worker proposal can be accepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowProposalAssignment {
    pub run_id: String,
    pub attempt: String,
    pub target_id: String,
    pub kitchen_id: String,
    pub session_id: String,
    pub agent_pubkey: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    #[serde(default)]
    pub project: String,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub branch: String,
    /// Exact sorted unique paths authorized for this isolated assignment.
    pub allowed_paths: Vec<String>,
    pub expires_at: u64,
    pub active: bool,
}

/// Persisted bounded metadata from an isolated worker's `buzz-job-git propose-workflow`
/// turn, allowing controller-private `ProposalStore` import and recovery when
/// private files arrive later without re-running the coder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingWorkflowProposalDelivery {
    pub run_id: String,
    pub attempt: String,
    /// 64-char lowercase hex Ghost Kitchen `ProposalStore` proposal ID.
    pub gk_proposal_id: String,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub branch: String,
    pub paths: Vec<String>,
    /// Canonical sorted denied workflow paths bound at worker completion for
    /// `status = "review_only"` (required on delayed recovery; `None` for `"proposed"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub denied_paths: Option<Vec<String>>,
    pub candidate_tree: String,
    pub patch_sha256: String,
    pub patch_bytes: u64,
    /// `awaiting_delivery` | `awaiting_delivery_review_only` | `ready_for_review` | `review_only` | `failed`
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controller_proposal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub created_at: u64,
    pub updated_at: u64,
}

impl PendingWorkflowProposalDelivery {
    /// Expected worker/private `ProposalStore` status when recovering an
    /// awaiting delivery without re-running the coder.
    pub fn expected_worker_status(&self) -> Option<WorkerProposalStatus> {
        match self.status.as_str() {
            "awaiting_delivery" => Some(WorkerProposalStatus::Proposed),
            "awaiting_delivery_review_only" => Some(WorkerProposalStatus::ReviewOnly),
            _ => None,
        }
    }
}

/// Validates a canonical proposal ID (`wfp-` followed by 32 lowercase hex chars).
pub fn is_valid_proposal_id(s: &str) -> bool {
    s.strip_prefix("wfp-")
        .is_some_and(|rest| is_lower_hex(rest, 32))
}

/// Recoverable private candidate reference persisted for a workflow proposal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowCandidateRef {
    /// Controller-private Git ref name (e.g. `refs/order-up/private/workflow-proposals/<id>`).
    pub candidate_ref: String,
    /// Immutable 40-char lowercase hex Git tree OID.
    pub candidate_tree: String,
    /// Immutable 64-char lowercase hex SHA-256 of the exact retained patch bytes.
    pub patch_sha256: String,
}

impl WorkflowCandidateRef {
    pub fn validate(&self) -> Result<(), WorkflowDraftError> {
        if !self
            .candidate_ref
            .starts_with("refs/order-up/private/workflow-proposals/")
            || self.candidate_ref.len() > 200
            || self.candidate_ref.contains("..")
            || !self
                .candidate_ref
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
        {
            return Err(WorkflowDraftError::InvalidField("candidate_ref"));
        }
        if !is_valid_oid(&self.candidate_tree) {
            return Err(WorkflowDraftError::InvalidField("candidate_tree"));
        }
        if !is_valid_sha256(&self.patch_sha256) {
            return Err(WorkflowDraftError::InvalidField("patch_sha256"));
        }
        Ok(())
    }
}

/// Complete persisted record for one owner-scoped workflow proposal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowProposalRecord {
    pub proposal_id: String,
    pub target_id: String,
    pub developer: String,
    pub owner_pubkey: String,
    pub agent_pubkey: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    pub scope: ScopeIds,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub branch: String,
    pub paths: Vec<String>,
    pub candidate: WorkflowCandidateRef,
    pub state: WorkflowProposalState,
    pub created_at: u64,
    pub expires_at: u64,
    pub verified_at: Option<u64>,
    pub approved_event_id: Option<String>,
    pub approved_at: Option<u64>,
    pub published_head: Option<String>,
    pub published_pr_url: Option<String>,
    pub last_failure_kind: Option<WorkflowProposalFailureKind>,
    pub last_failure_summary: Option<String>,
}

/// Sanitized observer view of a workflow proposal.
///
/// Intentionally excludes raw patch bytes, private signing material, and raw
/// approval payloads so observers can review scope, digests, and state only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowProposalMetadata {
    pub proposal_id: String,
    pub target_id: String,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub branch: String,
    pub paths: Vec<String>,
    pub candidate: WorkflowCandidateRef,
    pub state: WorkflowProposalState,
    pub created_at: u64,
    pub expires_at: u64,
    pub verified_at: Option<u64>,
    pub approved_event_id: Option<String>,
    pub approved_at: Option<u64>,
    pub published_head: Option<String>,
    pub published_pr_url: Option<String>,
    pub last_failure_kind: Option<WorkflowProposalFailureKind>,
    pub last_failure_summary: Option<String>,
    pub draft_only: bool,
    pub merge_mode: String,
}

impl WorkflowProposalRecord {
    /// Projects this persisted record into a sanitized observer-only view.
    pub fn sanitized_metadata(&self) -> WorkflowProposalMetadata {
        WorkflowProposalMetadata {
            proposal_id: self.proposal_id.clone(),
            target_id: self.target_id.clone(),
            repository: self.repository.clone(),
            base_ref: self.base_ref.clone(),
            base: self.base.clone(),
            branch: self.branch.clone(),
            paths: self.paths.clone(),
            candidate: self.candidate.clone(),
            state: self.state,
            created_at: self.created_at,
            expires_at: self.expires_at,
            verified_at: self.verified_at,
            approved_event_id: self.approved_event_id.clone(),
            approved_at: self.approved_at,
            published_head: self.published_head.clone(),
            published_pr_url: self.published_pr_url.clone(),
            last_failure_kind: self.last_failure_kind,
            last_failure_summary: self.last_failure_summary.clone(),
            draft_only: true,
            merge_mode: MERGE_MODE.to_owned(),
        }
    }
}

/// One append-only audit entry for a workflow proposal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowProposalAuditEntry {
    pub id: i64,
    pub proposal_id: String,
    pub event_kind: String,
    pub actor_role: WorkflowProposalActorRole,
    pub failure_kind: Option<WorkflowProposalFailureKind>,
    pub summary: String,
    pub created_at: u64,
}

/// Computes lowercase hex SHA-256 of exact bytes.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Derives the exact assigned Order Up branch for a lowercase run UUID.
pub fn expected_branch_for_run(run: &str) -> String {
    let short = run.get(..8).unwrap_or_default();
    format!("order-up/pa-{short}-{short}")
}

pub fn is_lower_hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn is_valid_oid(s: &str) -> bool {
    is_lower_hex(s, 40)
}

pub fn is_valid_sha256(s: &str) -> bool {
    is_lower_hex(s, 64)
}

pub fn is_valid_scope_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_SCOPE_ID_BYTES
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

pub fn is_valid_run_id(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    bytes.iter().enumerate().all(|(idx, &b)| {
        if matches!(idx, 8 | 13 | 18 | 23) {
            b == b'-'
        } else {
            b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
        }
    })
}

pub fn is_valid_repository(s: &str) -> bool {
    if s.is_empty() || s.len() > MAX_REPOSITORY_BYTES {
        return false;
    }
    let Some((owner, repo)) = s.split_once('/') else {
        return false;
    };
    if repo.contains('/') || owner.is_empty() || repo.is_empty() {
        return false;
    }
    if matches!(owner, "." | "..") || matches!(repo, "." | "..") {
        return false;
    }
    [owner, repo].iter().all(|part| {
        part.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    })
}

pub fn is_valid_base_ref(s: &str) -> bool {
    let bytes = s.as_bytes();
    if !(1..=100).contains(&bytes.len()) || !bytes[0].is_ascii_alphanumeric() {
        return false;
    }
    if s.contains("..") || s.contains("//") || s.ends_with('/') || s.ends_with(".lock") {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'))
}

pub fn is_valid_branch(s: &str) -> bool {
    let Some(rest) = s.strip_prefix("order-up/") else {
        return false;
    };
    let bytes = rest.as_bytes();
    (1..=151).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

/// Exact `.github/workflows/*.y(a)ml` file directly under `.github/workflows/`.
pub fn is_valid_workflow_path(path: &str) -> bool {
    if path.contains("..") {
        return false;
    }
    let Some(filename) = path.strip_prefix(".github/workflows/") else {
        return false;
    };
    let Some(stem) = filename
        .strip_suffix(".yml")
        .or_else(|| filename.strip_suffix(".yaml"))
    else {
        return false;
    };
    let bytes = stem.as_bytes();
    (1..=128).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Exact non-workflow template path (v1 compatibility).
pub fn is_valid_template_path(path: &str) -> bool {
    is_clean_ascii_rel_path(path)
        && !matches!(
            path.split('/')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase()
                .as_str(),
            ".git" | ".github" | ".gitmodules"
        )
}

/// Exact non-workflow CI test path allowed alongside workflow edits in v2.
/// Rejects `.git`, `.github`, `.gitmodules`, `AGENTS.md`, `.agents`, `.order-up.toml`,
/// and other protected policy/build roots (no blanket `.github` exceptions).
pub fn is_valid_ci_test_path(path: &str) -> bool {
    if !is_clean_ascii_rel_path(path) {
        return false;
    }
    let lower = path.to_ascii_lowercase();
    if lower == "agents.md" || lower.ends_with("/agents.md") {
        return false;
    }
    let first = lower.split('/').next().unwrap_or_default();
    !matches!(
        first,
        ".git"
            | ".github"
            | ".gitmodules"
            | ".agents"
            | ".cargo"
            | ".order-up.toml"
            | ".orderup.toml"
            | ".kitchen.toml"
            | ".mbx.toml"
            | "flake.nix"
            | "flake.lock"
            | "nix"
            | "nixos"
            | "scripts"
            | "justfile"
            | "makefile"
    ) && !lower.starts_with("v2/scripts/")
        && lower != "v2/flake.nix"
        && lower != "v2/flake.lock"
        && !lower.starts_with("v2/nix/")
}

fn is_clean_ascii_rel_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    if !(1..=256).contains(&bytes.len())
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains("//")
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'))
    {
        return false;
    }
    path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

/// Validates a v2 `paths` list: non-empty, bounded, strictly sorted & unique,
/// contains at least one `.github/workflows/*.y(a)ml`, and every element is
/// either a valid workflow path or a valid non-protected CI test path.
pub fn validate_v2_paths(paths: &[String]) -> Result<(), WorkflowDraftError> {
    if paths.is_empty() || paths.len() > MAX_PROPOSAL_PATHS {
        return Err(WorkflowDraftError::InvalidField("paths"));
    }
    if !paths.windows(2).all(|w| w[0] < w[1]) {
        return Err(WorkflowDraftError::InvalidField("paths"));
    }
    let mut has_workflow = false;
    for path in paths {
        if is_valid_workflow_path(path) {
            has_workflow = true;
        } else if !is_valid_ci_test_path(path) {
            return Err(WorkflowDraftError::InvalidField("paths"));
        }
    }
    if !has_workflow {
        return Err(WorkflowDraftError::InvalidField("paths"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_keys() -> ([u8; 32], String, [u8; 32], String) {
        let owner_sk = [0x11u8; 32];
        let owner_pk = hex::encode(bip340::xonly_pubkey_from_secret(&owner_sk).unwrap());
        let agent_sk = [0x22u8; 32];
        let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&agent_sk).unwrap());
        (owner_sk, owner_pk, agent_sk, agent_pk)
    }

    fn test_scope() -> (String, ScopeIds) {
        let run = "6dc176ae-7aa3-43b0-bcbf-bcd382b55819".to_owned();
        let scope = ScopeIds {
            kitchen: "kitchen-1".into(),
            run: run.clone(),
            session: "session-1".into(),
            attempt: "1".into(),
            project: "order-up".into(),
        };
        (run, scope)
    }

    #[test]
    fn v1_contract_preserved_and_consumed_once() {
        let (owner_sk, owner_pk, _agent_sk, agent_pk) = test_keys();
        let (run, scope) = test_scope();
        let channel_id = Uuid::from_bytes([0x33; 16]);
        let thread_root = "44".repeat(32);
        let now = 1_800_000_000;
        let payload = SignedWorkflowDraftPayloadV1 {
            version: VERSION_V1,
            purpose: PURPOSE_V1.into(),
            developer: "tee8z".into(),
            owner: owner_pk.clone(),
            agent: agent_pk.clone(),
            channel_id,
            thread_root: thread_root.clone(),
            scope: scope.clone(),
            repository: "tee8z/order-up".into(),
            base_ref: "main".into(),
            base: "a".repeat(40),
            path: ".github/workflows/ci.yml".into(),
            content_sha256: "b".repeat(64),
            template_path: Some("templates/ci.yml".into()),
            branch: expected_branch_for_run(&run),
            expires: now + 1800,
            merge_mode: MERGE_MODE.into(),
        };
        let event = sign_v1_event_with_secret(&owner_sk, &payload, now, &[0x01; 32]).unwrap();
        let expected = ExpectedWorkflowDraftV1 {
            developer: "tee8z",
            owner_pubkey: &owner_pk,
            agent_pubkey: &agent_pk,
            channel_id,
            thread_root: &thread_root,
            scope: &scope,
            repository: "tee8z/order-up",
            base_ref: "main",
            base: &payload.base,
            max_expires: None,
            now,
        };
        let verified = verify_v1_event(&event, &expected).unwrap();
        assert_eq!(verified.event_id(), event.id);
        let consumed = verified
            .into_consumed(|id, owner, exp| {
                assert_eq!(id, event.id);
                assert_eq!(owner, owner_pk);
                assert_eq!(exp, now + 1800);
                Ok::<(), ()>(())
            })
            .unwrap();
        assert!(matches!(
            consumed.payload(),
            VerifiedWorkflowDraftPayload::V1(_)
        ));
    }

    #[test]
    fn v2_contract_verifies_and_rejects_drift_replay_pre_proposal_and_unknowns() {
        let (owner_sk, owner_pk, agent_sk, agent_pk) = test_keys();
        let (run, scope) = test_scope();
        let channel_id = Uuid::from_bytes([0x55; 16]);
        let thread_root = "66".repeat(32);
        let proposal_created_at = 1_800_000_000;
        let approval_created_at = proposal_created_at + 15;
        let now = approval_created_at + 5;
        let paths = vec![
            ".github/workflows/ci.yml".to_owned(),
            "tests/workflow_ci_smoke.rs".to_owned(),
        ];
        let base = "1".repeat(40);
        let tree = "2".repeat(40);
        let patch_sha = "3".repeat(64);
        let branch = expected_branch_for_run(&run);

        let payload = SignedWorkflowDraftPayloadV2 {
            version: VERSION_V2,
            purpose: PURPOSE_V2.into(),
            developer: "tee8z".into(),
            owner: owner_pk.clone(),
            agent: agent_pk.clone(),
            channel_id,
            thread_root: thread_root.clone(),
            scope: scope.clone(),
            repository: "tee8z/order-up".into(),
            base_ref: "main".into(),
            base: base.clone(),
            paths: paths.clone(),
            candidate_tree: tree.clone(),
            patch_sha256: patch_sha.clone(),
            branch: branch.clone(),
            expires: now + 1800,
            draft_only: true,
            merge_mode: MERGE_MODE.into(),
        };
        let event =
            sign_v2_event_with_secret(&owner_sk, &payload, approval_created_at, &[0x02; 32])
                .unwrap();

        let expected = ExpectedWorkflowDraftV2 {
            developer: "tee8z",
            owner_pubkey: &owner_pk,
            agent_pubkey: &agent_pk,
            channel_id,
            thread_root: &thread_root,
            scope: &scope,
            repository: "tee8z/order-up",
            base_ref: "main",
            base: &base,
            branch: &branch,
            paths: &paths,
            candidate_tree: &tree,
            patch_sha256: &patch_sha,
            proposal_created_at,
            max_expires: None,
            now,
        };
        let verified = verify_v2_event(&event, &expected).unwrap();
        assert_eq!(verified.event_id(), event.id);

        // Pre-proposal approval rejected.
        let early_event =
            sign_v2_event_with_secret(&owner_sk, &payload, proposal_created_at - 1, &[0x03; 32])
                .unwrap();
        assert_eq!(
            verify_v2_event(&early_event, &expected).unwrap_err(),
            WorkflowDraftError::PredatesProposal
        );

        // Agent self-signing rejected as OwnerMismatch.
        let agent_signed =
            sign_v2_event_with_secret(&agent_sk, &payload, approval_created_at, &[0x04; 32])
                .unwrap();
        assert_eq!(
            verify_v2_event(&agent_signed, &expected).unwrap_err(),
            WorkflowDraftError::OwnerMismatch
        );

        // draft_only: false rejected.
        let mut non_draft = payload.clone();
        non_draft.draft_only = false;
        let non_draft_ev =
            sign_v2_event_with_secret(&owner_sk, &non_draft, approval_created_at, &[0x05; 32])
                .unwrap();
        assert_eq!(
            verify_v2_event(&non_draft_ev, &expected).unwrap_err(),
            WorkflowDraftError::InvalidField("draft_only")
        );

        // Blanket .github path rejected.
        let mut blanket_github = payload.clone();
        blanket_github.paths = vec![
            ".github/CODEOWNERS".to_owned(),
            ".github/workflows/ci.yml".to_owned(),
        ];
        let blanket_ev =
            sign_v2_event_with_secret(&owner_sk, &blanket_github, approval_created_at, &[0x06; 32])
                .unwrap();
        assert_eq!(
            verify_v2_event(&blanket_ev, &expected).unwrap_err(),
            WorkflowDraftError::InvalidField("paths")
        );

        // Unknown JSON field rejected.
        let raw_with_unknown = event
            .content
            .replace("\"draft_only\":true", "\"draft_only\":true,\"extra\":1");
        let unknown_ev = sign_event_raw(
            &owner_sk,
            PURPOSE_V2,
            payload.expires,
            approval_created_at,
            raw_with_unknown,
            &[0x07; 32],
        )
        .unwrap();
        assert_eq!(
            verify_v2_event(&unknown_ev, &expected).unwrap_err(),
            WorkflowDraftError::MalformedPayload
        );
    }

    #[test]
    fn v2_golden_fixture_matches_canonical_signed_event() {
        let (owner_sk, owner_pk, _agent_sk, agent_pk) = test_keys();
        let (run, scope) = test_scope();
        let channel_id = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();
        let thread_root = "44".repeat(32);
        let payload = SignedWorkflowDraftPayloadV2 {
            version: VERSION_V2,
            purpose: PURPOSE_V2.into(),
            developer: "tee8z".into(),
            owner: owner_pk,
            agent: agent_pk,
            channel_id,
            thread_root,
            scope,
            repository: "tee8z/order-up".into(),
            base_ref: "main".into(),
            base: "a".repeat(40),
            paths: vec![
                ".github/workflows/ci.yml".to_owned(),
                "tests/ci_smoke.rs".to_owned(),
            ],
            candidate_tree: "b".repeat(40),
            patch_sha256: "c".repeat(64),
            branch: expected_branch_for_run(&run),
            expires: 1_800_001_800,
            draft_only: true,
            merge_mode: MERGE_MODE.into(),
        };
        let event =
            sign_v2_event_with_secret(&owner_sk, &payload, 1_800_000_010, &[0x02; 32]).unwrap();
        let expected_json = format!("{}\n", serde_json::to_string_pretty(&event).unwrap());
        let actual_json = include_str!("../../../docs/fixtures/workflow-draft-v2.golden.json");
        assert_eq!(actual_json, expected_json);
    }

    #[test]
    fn ghost_kitchen_311_golden_v2_fixture_verifies_unchanged() {
        #[derive(Deserialize)]
        struct GkExpectedLaunch {
            developer: String,
            owner: String,
            agent: String,
            channel_id: Uuid,
            thread_root: String,
            repository: String,
            scope: ScopeIds,
        }
        #[derive(Deserialize)]
        struct GkGoldenFixture {
            event: NostrWorkflowDraftEvent,
            expected_launch: GkExpectedLaunch,
            payload: SignedWorkflowDraftPayloadV2,
            now: u64,
        }

        let raw = include_str!("../tests/fixtures/workflow_draft_v2.golden.json");
        let fixture: GkGoldenFixture =
            serde_json::from_str(raw).expect("parse Ghost Kitchen #311 golden fixture");
        let expected = ExpectedWorkflowDraftV2 {
            developer: &fixture.expected_launch.developer,
            owner_pubkey: &fixture.expected_launch.owner,
            agent_pubkey: &fixture.expected_launch.agent,
            channel_id: fixture.expected_launch.channel_id,
            thread_root: &fixture.expected_launch.thread_root,
            scope: &fixture.expected_launch.scope,
            repository: &fixture.expected_launch.repository,
            base_ref: &fixture.payload.base_ref,
            base: &fixture.payload.base,
            branch: &fixture.payload.branch,
            paths: &fixture.payload.paths,
            candidate_tree: &fixture.payload.candidate_tree,
            patch_sha256: &fixture.payload.patch_sha256,
            proposal_created_at: fixture.now,
            max_expires: Some(fixture.payload.expires),
            now: fixture.now,
        };
        let verified = verify_v2_event(&fixture.event, &expected)
            .expect("Ghost Kitchen #311 golden v2 fixture must verify cryptographically");
        assert_eq!(verified.event_id(), fixture.event.id);
        let VerifiedWorkflowDraftPayload::V2(norm) = verified.payload() else {
            panic!("expected v2 normalized payload");
        };
        assert!(norm.draft_only);
        assert_eq!(norm.merge_mode, MERGE_MODE);
        assert_eq!(norm.repository, "voltagecloud/ghost-kitchen");
        assert_eq!(
            norm.paths,
            vec![
                ".github/workflows/ci.yml".to_owned(),
                "voltage/images/buzz-agent/test-job-git-workflow.py".to_owned()
            ]
        );
    }
}
