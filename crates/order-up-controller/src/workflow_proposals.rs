//! Controller-side orchestration, trusted publisher client, and read-only
//! forge reconciliation for owner-authorized workflow draft proposals.
//!
//! Enforces:
//! - Default-off fail-closed gating (both controller and target must opt in).
//! - Trusted assignment binding for active run/attempt, session, agent,
//!   channel, thread, base, managed branch, and exact approved paths.
//! - Denied proposals remain recoverable for restricted review with zero
//!   publication capability.
//! - Atomic single-flight claim (`approved -> publishing`) before any
//!   publisher I/O so concurrent requests and restarts never republish.
//! - HTTPS-only publisher transport with no redirects in production
//!   (loopback HTTP gated strictly to `test`/`test-support`).
//! - Independent read-only forge evidence required for reconciliation of
//!   uncertain outcomes (never trusting caller-provided URL/OID alone).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use order_up_adapters::command::CommandRunner;
use order_up_core::config::TargetProfile;
use order_up_core::model::RunRow;
use order_up_core::workflow_proposals::{
    expected_branch_for_run, is_lower_hex, is_valid_base_ref, is_valid_branch, is_valid_oid,
    is_valid_proposal_id, is_valid_repository, is_valid_run_id, is_valid_sha256, sha256_hex,
    validate_v2_paths, verify_v2_event, ConsumedWorkflowDraftApproval, ExpectedWorkflowDraftV2,
    NostrWorkflowDraftEvent, ScopeIds, VerifiedWorkflowDraftPayload, WorkflowCandidateRef,
    WorkflowDraftError, WorkflowProposalActorRole, WorkflowProposalAssignment,
    WorkflowProposalAuditEntry, WorkflowProposalFailureKind, WorkflowProposalMetadata,
    WorkflowProposalRecord, WorkflowProposalState, MAX_LIFETIME_SECS, MAX_PATCH_BYTES, MERGE_MODE,
};
use order_up_db::{
    ClaimPublishOutcome, ConsumeApprovalEventOutcome, CreateWorkflowProposalRequest, OrderUpReadDb,
    OrderUpWriteDb, RestrictedWorkflowProposalBundle,
};
use order_up_policy::workflow_proposals::{
    validate_workflow_candidate_diff, VerifiedWorkflowCandidate, WorkflowPolicyViolation,
};

/// Controller-level workflow proposal trust prerequisites.
/// Strictly disabled by default; fails closed if disabled, missing enrolled
/// owner, or missing separate trusted publisher configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowProposalControllerConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub developer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enrolled_owner_pubkey: Option<String>,
    /// Base URL of the separate authenticated trusted publisher peer
    /// (`https://...` required in production; never falls back to worker launchers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_url: Option<String>,
    /// Path to a dedicated bearer token file for the trusted publisher peer
    /// (read per request; strictly separate from worker/job tokens).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_token_file: Option<PathBuf>,
}

impl WorkflowProposalControllerConfig {
    fn validate_prerequisites(&self, target: &TargetProfile) -> Result<(&str, &str), String> {
        if !self.enabled {
            return Err(
                "workflow proposals are disabled on this controller (default off)".to_owned(),
            );
        }
        if !target.workflow_proposals.enabled {
            return Err(format!(
                "workflow proposals are disabled for target `{}` (default off)",
                target.name
            ));
        }
        if let Err(err) = target.workflow_proposals.validate() {
            return Err(format!("invalid target workflow_proposals config: {err}"));
        }
        let developer = self
            .developer
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "missing enrolled developer identity".to_owned())?;
        let owner_pubkey = self
            .enrolled_owner_pubkey
            .as_deref()
            .map(str::trim)
            .filter(|s| is_lower_hex(s, 64))
            .ok_or_else(|| "missing valid enrolled owner public key".to_owned())?;
        Ok((developer, owner_pubkey))
    }

    /// Constructs the concrete authenticated HTTP trusted publisher client when
    /// both `publisher_url` and `publisher_token_file` are explicitly configured.
    /// Production builds require `https://` with redirects disabled.
    pub fn build_http_publisher(&self) -> Result<HttpTrustedWorkflowPublisher, String> {
        let url = self
            .publisher_url
            .as_deref()
            .map(str::trim)
            .filter(|u| !u.is_empty())
            .ok_or_else(|| {
                "trusted workflow publisher endpoint is not configured (disabled fail-closed; no worker launcher fallback)"
                    .to_owned()
            })?;
        let token_file = self.publisher_token_file.clone().ok_or_else(|| {
            "trusted workflow publisher bearer token file is not configured".to_owned()
        })?;
        #[cfg(any(test, feature = "test-support"))]
        if url.starts_with("http://127.0.0.1") || url.starts_with("http://localhost") {
            return HttpTrustedWorkflowPublisher::new_loopback_for_test(url.to_owned(), token_file);
        }
        HttpTrustedWorkflowPublisher::new(url.to_owned(), token_file)
    }
}

/// Worker-supplied candidate submission. Contains no tokens, grants, or approval claims.
#[derive(Debug, Clone)]
pub struct WorkerProposalSubmission {
    pub target_id: String,
    pub agent_pubkey: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    pub scope: ScopeIds,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub branch: String,
    pub paths: Vec<String>,
    pub candidate_tree: String,
    pub retained_patch: Vec<u8>,
    pub expires_at: u64,
}

/// Untrusted worker-supplied fields for authoritative controller submission.
/// Controller derives `run`, `attempt`, `target_id`, `repository`, `base_ref`,
/// `base`, `branch`, `developer`, `owner_pubkey`, and exact `allowed_paths`
/// authoritatively from controller DB and trusted assignment records.
#[derive(Debug, Clone)]
pub struct AuthoritativeProposalInput {
    pub kitchen_id: String,
    pub session_id: String,
    pub agent_pubkey: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    pub paths: Vec<String>,
    pub candidate_tree: String,
    pub retained_patch: Vec<u8>,
    pub expires_at: u64,
}

/// Optional trusted private artifact transport for reading candidate patch bytes
/// directly from an assigned job's private artifact store rather than untrusted
/// worker message text.
#[async_trait]
pub trait PrivateCandidateArtifactSource: Send + Sync {
    async fn fetch_private_patch(
        &self,
        assignment: &WorkflowProposalAssignment,
        artifact_ref: &str,
    ) -> Result<Vec<u8>, String>;
}

/// Independent read-only checker verifying the current remote base commit OID
/// at handoff time (fail closed on drift or unavailability).
#[async_trait]
pub trait RemoteBaseChecker: Send + Sync {
    async fn current_remote_base(&self, repository: &str, base_ref: &str)
        -> Result<String, String>;
}

/// Independent read-only forge observation of a candidate draft PR used to
/// reconcile ambiguous publish outcomes without trusting caller-supplied URLs or OIDs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedForgeDraftEvidence {
    pub repository: String,
    pub branch: String,
    pub base_ref: String,
    pub head_commit: String,
    pub head_signed: bool,
    pub head_tree: String,
    pub is_draft: bool,
    pub is_open: bool,
    pub pr_url: String,
}

/// Independent read-only forge query boundary for safe reconciliation of
/// `publishing` / `publish_uncertain` / `failed` proposals.
#[async_trait]
pub trait ReadOnlyForgeEvidence: Send + Sync {
    async fn observe_draft_pr(
        &self,
        repository: &str,
        branch: &str,
        expected_pr_url: Option<&str>,
    ) -> Result<Option<ObservedForgeDraftEvidence>, String>;
}

/// Typed publisher failure preserving recoverability and distinct failure classes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublisherFailure {
    Policy {
        detail: String,
    },
    Permission {
        detail: String,
    },
    Sign {
        detail: String,
    },
    Push {
        detail: String,
    },
    PullRequest {
        detail: String,
        pushed_head: Option<String>,
    },
    Ambiguous {
        detail: String,
        pushed_head: Option<String>,
    },
}

impl PublisherFailure {
    pub fn failure_kind(&self) -> WorkflowProposalFailureKind {
        match self {
            Self::Policy { .. } => WorkflowProposalFailureKind::Policy,
            Self::Permission { .. } => WorkflowProposalFailureKind::Permission,
            Self::Sign { .. } => WorkflowProposalFailureKind::Sign,
            Self::Push { .. } => WorkflowProposalFailureKind::Push,
            Self::PullRequest { .. } | Self::Ambiguous { .. } => {
                WorkflowProposalFailureKind::PullRequest
            }
        }
    }

    pub fn detail(&self) -> &str {
        match self {
            Self::Policy { detail }
            | Self::Permission { detail }
            | Self::Sign { detail }
            | Self::Push { detail }
            | Self::PullRequest { detail, .. }
            | Self::Ambiguous { detail, .. } => detail,
        }
    }

    pub fn pushed_head(&self) -> Option<&str> {
        match self {
            Self::PullRequest { pushed_head, .. } | Self::Ambiguous { pushed_head, .. } => {
                pushed_head.as_deref()
            }
            Self::Policy { .. }
            | Self::Permission { .. }
            | Self::Sign { .. }
            | Self::Push { .. } => None,
        }
    }

    pub fn is_ambiguous(&self) -> bool {
        matches!(self, Self::Ambiguous { .. })
    }
}

/// Output of a successful signed draft publication (`HTTP 200`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedWorkflowDraft {
    pub head_commit: String,
    pub pr_url: String,
    pub draft_only: bool,
    pub merge_mode: String,
}

/// Authenticated controller API request to submit a workflow proposal for an
/// existing authoritative run and active trusted assignment.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitWorkflowProposalRequest {
    pub run_id: String,
    pub kitchen_id: String,
    pub session_id: String,
    pub agent_pubkey: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    pub paths: Vec<String>,
    pub candidate_tree: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_hex: Option<String>,
    /// Optional private job artifact reference resolved via trusted transport.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_ref: Option<String>,
    pub expires_at: u64,
}

/// Authenticated controller API request carrying an authentic owner-signed
/// `kind: 24212` v2 approval event.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApproveWorkflowProposalRequest {
    pub event: NostrWorkflowDraftEvent,
}

/// Authenticated controller API request to hand off a verified, durably
/// approved workflow proposal to the separate trusted publisher.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HandoffWorkflowProposalRequest {
    pub commit_message: String,
    pub pr_title: String,
    pub pr_body: String,
}

/// Authenticated controller API request to reconcile an ambiguous publish
/// outcome using independent read-only forge evidence (optional hint URL only;
/// never trusted as proof).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconcileWorkflowProposalRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint_pr_url: Option<String>,
}

/// Sanitized Observer API response for `GET /api/v1/workflow-proposals/{id}`.
/// Never includes raw patch bytes or raw approval payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowProposalDetailResponse {
    pub proposal: WorkflowProposalMetadata,
    pub audit: Vec<WorkflowProposalAuditEntry>,
}

/// Trusted controller launch expectations transmitted alongside the original
/// signed `kind: 24212` event so the remote trusted publisher can independently
/// verify every bound field against controller records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedPublisherExpectedLaunch {
    pub developer: String,
    pub owner: String,
    pub agent: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    pub scope: ScopeIds,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub branch: String,
    pub paths: Vec<String>,
    pub max_expires: u64,
}

/// Linear non-`Clone` publication permit constructed ONLY after:
/// 1. Independent diff + structural YAML verification (`VerifiedWorkflowCandidate`)
/// 2. Durable single-use owner approval consumption (`ConsumedWorkflowDraftApproval`)
/// 3. Atomic single-flight DB claim (`approved -> publishing`)
#[derive(Debug)]
pub struct SignedDraftPublishPermit {
    proposal_id: String,
    proposal_created_at: u64,
    expected_launch: TrustedPublisherExpectedLaunch,
    candidate_ref: String,
    candidate_tree: String,
    patch_sha256: String,
    retained_patch: Vec<u8>,
    approval_event: NostrWorkflowDraftEvent,
    draft_only: bool,
    merge_mode: String,
    commit_message: String,
    pr_title: String,
    pr_body: String,
}

impl SignedDraftPublishPermit {
    pub fn proposal_id(&self) -> &str {
        &self.proposal_id
    }

    pub fn proposal_created_at(&self) -> u64 {
        self.proposal_created_at
    }

    pub fn expected_launch(&self) -> &TrustedPublisherExpectedLaunch {
        &self.expected_launch
    }

    pub fn repository(&self) -> &str {
        &self.expected_launch.repository
    }

    pub fn base_ref(&self) -> &str {
        &self.expected_launch.base_ref
    }

    pub fn base(&self) -> &str {
        &self.expected_launch.base
    }

    pub fn branch(&self) -> &str {
        &self.expected_launch.branch
    }

    pub fn paths(&self) -> &[String] {
        &self.expected_launch.paths
    }

    pub fn candidate_ref(&self) -> &str {
        &self.candidate_ref
    }

    pub fn candidate_tree(&self) -> &str {
        &self.candidate_tree
    }

    pub fn patch_sha256(&self) -> &str {
        &self.patch_sha256
    }

    pub fn retained_patch(&self) -> &[u8] {
        &self.retained_patch
    }

    pub fn approval_event(&self) -> &NostrWorkflowDraftEvent {
        &self.approval_event
    }

    pub fn approval_event_id(&self) -> &str {
        &self.approval_event.id
    }

    pub fn owner_pubkey(&self) -> &str {
        &self.expected_launch.owner
    }

    pub fn max_expires(&self) -> u64 {
        self.expected_launch.max_expires
    }

    pub fn draft_only(&self) -> bool {
        self.draft_only
    }

    pub fn merge_mode(&self) -> &str {
        &self.merge_mode
    }

    pub fn commit_message(&self) -> &str {
        &self.commit_message
    }

    pub fn pr_title(&self) -> &str {
        &self.pr_title
    }

    pub fn pr_body(&self) -> &str {
        &self.pr_body
    }
}

/// Trusted publisher boundary (separated from worker, observer, and verifier).
#[async_trait]
pub trait SignedDraftPublisher: Send + Sync {
    async fn publish_signed_draft(
        &self,
        permit: SignedDraftPublishPermit,
    ) -> Result<PublishedWorkflowDraft, PublisherFailure>;
}

/// Exact wire request sent to the separate authenticated trusted publisher peer
/// (`POST /v1/workflow-proposals/publish`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedPublisherHttpRequest {
    pub proposal_id: String,
    pub candidate_ref: String,
    pub candidate_tree: String,
    pub patch_sha256: String,
    pub patch_hex: String,
    pub approval_event: NostrWorkflowDraftEvent,
    pub proposal_created_at: u64,
    pub expected_launch: TrustedPublisherExpectedLaunch,
    pub commit_message: String,
    pub pr_title: String,
    pub pr_body: String,
    pub draft_only: bool,
    pub merge_mode: String,
}

/// Typed peer error payload returned by the trusted publisher peer.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct TrustedPublisherErrorBody {
    #[serde(default)]
    code: String,
    #[serde(default)]
    error: String,
    #[serde(default)]
    pushed_head: Option<String>,
}

/// Concrete authenticated HTTP client for the separate trusted workflow
/// publisher peer. Enforces `https://` with redirects disabled in production.
#[derive(Debug, Clone)]
pub struct HttpTrustedWorkflowPublisher {
    endpoint_url: String,
    token_file: PathBuf,
    client: reqwest::Client,
}

impl HttpTrustedWorkflowPublisher {
    /// Production constructor: enforces `https://` only with redirects disabled.
    pub fn new(base_url: String, token_file: PathBuf) -> Result<Self, String> {
        let trimmed = base_url.trim().trim_end_matches('/');
        if !trimmed.starts_with("https://") {
            return Err(
                "trusted workflow publisher URL must use https:// in production".to_owned(),
            );
        }
        Self::build(trimmed, token_file)
    }

    /// Isolated test constructor allowing loopback `http://127.0.0.1` or
    /// `http://localhost` only when compiled with `test` or `test-support`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn new_loopback_for_test(base_url: String, token_file: PathBuf) -> Result<Self, String> {
        let trimmed = base_url.trim().trim_end_matches('/');
        if !(trimmed.starts_with("https://")
            || trimmed.starts_with("http://127.0.0.1")
            || trimmed.starts_with("http://localhost"))
        {
            return Err(
                "isolated test publisher URL must use https:// or loopback http://".to_owned(),
            );
        }
        Self::build(trimmed, token_file)
    }

    fn build(trimmed: &str, token_file: PathBuf) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| format!("failed to build trusted publisher HTTP client: {e}"))?;
        Ok(Self {
            endpoint_url: format!("{trimmed}/v1/workflow-proposals/publish"),
            token_file,
            client,
        })
    }

    fn read_bearer_token(&self) -> Result<String, PublisherFailure> {
        let raw = std::fs::read_to_string(&self.token_file).map_err(|_| {
            PublisherFailure::Permission {
                detail: "trusted publisher bearer token file unreadable".to_owned(),
            }
        })?;
        let token = raw.trim().to_owned();
        if token.is_empty() {
            return Err(PublisherFailure::Permission {
                detail: "trusted publisher bearer token is empty".to_owned(),
            });
        }
        Ok(token)
    }
}

fn sanitize_peer_error(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| !c.is_control() || *c == ' ')
        .take(240)
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        fallback.to_owned()
    } else {
        trimmed.to_owned()
    }
}

#[async_trait]
impl SignedDraftPublisher for HttpTrustedWorkflowPublisher {
    async fn publish_signed_draft(
        &self,
        permit: SignedDraftPublishPermit,
    ) -> Result<PublishedWorkflowDraft, PublisherFailure> {
        if !is_valid_proposal_id(&permit.proposal_id) {
            return Err(PublisherFailure::Permission {
                detail: "invalid proposal_id format".to_owned(),
            });
        }
        let token = self.read_bearer_token()?;
        let body = TrustedPublisherHttpRequest {
            proposal_id: permit.proposal_id.clone(),
            candidate_ref: permit.candidate_ref.clone(),
            candidate_tree: permit.candidate_tree.clone(),
            patch_sha256: permit.patch_sha256.clone(),
            patch_hex: hex::encode(&permit.retained_patch),
            approval_event: permit.approval_event.clone(),
            proposal_created_at: permit.proposal_created_at,
            expected_launch: permit.expected_launch.clone(),
            commit_message: permit.commit_message.clone(),
            pr_title: permit.pr_title.clone(),
            pr_body: permit.pr_body.clone(),
            draft_only: permit.draft_only,
            merge_mode: permit.merge_mode.clone(),
        };

        let response = self
            .client
            .post(&self.endpoint_url)
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .map_err(|_| PublisherFailure::Ambiguous {
                detail: "trusted publisher transport error; publication outcome uncertain"
                    .to_owned(),
                pushed_head: None,
            })?;

        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|_| PublisherFailure::Ambiguous {
                detail: "trusted publisher response unreadable; publication outcome uncertain"
                    .to_owned(),
                pushed_head: None,
            })?;

        if status.is_success() {
            let parsed: PublishedWorkflowDraft =
                serde_json::from_str(&text).map_err(|_| PublisherFailure::Ambiguous {
                    detail: "trusted publisher returned malformed success response".to_owned(),
                    pushed_head: None,
                })?;
            return Ok(parsed);
        }

        let err_body = serde_json::from_str::<TrustedPublisherErrorBody>(&text).ok();
        let code = err_body
            .as_ref()
            .map(|b| b.code.clone())
            .unwrap_or_default();
        let fallback = format!("trusted publisher returned HTTP {}", status.as_u16());
        let detail = err_body
            .as_ref()
            .map(|b| sanitize_peer_error(&b.error, &fallback))
            .unwrap_or(fallback);
        let pushed_head = err_body
            .and_then(|b| b.pushed_head)
            .filter(|h| is_valid_oid(h));

        Err(match code.as_str() {
            "policy_denied" => PublisherFailure::Policy { detail },
            "permission_denied" => PublisherFailure::Permission { detail },
            "sign_failed" => PublisherFailure::Sign { detail },
            "push_failed" => PublisherFailure::Push { detail },
            "pr_failed" => PublisherFailure::PullRequest {
                detail,
                pushed_head,
            },
            "ambiguous_outcome" => PublisherFailure::Ambiguous {
                detail,
                pushed_head,
            },
            _ if status.as_u16() == 401 || status.as_u16() == 403 => {
                PublisherFailure::Permission { detail }
            }
            _ if status.as_u16() == 422 => PublisherFailure::Policy { detail },
            _ if status.as_u16() == 503 || status.as_u16() == 504 => PublisherFailure::Ambiguous {
                detail,
                pushed_head,
            },
            _ => PublisherFailure::PullRequest {
                detail,
                pushed_head,
            },
        })
    }
}

/// Typed errors returned by [`WorkflowProposalCoordinator`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowProposalCoordinatorError {
    Policy {
        proposal_id: Option<String>,
        violations: Vec<WorkflowPolicyViolation>,
        summary: String,
    },
    Permission {
        proposal_id: Option<String>,
        reason: String,
    },
    Sign {
        proposal_id: String,
        detail: String,
    },
    Push {
        proposal_id: String,
        detail: String,
    },
    PullRequest {
        proposal_id: String,
        detail: String,
        pushed_head: Option<String>,
    },
    Ambiguous {
        proposal_id: String,
        detail: String,
        pushed_head: Option<String>,
    },
    Storage(String),
}

impl std::fmt::Display for WorkflowProposalCoordinatorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Policy { summary, .. } => {
                write!(f, "workflow proposal policy failure: {summary}")
            }
            Self::Permission { reason, .. } => {
                write!(f, "workflow proposal permission failure: {reason}")
            }
            Self::Sign { detail, .. } => {
                write!(f, "workflow proposal signing failure: {detail}")
            }
            Self::Push { detail, .. } => {
                write!(f, "workflow proposal push failure: {detail}")
            }
            Self::PullRequest { detail, .. } => {
                write!(f, "workflow proposal pull request failure: {detail}")
            }
            Self::Ambiguous { detail, .. } => {
                write!(f, "workflow proposal publish outcome uncertain: {detail}")
            }
            Self::Storage(msg) => write!(f, "workflow proposal storage error: {msg}"),
        }
    }
}

impl std::error::Error for WorkflowProposalCoordinatorError {}

impl WorkflowProposalCoordinatorError {
    pub fn failure_kind(&self) -> Option<WorkflowProposalFailureKind> {
        match self {
            Self::Policy { .. } => Some(WorkflowProposalFailureKind::Policy),
            Self::Permission { .. } => Some(WorkflowProposalFailureKind::Permission),
            Self::Sign { .. } => Some(WorkflowProposalFailureKind::Sign),
            Self::Push { .. } => Some(WorkflowProposalFailureKind::Push),
            Self::PullRequest { .. } | Self::Ambiguous { .. } => {
                Some(WorkflowProposalFailureKind::PullRequest)
            }
            Self::Storage(_) => None,
        }
    }
}

/// Strictly read-only Observer role over workflow proposals and audit logs.
/// Never returns raw patch bytes or raw approval payloads.
#[derive(Clone)]
pub struct WorkflowProposalObserver {
    read_db: OrderUpReadDb,
}

impl WorkflowProposalObserver {
    pub fn new(read_db: OrderUpReadDb) -> Self {
        Self { read_db }
    }

    pub async fn get_proposal(
        &self,
        proposal_id: &str,
    ) -> Result<Option<WorkflowProposalMetadata>, WorkflowProposalCoordinatorError> {
        self.read_db
            .get_workflow_proposal_metadata(proposal_id)
            .await
            .map(|opt| opt.map(|rec| rec.sanitized_metadata()))
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))
    }

    pub async fn list_audit(
        &self,
        proposal_id: &str,
    ) -> Result<Vec<WorkflowProposalAuditEntry>, WorkflowProposalCoordinatorError> {
        self.read_db
            .list_workflow_proposal_audit(proposal_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))
    }

    pub async fn is_workflow_proposal_pr_or_run(
        &self,
        run_id: Option<&str>,
        pr_url: Option<&str>,
    ) -> Result<bool, WorkflowProposalCoordinatorError> {
        self.read_db
            .is_workflow_proposal_pr_or_run(run_id, pr_url)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))
    }
}

struct RestrictedProposalAccess<'a> {
    read_db: &'a OrderUpReadDb,
}

impl<'a> RestrictedProposalAccess<'a> {
    fn new(read_db: &'a OrderUpReadDb) -> Self {
        Self { read_db }
    }

    async fn load_bundle(
        &self,
        proposal_id: &str,
    ) -> Result<RestrictedWorkflowProposalBundle, WorkflowProposalCoordinatorError> {
        self.read_db
            .get_workflow_proposal_restricted(proposal_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "workflow proposal not found".to_owned(),
            })
    }
}

/// Controller coordinator orchestrating the isolated end-to-end workflow
/// proposal lifecycle with fail-closed gates, single-flight publication
/// claiming, and independent read-only forge reconciliation.
pub struct WorkflowProposalCoordinator {
    config: WorkflowProposalControllerConfig,
    db: OrderUpWriteDb,
}

impl WorkflowProposalCoordinator {
    pub fn new(config: WorkflowProposalControllerConfig, db: OrderUpWriteDb) -> Self {
        Self { config, db }
    }

    pub fn observer(&self) -> WorkflowProposalObserver {
        WorkflowProposalObserver::new(self.db.read_handle())
    }

    /// Restricted patch retrieval for trusted verifier / publisher callers only.
    pub async fn load_restricted_bundle_for_verifier_or_publisher(
        &self,
        proposal_id: &str,
    ) -> Result<RestrictedWorkflowProposalBundle, WorkflowProposalCoordinatorError> {
        let read_db = self.db.read_handle();
        RestrictedProposalAccess::new(&read_db)
            .load_bundle(proposal_id)
            .await
    }

    /// Registers a trusted controller assignment binding an active run/attempt,
    /// job session, agent, channel, thread, base, managed branch, and exact
    /// owner-approved path scope.
    pub async fn register_assignment(
        &self,
        assignment: WorkflowProposalAssignment,
    ) -> Result<(), WorkflowProposalCoordinatorError> {
        if validate_v2_paths(&assignment.allowed_paths).is_err() {
            return Err(WorkflowProposalCoordinatorError::Policy {
                proposal_id: None,
                violations: vec![WorkflowPolicyViolation::PathScopeViolation {
                    path: assignment.allowed_paths.join(", "),
                    reason: "assignment allowed_paths must be valid sorted v2 paths".to_owned(),
                }],
                summary: "invalid assignment allowed_paths".to_owned(),
            });
        }
        self.db
            .upsert_workflow_proposal_assignment(assignment)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))
    }

    /// Authoritative controller entry point: requires an active trusted
    /// [`WorkflowProposalAssignment`] matching the run, active attempt, session,
    /// agent, channel, thread, base, branch, and exact approved path scope.
    pub async fn propose_for_authoritative_run(
        &self,
        run: &RunRow,
        target: &TargetProfile,
        current_base: &str,
        input: AuthoritativeProposalInput,
        now: u64,
    ) -> Result<WorkflowProposalRecord, WorkflowProposalCoordinatorError> {
        if run.is_cancelled() {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "cannot propose workflow for a cancelled run".to_owned(),
            });
        }
        let attempt_str = run.attempt.to_string();
        let assignment = self
            .db
            .read_handle()
            .get_workflow_proposal_assignment(&run.id, &attempt_str)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "missing trusted workflow proposal assignment for run/attempt".to_owned(),
            })?;

        let branch = expected_branch_for_run(&run.id);
        if !assignment.active || now >= assignment.expires_at {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "trusted workflow proposal assignment is inactive or expired".to_owned(),
            });
        }
        if assignment.target_id != run.target_id
            || assignment.kitchen_id != input.kitchen_id
            || assignment.session_id != input.session_id
            || assignment.agent_pubkey != input.agent_pubkey
            || assignment.channel_id != input.channel_id
            || assignment.thread_root != input.thread_root
            || assignment.repository != target.repository
            || assignment.base_ref != target.branch
            || assignment.base != current_base
            || assignment.branch != branch
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "proposal submission does not match trusted controller assignment"
                    .to_owned(),
            });
        }

        let allowed_set: BTreeSet<&str> = assignment
            .allowed_paths
            .iter()
            .map(String::as_str)
            .collect();
        if input.paths.is_empty() || !input.paths.iter().all(|p| allowed_set.contains(p.as_str())) {
            return Err(WorkflowProposalCoordinatorError::Policy {
                proposal_id: None,
                violations: vec![WorkflowPolicyViolation::PathScopeViolation {
                    path: input.paths.join(", "),
                    reason: "submitted paths exceed exact owner-approved assignment scope"
                        .to_owned(),
                }],
                summary: "submitted paths exceed assignment scope".to_owned(),
            });
        }

        let scope = ScopeIds {
            kitchen: input.kitchen_id,
            run: run.id.clone(),
            session: input.session_id,
            attempt: attempt_str,
            project: target.project.clone(),
        };
        let submission = WorkerProposalSubmission {
            target_id: run.target_id.clone(),
            agent_pubkey: input.agent_pubkey,
            channel_id: input.channel_id,
            thread_root: input.thread_root,
            scope,
            repository: target.repository.clone(),
            base_ref: target.branch.clone(),
            base: current_base.to_owned(),
            branch,
            paths: input.paths,
            candidate_tree: input.candidate_tree,
            retained_patch: input.retained_patch,
            expires_at: input.expires_at.min(assignment.expires_at),
        };
        self.propose_candidate(target, submission, now).await
    }

    /// Step 1: Records an isolated worker proposal with a recoverable private
    /// candidate reference, immutable `candidate_tree`, and `patch_sha256`.
    /// Retention grants ZERO permission to publish.
    pub async fn propose_candidate(
        &self,
        target: &TargetProfile,
        submission: WorkerProposalSubmission,
        now: u64,
    ) -> Result<WorkflowProposalRecord, WorkflowProposalCoordinatorError> {
        let (developer, owner_pubkey) =
            self.config
                .validate_prerequisites(target)
                .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                    proposal_id: None,
                    reason,
                })?;

        if submission.repository != target.repository
            || !is_valid_repository(&submission.repository)
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "proposal repository does not match enrolled target".to_owned(),
            });
        }
        if submission.base_ref != target.branch || !is_valid_base_ref(&submission.base_ref) {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "proposal base_ref does not match enrolled target branch".to_owned(),
            });
        }
        if !is_valid_oid(&submission.base) || !is_valid_oid(&submission.candidate_tree) {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "proposal base or candidate_tree is not a 40-hex OID".to_owned(),
            });
        }
        if !is_lower_hex(&submission.agent_pubkey, 64)
            || submission.agent_pubkey == owner_pubkey
            || submission.channel_id.is_nil()
            || !is_lower_hex(&submission.thread_root, 64)
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "invalid agent, channel, or thread binding (self-approval forbidden)"
                    .to_owned(),
            });
        }
        if submission.scope.validate().is_err() || !is_valid_run_id(&submission.scope.run) {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "invalid proposal run/attempt scope".to_owned(),
            });
        }
        let expected_branch = expected_branch_for_run(&submission.scope.run);
        if !is_valid_branch(&submission.branch) || submission.branch != expected_branch {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!(
                    "proposal branch `{}` does not match managed branch `{expected_branch}`",
                    submission.branch
                ),
            });
        }
        let max_lifetime = target
            .workflow_proposals
            .effective_max_lifetime_secs()
            .min(MAX_LIFETIME_SECS);
        if submission.expires_at <= now || submission.expires_at.saturating_sub(now) > max_lifetime
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "proposal expiry is expired or exceeds allowed lifetime".to_owned(),
            });
        }
        if validate_v2_paths(&submission.paths).is_err() {
            return Err(WorkflowProposalCoordinatorError::Policy {
                proposal_id: None,
                violations: vec![WorkflowPolicyViolation::PathScopeViolation {
                    path: submission.paths.join(", "),
                    reason:
                        "paths must be sorted, unique, exact ASCII repo-relative paths with at least one workflow"
                            .to_owned(),
                }],
                summary: "invalid proposal paths".to_owned(),
            });
        }
        if submission.retained_patch.is_empty() || submission.retained_patch.len() > MAX_PATCH_BYTES
        {
            return Err(WorkflowProposalCoordinatorError::Policy {
                proposal_id: None,
                violations: vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
                    reason: "retained patch is empty or exceeds 16 MiB".to_owned(),
                }],
                summary: "invalid retained patch size".to_owned(),
            });
        }

        let proposal_id = format!("wfp-{}", Uuid::new_v4().simple());
        let patch_sha256 = sha256_hex(&submission.retained_patch);
        let candidate = WorkflowCandidateRef {
            candidate_ref: format!("refs/order-up/private/workflow-proposals/{proposal_id}"),
            candidate_tree: submission.candidate_tree.clone(),
            patch_sha256,
        };
        candidate
            .validate()
            .map_err(|e| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: e.to_string(),
            })?;

        let req = CreateWorkflowProposalRequest {
            proposal_id: proposal_id.clone(),
            target_id: submission.target_id,
            developer: developer.to_owned(),
            owner_pubkey: owner_pubkey.to_owned(),
            agent_pubkey: submission.agent_pubkey,
            channel_id: submission.channel_id,
            thread_root: submission.thread_root,
            scope: submission.scope,
            repository: submission.repository,
            base_ref: submission.base_ref,
            base: submission.base,
            branch: submission.branch,
            paths: submission.paths,
            candidate,
            retained_patch: submission.retained_patch,
            created_at: now,
            expires_at: submission.expires_at,
        };
        self.db
            .create_workflow_proposal(req)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?;

        let record = self
            .db
            .read_handle()
            .get_workflow_proposal_metadata(&proposal_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| {
                WorkflowProposalCoordinatorError::Storage(
                    "created workflow proposal missing on readback".to_owned(),
                )
            })?;
        Ok(record)
    }

    /// Step 2 (Verifier authority): Uses restricted patch access to run
    /// independent complete diff validation and structural YAML policy review.
    /// Denied proposals remain recoverable for restricted review with zero
    /// publication capability.
    pub async fn verify_proposal(
        &self,
        runner: &dyn CommandRunner,
        repo: &Path,
        target: &TargetProfile,
        proposal_id: &str,
        now: u64,
    ) -> Result<VerifiedWorkflowCandidate, WorkflowProposalCoordinatorError> {
        self.config
            .validate_prerequisites(target)
            .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason,
            })?;

        let read_db = self.db.read_handle();
        let bundle = RestrictedProposalAccess::new(&read_db)
            .load_bundle(proposal_id)
            .await?;
        let proposal = bundle.record;
        let retained_patch = bundle.retained_patch;

        if now >= proposal.expires_at {
            let reason = "workflow proposal expired before verification".to_owned();
            let _ = self
                .db
                .record_workflow_proposal_failure(
                    proposal_id.to_owned(),
                    WorkflowProposalActorRole::Verifier,
                    WorkflowProposalFailureKind::Permission,
                    reason.clone(),
                    None,
                    now,
                )
                .await;
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason,
            });
        }

        match validate_workflow_candidate_diff(
            runner,
            repo,
            &proposal.base,
            &proposal.candidate.candidate_tree,
            &proposal.paths,
            &target.workflow_proposals.allowed_ci_test_paths,
            &retained_patch,
            &proposal.candidate.patch_sha256,
        )
        .await
        {
            Ok(verified) => {
                let summary = format!(
                    "Verified complete diff ({} path(s), {} workflow file(s)) and structural YAML policy review",
                    verified.paths().len(),
                    verified.workflow_paths().len()
                );
                self.db
                    .mark_workflow_proposal_verified(proposal_id.to_owned(), now, summary)
                    .await
                    .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?;
                Ok(verified)
            }
            Err(violations) => {
                let summary = violations
                    .iter()
                    .map(WorkflowPolicyViolation::summary)
                    .collect::<Vec<_>>()
                    .join("; ");
                let _ = self
                    .db
                    .record_workflow_proposal_failure(
                        proposal_id.to_owned(),
                        WorkflowProposalActorRole::Verifier,
                        WorkflowProposalFailureKind::Policy,
                        summary.clone(),
                        None,
                        now,
                    )
                    .await;
                Err(WorkflowProposalCoordinatorError::Policy {
                    proposal_id: Some(proposal_id.to_owned()),
                    violations,
                    summary,
                })
            }
        }
    }

    /// Step 3 (Owner Approval Gate): Verifies an authentic owner-signed `kind: 24212`
    /// v2 event created at or after proposal creation, durably consumes its unique
    /// event ID once, and persists the original signed event JSON for the trusted
    /// publisher. Refuses policy-denied proposals (zero publication capability).
    pub async fn verify_and_consume_owner_approval(
        &self,
        target: &TargetProfile,
        proposal_id: &str,
        approval_event: Option<&NostrWorkflowDraftEvent>,
        now: u64,
    ) -> Result<ConsumedWorkflowDraftApproval, WorkflowProposalCoordinatorError> {
        let (developer, owner_pubkey) =
            self.config
                .validate_prerequisites(target)
                .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                    proposal_id: Some(proposal_id.to_owned()),
                    reason,
                })?;

        let proposal = self
            .db
            .read_handle()
            .get_workflow_proposal_metadata(proposal_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "workflow proposal not found".to_owned(),
            })?;

        if proposal.state == WorkflowProposalState::Failed
            && proposal.last_failure_kind == Some(WorkflowProposalFailureKind::Policy)
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "policy-denied workflow proposal has no publication capability".to_owned(),
            });
        }

        let Some(event) = approval_event else {
            let reason = "fresh authentic owner-signed approval event is absent".to_owned();
            let _ = self
                .db
                .record_workflow_proposal_failure(
                    proposal_id.to_owned(),
                    WorkflowProposalActorRole::Owner,
                    WorkflowProposalFailureKind::Permission,
                    reason.clone(),
                    None,
                    now,
                )
                .await;
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason,
            });
        };

        if proposal.owner_pubkey != owner_pubkey || proposal.developer != developer {
            let reason = "enrolled owner or developer drifted from proposal".to_owned();
            let _ = self
                .db
                .record_workflow_proposal_failure(
                    proposal_id.to_owned(),
                    WorkflowProposalActorRole::Owner,
                    WorkflowProposalFailureKind::Permission,
                    reason.clone(),
                    None,
                    now,
                )
                .await;
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason,
            });
        }

        let max_bound = now
            .saturating_add(target.workflow_proposals.effective_max_lifetime_secs())
            .min(proposal.expires_at);
        let expected = ExpectedWorkflowDraftV2 {
            developer,
            owner_pubkey,
            agent_pubkey: &proposal.agent_pubkey,
            channel_id: proposal.channel_id,
            thread_root: &proposal.thread_root,
            scope: &proposal.scope,
            repository: &proposal.repository,
            base_ref: &proposal.base_ref,
            base: &proposal.base,
            branch: &proposal.branch,
            paths: &proposal.paths,
            candidate_tree: &proposal.candidate.candidate_tree,
            patch_sha256: &proposal.candidate.patch_sha256,
            proposal_created_at: proposal.created_at,
            max_expires: Some(max_bound),
            now,
        };

        let verified = match verify_v2_event(event, &expected) {
            Ok(v) => v,
            Err(err) => {
                let reason = format!("owner approval verification failed: {err}");
                let _ = self
                    .db
                    .record_workflow_proposal_failure(
                        proposal_id.to_owned(),
                        WorkflowProposalActorRole::Owner,
                        WorkflowProposalFailureKind::Permission,
                        reason.clone(),
                        None,
                        now,
                    )
                    .await;
                return Err(WorkflowProposalCoordinatorError::Permission {
                    proposal_id: Some(proposal_id.to_owned()),
                    reason,
                });
            }
        };

        let event_json = serde_json::to_string(event).map_err(|_| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "could not serialize owner approval event".to_owned(),
            }
        })?;

        let db = self.db.clone();
        let pid = proposal_id.to_owned();
        verified
            .consume_with(|event_id, owner_pk, expires_at| async move {
                match db
                    .consume_workflow_approval_event(
                        pid.clone(),
                        event_id,
                        event_json,
                        owner_pk,
                        expires_at,
                        now,
                    )
                    .await
                {
                    Ok(ConsumeApprovalEventOutcome::Consumed) => Ok(()),
                    Ok(ConsumeApprovalEventOutcome::AlreadyConsumed) => {
                        let reason = WorkflowDraftError::Replayed.to_string();
                        Err(WorkflowProposalCoordinatorError::Permission {
                            proposal_id: Some(pid),
                            reason,
                        })
                    }
                    Ok(ConsumeApprovalEventOutcome::ProposalNotFound) => {
                        Err(WorkflowProposalCoordinatorError::Permission {
                            proposal_id: Some(pid),
                            reason: "workflow proposal not found".to_owned(),
                        })
                    }
                    Err(e) => Err(WorkflowProposalCoordinatorError::Storage(e.to_string())),
                }
            })
            .await
    }

    /// Step 4 (Direct linear-proof handoff): Atomically claims `approved -> publishing`
    /// BEFORE any publisher I/O, verifies all bindings, and dispatches to the
    /// trusted publisher.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_signed_draft(
        &self,
        publisher: &dyn SignedDraftPublisher,
        target: &TargetProfile,
        proposal_id: &str,
        verified_candidate: VerifiedWorkflowCandidate,
        consumed_approval: ConsumedWorkflowDraftApproval,
        commit_message: String,
        pr_title: String,
        pr_body: String,
        now: u64,
    ) -> Result<PublishedWorkflowDraft, WorkflowProposalCoordinatorError> {
        let (developer, owner_pubkey) =
            self.config
                .validate_prerequisites(target)
                .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                    proposal_id: Some(proposal_id.to_owned()),
                    reason,
                })?;

        let read_db = self.db.read_handle();
        let bundle = RestrictedProposalAccess::new(&read_db)
            .load_bundle(proposal_id)
            .await?;
        let proposal = bundle.record;
        let retained_patch = bundle.retained_patch;
        let approved_event_json = bundle.approved_event_json.ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "original signed owner approval event is missing from durable state"
                    .to_owned(),
            }
        })?;
        let approval_event = NostrWorkflowDraftEvent::from_json_strict(&approved_event_json)
            .map_err(|_| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "stored signed owner approval event failed strict decode".to_owned(),
            })?;

        let VerifiedWorkflowDraftPayload::V2(approved) = consumed_approval.payload() else {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "publisher requires a v2 workflow draft approval".to_owned(),
            });
        };

        let max_expires = now
            .saturating_add(target.workflow_proposals.effective_max_lifetime_secs())
            .min(proposal.expires_at);
        let binding_ok = proposal.developer == developer
            && proposal.owner_pubkey == owner_pubkey
            && proposal.repository == target.repository
            && proposal.base_ref == target.branch
            && proposal.branch == expected_branch_for_run(&proposal.scope.run)
            && approval_event.id == consumed_approval.event_id()
            && approval_event.verify_signature().is_ok()
            && verified_candidate.base() == proposal.base
            && verified_candidate.candidate_tree() == proposal.candidate.candidate_tree
            && verified_candidate.patch_sha256() == proposal.candidate.patch_sha256
            && verified_candidate.paths() == proposal.paths.as_slice()
            && approved.repository == proposal.repository
            && approved.base_ref == proposal.base_ref
            && approved.base == proposal.base
            && approved.branch == proposal.branch
            && approved.paths == proposal.paths
            && approved.candidate_tree == proposal.candidate.candidate_tree
            && approved.patch_sha256 == proposal.candidate.patch_sha256
            && approved.draft_only
            && approved.merge_mode == MERGE_MODE
            && sha256_hex(&retained_patch) == proposal.candidate.patch_sha256
            && is_valid_sha256(&proposal.candidate.patch_sha256)
            && now < approved.expires
            && now < proposal.expires_at;

        if !binding_ok {
            let reason =
                "candidate, approval, target, or proposal drifted or expired before publisher handoff"
                    .to_owned();
            let _ = self
                .db
                .record_workflow_proposal_failure(
                    proposal_id.to_owned(),
                    WorkflowProposalActorRole::Publisher,
                    WorkflowProposalFailureKind::Permission,
                    reason.clone(),
                    None,
                    now,
                )
                .await;
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason,
            });
        }

        // Atomic single-flight claim BEFORE any publisher I/O.
        match self
            .db
            .claim_workflow_proposal_for_publish(proposal_id.to_owned(), now)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
        {
            ClaimPublishOutcome::Claimed => {}
            ClaimPublishOutcome::AlreadyClaimedOrNotApproved => {
                return Err(WorkflowProposalCoordinatorError::Permission {
                    proposal_id: Some(proposal_id.to_owned()),
                    reason:
                        "workflow proposal is not in `approved` state or was already claimed for publication"
                            .to_owned(),
                });
            }
        }

        let permit = SignedDraftPublishPermit {
            proposal_id: proposal.proposal_id.clone(),
            proposal_created_at: proposal.created_at,
            expected_launch: TrustedPublisherExpectedLaunch {
                developer: proposal.developer.clone(),
                owner: proposal.owner_pubkey.clone(),
                agent: proposal.agent_pubkey.clone(),
                channel_id: proposal.channel_id,
                thread_root: proposal.thread_root.clone(),
                scope: proposal.scope.clone(),
                repository: proposal.repository.clone(),
                base_ref: proposal.base_ref.clone(),
                base: proposal.base.clone(),
                branch: proposal.branch.clone(),
                paths: proposal.paths.clone(),
                max_expires,
            },
            candidate_ref: proposal.candidate.candidate_ref.clone(),
            candidate_tree: proposal.candidate.candidate_tree.clone(),
            patch_sha256: proposal.candidate.patch_sha256.clone(),
            retained_patch,
            approval_event,
            draft_only: true,
            merge_mode: MERGE_MODE.to_owned(),
            commit_message,
            pr_title,
            pr_body,
        };

        self.dispatch_permit(publisher, proposal_id, permit, now)
            .await
    }

    /// Controller handler handoff path: rechecks live active attempt, trusted
    /// assignment, expiry, current remote base, independent diff/policy, and
    /// consumed original signed event, then atomically claims `approved -> publishing`
    /// BEFORE any publisher I/O.
    #[allow(clippy::too_many_arguments)]
    pub async fn handoff_approved_proposal(
        &self,
        runner: &dyn CommandRunner,
        repo: &Path,
        publisher: &dyn SignedDraftPublisher,
        remote_base_checker: &dyn RemoteBaseChecker,
        run: &RunRow,
        target: &TargetProfile,
        proposal_id: &str,
        commit_message: String,
        pr_title: String,
        pr_body: String,
        now: u64,
    ) -> Result<PublishedWorkflowDraft, WorkflowProposalCoordinatorError> {
        let (developer, owner_pubkey) =
            self.config
                .validate_prerequisites(target)
                .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                    proposal_id: Some(proposal_id.to_owned()),
                    reason,
                })?;

        let read_db = self.db.read_handle();
        let bundle = RestrictedProposalAccess::new(&read_db)
            .load_bundle(proposal_id)
            .await?;
        let proposal = bundle.record;
        let retained_patch = bundle.retained_patch;

        if proposal.state != WorkflowProposalState::Approved {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!(
                    "proposal must be in `approved` state for publisher handoff (got `{}`)",
                    proposal.state.as_str()
                ),
            });
        }

        // Recheck active run, active attempt, and trusted assignment.
        if run.is_cancelled()
            || run.id != proposal.scope.run
            || run.attempt.to_string() != proposal.scope.attempt
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "authoritative run is cancelled or active attempt drifted before handoff"
                    .to_owned(),
            });
        }
        let assignment = read_db
            .get_workflow_proposal_assignment(&proposal.scope.run, &proposal.scope.attempt)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "trusted workflow proposal assignment missing at handoff".to_owned(),
            })?;
        if !assignment.active
            || now >= assignment.expires_at
            || assignment.target_id != proposal.target_id
            || assignment.kitchen_id != proposal.scope.kitchen
            || assignment.session_id != proposal.scope.session
            || assignment.agent_pubkey != proposal.agent_pubkey
            || assignment.channel_id != proposal.channel_id
            || assignment.thread_root != proposal.thread_root
            || assignment.repository != proposal.repository
            || assignment.base_ref != proposal.base_ref
            || assignment.base != proposal.base
            || assignment.branch != proposal.branch
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "trusted workflow proposal assignment is inactive, expired, or drifted"
                    .to_owned(),
            });
        }

        // Recheck current remote base commit (fail closed if unavailable or moved).
        let remote_base = remote_base_checker
            .current_remote_base(&proposal.repository, &proposal.base_ref)
            .await
            .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!("could not verify current remote base before handoff: {reason}"),
            })?;
        let run_base = run.base.as_deref().map(str::trim).unwrap_or_default();
        if remote_base != proposal.base
            || run_base != proposal.base
            || proposal.repository != target.repository
            || proposal.base_ref != target.branch
            || proposal.branch != expected_branch_for_run(&proposal.scope.run)
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "remote base, run base, repository, target branch, or managed branch drifted before handoff".to_owned(),
            });
        }

        // Re-verify complete diff and structural YAML policy independently.
        let verified_candidate = validate_workflow_candidate_diff(
            runner,
            repo,
            &proposal.base,
            &proposal.candidate.candidate_tree,
            &proposal.paths,
            &target.workflow_proposals.allowed_ci_test_paths,
            &retained_patch,
            &proposal.candidate.patch_sha256,
        )
        .await
        .map_err(|violations| {
            let summary = violations
                .iter()
                .map(WorkflowPolicyViolation::summary)
                .collect::<Vec<_>>()
                .join("; ");
            WorkflowProposalCoordinatorError::Policy {
                proposal_id: Some(proposal_id.to_owned()),
                violations,
                summary,
            }
        })?;

        // Re-verify original signed event (already durably consumed at approval time).
        let event_json = bundle.approved_event_json.ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "missing original signed owner approval event".to_owned(),
            }
        })?;
        let approval_event =
            NostrWorkflowDraftEvent::from_json_strict(&event_json).map_err(|_| {
                WorkflowProposalCoordinatorError::Permission {
                    proposal_id: Some(proposal_id.to_owned()),
                    reason: "stored signed owner approval event failed strict decode".to_owned(),
                }
            })?;
        if proposal.approved_event_id.as_deref() != Some(approval_event.id.as_str()) {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "stored approval event ID does not match consumed record".to_owned(),
            });
        }
        let max_expires = now
            .saturating_add(target.workflow_proposals.effective_max_lifetime_secs())
            .min(proposal.expires_at)
            .min(assignment.expires_at);
        let expected = ExpectedWorkflowDraftV2 {
            developer,
            owner_pubkey,
            agent_pubkey: &proposal.agent_pubkey,
            channel_id: proposal.channel_id,
            thread_root: &proposal.thread_root,
            scope: &proposal.scope,
            repository: &proposal.repository,
            base_ref: &proposal.base_ref,
            base: &proposal.base,
            branch: &proposal.branch,
            paths: &proposal.paths,
            candidate_tree: &proposal.candidate.candidate_tree,
            patch_sha256: &proposal.candidate.patch_sha256,
            proposal_created_at: proposal.created_at,
            max_expires: Some(max_expires),
            now,
        };
        let _verified_approval = verify_v2_event(&approval_event, &expected).map_err(|err| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!("consumed approval failed handoff re-verification: {err}"),
            }
        })?;

        // Atomic single-flight claim (`approved -> publishing`) BEFORE any publisher I/O.
        match self
            .db
            .claim_workflow_proposal_for_publish(proposal_id.to_owned(), now)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
        {
            ClaimPublishOutcome::Claimed => {}
            ClaimPublishOutcome::AlreadyClaimedOrNotApproved => {
                return Err(WorkflowProposalCoordinatorError::Permission {
                    proposal_id: Some(proposal_id.to_owned()),
                    reason:
                        "workflow proposal was already claimed for publication (concurrent handoff or restart)"
                            .to_owned(),
                });
            }
        }

        let permit = SignedDraftPublishPermit {
            proposal_id: proposal.proposal_id.clone(),
            proposal_created_at: proposal.created_at,
            expected_launch: TrustedPublisherExpectedLaunch {
                developer: developer.to_owned(),
                owner: owner_pubkey.to_owned(),
                agent: proposal.agent_pubkey.clone(),
                channel_id: proposal.channel_id,
                thread_root: proposal.thread_root.clone(),
                scope: proposal.scope.clone(),
                repository: proposal.repository.clone(),
                base_ref: proposal.base_ref.clone(),
                base: verified_candidate.base().to_owned(),
                branch: proposal.branch.clone(),
                paths: verified_candidate.paths().to_vec(),
                max_expires,
            },
            candidate_ref: proposal.candidate.candidate_ref.clone(),
            candidate_tree: verified_candidate.candidate_tree().to_owned(),
            patch_sha256: verified_candidate.patch_sha256().to_owned(),
            retained_patch,
            approval_event,
            draft_only: true,
            merge_mode: MERGE_MODE.to_owned(),
            commit_message,
            pr_title,
            pr_body,
        };

        self.dispatch_permit(publisher, proposal_id, permit, now)
            .await
    }

    async fn dispatch_permit(
        &self,
        publisher: &dyn SignedDraftPublisher,
        proposal_id: &str,
        permit: SignedDraftPublishPermit,
        now: u64,
    ) -> Result<PublishedWorkflowDraft, WorkflowProposalCoordinatorError> {
        match publisher.publish_signed_draft(permit).await {
            Ok(published) => {
                if !published.draft_only
                    || published.merge_mode != MERGE_MODE
                    || !is_valid_oid(&published.head_commit)
                {
                    let reason =
                        "publisher returned non-draft, non-manual, or malformed head result"
                            .to_owned();
                    let _ = self
                        .db
                        .record_workflow_proposal_failure(
                            proposal_id.to_owned(),
                            WorkflowProposalActorRole::Publisher,
                            WorkflowProposalFailureKind::Permission,
                            reason.clone(),
                            None,
                            now,
                        )
                        .await;
                    return Err(WorkflowProposalCoordinatorError::Permission {
                        proposal_id: Some(proposal_id.to_owned()),
                        reason,
                    });
                }
                self.db
                    .mark_workflow_proposal_published(
                        proposal_id.to_owned(),
                        published.head_commit.clone(),
                        published.pr_url.clone(),
                        now,
                    )
                    .await
                    .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?;
                Ok(published)
            }
            Err(err) if err.is_ambiguous() => {
                let kind = err.failure_kind();
                let detail = err.detail().to_owned();
                let pushed_head = err.pushed_head().map(ToOwned::to_owned);
                let _ = self
                    .db
                    .record_workflow_proposal_ambiguous_publish(
                        proposal_id.to_owned(),
                        kind,
                        detail.clone(),
                        pushed_head.clone(),
                        now,
                    )
                    .await;
                Err(WorkflowProposalCoordinatorError::Ambiguous {
                    proposal_id: proposal_id.to_owned(),
                    detail,
                    pushed_head,
                })
            }
            Err(err) => {
                let kind = err.failure_kind();
                let detail = err.detail().to_owned();
                let pushed_head = err.pushed_head().map(ToOwned::to_owned);
                let _ = self
                    .db
                    .record_workflow_proposal_failure(
                        proposal_id.to_owned(),
                        WorkflowProposalActorRole::Publisher,
                        kind,
                        detail.clone(),
                        pushed_head.clone(),
                        now,
                    )
                    .await;
                Err(match err {
                    PublisherFailure::Policy { detail } => {
                        WorkflowProposalCoordinatorError::Policy {
                            proposal_id: Some(proposal_id.to_owned()),
                            violations: Vec::new(),
                            summary: detail,
                        }
                    }
                    PublisherFailure::Permission { detail } => {
                        WorkflowProposalCoordinatorError::Permission {
                            proposal_id: Some(proposal_id.to_owned()),
                            reason: detail,
                        }
                    }
                    PublisherFailure::Sign { detail } => WorkflowProposalCoordinatorError::Sign {
                        proposal_id: proposal_id.to_owned(),
                        detail,
                    },
                    PublisherFailure::Push { detail } => WorkflowProposalCoordinatorError::Push {
                        proposal_id: proposal_id.to_owned(),
                        detail,
                    },
                    PublisherFailure::PullRequest {
                        detail,
                        pushed_head,
                    } => WorkflowProposalCoordinatorError::PullRequest {
                        proposal_id: proposal_id.to_owned(),
                        detail,
                        pushed_head,
                    },
                    PublisherFailure::Ambiguous { .. } => unreachable!(),
                })
            }
        }
    }

    /// Safe recovery after an ambiguous or interrupted publish (`publishing`,
    /// `publish_uncertain`, or `failed` with consumed approval) using
    /// **independent read-only forge evidence**. Never trusts caller-provided
    /// URLs or commit OIDs alone.
    pub async fn reconcile_with_forge_evidence(
        &self,
        proposal_id: &str,
        forge: &dyn ReadOnlyForgeEvidence,
        hint_pr_url: Option<&str>,
        now: u64,
    ) -> Result<WorkflowProposalMetadata, WorkflowProposalCoordinatorError> {
        let proposal = self
            .db
            .read_handle()
            .get_workflow_proposal_metadata(proposal_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "workflow proposal not found".to_owned(),
            })?;

        if proposal.approved_event_id.is_none()
            || !matches!(
                proposal.state,
                WorkflowProposalState::Publishing
                    | WorkflowProposalState::PublishUncertain
                    | WorkflowProposalState::Failed
            )
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!(
                    "proposal in state `{}` is not eligible for forge reconciliation",
                    proposal.state.as_str()
                ),
            });
        }

        let evidence = forge
            .observe_draft_pr(&proposal.repository, &proposal.branch, hint_pr_url)
            .await
            .map_err(|err| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!("read-only forge observation failed: {err}"),
            })?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "no matching remote draft PR found in independent forge evidence"
                    .to_owned(),
            })?;

        let expected_pr_prefix = format!("https://github.com/{}/pull/", proposal.repository);
        let head_matches_prior = proposal
            .published_head
            .as_deref()
            .is_none_or(|prev| prev == evidence.head_commit);
        if evidence.repository != proposal.repository
            || evidence.branch != proposal.branch
            || evidence.base_ref != proposal.base_ref
            || !evidence.is_open
            || !evidence.is_draft
            || !evidence.head_signed
            || !is_valid_oid(&evidence.head_commit)
            || evidence.head_tree != proposal.candidate.candidate_tree
            || !evidence.pr_url.starts_with(&expected_pr_prefix)
            || !head_matches_prior
        {
            let _ = self
                .db
                .append_workflow_proposal_audit(
                    proposal_id.to_owned(),
                    "reconciliation_rejected".to_owned(),
                    WorkflowProposalActorRole::Controller,
                    Some(WorkflowProposalFailureKind::Permission),
                    "Independent read-only forge evidence did not match proposal repo, branch, base, signed head, tree, or draft state".to_owned(),
                    now,
                )
                .await;
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason:
                    "independent forge evidence did not match repo, managed branch, base, signed head, candidate tree, or draft state"
                        .to_owned(),
            });
        }

        let updated = self
            .db
            .reconcile_workflow_proposal_publication(
                proposal_id.to_owned(),
                evidence.head_commit,
                evidence.pr_url,
                now,
            )
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?;
        if !updated {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "proposal could not transition to published on reconciliation".to_owned(),
            });
        }

        self.observer()
            .get_proposal(proposal_id)
            .await?
            .ok_or_else(|| {
                WorkflowProposalCoordinatorError::Storage(
                    "reconciled proposal missing on readback".to_owned(),
                )
            })
    }
}
