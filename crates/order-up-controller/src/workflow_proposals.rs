//! Controller-side orchestration and trusted publisher client for
//! owner-authorized workflow draft proposals.
//!
//! Enforces:
//! - Default-off fail-closed gating (both controller and target must opt in).
//! - Authoritative controller run/attempt, target, base, and managed branch
//!   binding (workers cannot supply authority, owner, or publish flags).
//! - Strict authority separation:
//!   - Worker: submits bounded candidate patch, paths, and tree digest only.
//!   - Observer ([`WorkflowProposalObserver`]): sanitized metadata & audit ONLY
//!     (never accesses raw patch bytes or raw approval payloads).
//!   - Verifier: restricted patch retrieval + independent complete diff
//!     validation + structural YAML policy review -> [`VerifiedWorkflowCandidate`].
//!   - Owner Approval Gate: verifies post-proposal authentic owner-signed
//!     `kind: 24212` v2 event, durably consumes `event_id` once, and retains
//!     the original signed event JSON for independent publisher verification ->
//!     [`ConsumedWorkflowDraftApproval`].
//!   - Trusted Signed Draft Publisher ([`SignedDraftPublisher`] /
//!     [`HttpTrustedWorkflowPublisher`]): requires [`SignedDraftPublishPermit`]
//!     carrying BOTH linear proofs plus the original signed event and private
//!     patch bytes; never falls back to worker launchers.
//! - Ambiguous publish outcome handling (`PublishUncertain`) with safe
//!   reconciliation without re-pushing or replaying consumed approvals.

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
    is_valid_repository, is_valid_run_id, is_valid_sha256, sha256_hex, validate_v2_paths,
    verify_v2_event, ConsumedWorkflowDraftApproval, ExpectedWorkflowDraftV2,
    NostrWorkflowDraftEvent, ScopeIds, VerifiedWorkflowDraftPayload, WorkflowCandidateRef,
    WorkflowDraftError, WorkflowProposalActorRole, WorkflowProposalAuditEntry,
    WorkflowProposalFailureKind, WorkflowProposalMetadata, WorkflowProposalRecord,
    WorkflowProposalState, MAX_LIFETIME_SECS, MAX_PATCH_BYTES, MERGE_MODE,
};
use order_up_db::{
    ConsumeApprovalEventOutcome, CreateWorkflowProposalRequest, OrderUpReadDb, OrderUpWriteDb,
    RestrictedWorkflowProposalBundle,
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
    /// (e.g. `https://workflow-publisher.internal:8443`). Never falls back to
    /// worker launchers when absent.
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
    /// Fails closed (returns `Err`) if either is absent—no fallback to worker launchers.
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
/// Controller supplies `run`, `attempt`, `target_id`, `repository`, `base_ref`,
/// `base`, `branch`, `developer`, and `owner_pubkey` authoritatively.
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

/// Typed publisher failure preserving recoverability (e.g. `pushed_head` when
/// branch push succeeded before draft PR creation failed, or `Ambiguous` on
/// transport timeout/unknown outcome).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublisherFailure {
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
            Self::Sign { .. } => WorkflowProposalFailureKind::Sign,
            Self::Push { .. } => WorkflowProposalFailureKind::Push,
            Self::PullRequest { .. } | Self::Ambiguous { .. } => {
                WorkflowProposalFailureKind::PullRequest
            }
        }
    }

    pub fn detail(&self) -> &str {
        match self {
            Self::Sign { detail }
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
            Self::Sign { .. } | Self::Push { .. } => None,
        }
    }

    pub fn is_ambiguous(&self) -> bool {
        matches!(self, Self::Ambiguous { .. })
    }
}

/// Output of a successful signed draft publication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedWorkflowDraft {
    pub head_commit: String,
    pub pr_url: String,
    pub draft_only: bool,
    pub merge_mode: String,
}

/// Authenticated controller API request to submit a workflow proposal for an
/// existing authoritative run.
///
/// Intentionally excludes `repository`, `base_ref`, `base`, `branch`, `target_id`,
/// `attempt`, `developer`, `owner`, and any approval boolean so workers cannot
/// supply authority.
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
    pub patch_hex: String,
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
/// outcome once the remote draft PR and signed head are confirmed externally.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconcileWorkflowProposalRequest {
    pub observed_head: String,
    pub observed_pr_url: String,
}

/// Sanitized Observer API response for `GET /api/v1/workflow-proposals/{id}`.
/// Never includes raw patch bytes or raw approval payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowProposalDetailResponse {
    pub proposal: WorkflowProposalMetadata,
    pub audit: Vec<WorkflowProposalAuditEntry>,
}

/// Linear non-`Clone` publication permit constructed ONLY by consuming BOTH:
/// 1. [`VerifiedWorkflowCandidate`] (from independent diff & policy review)
/// 2. [`ConsumedWorkflowDraftApproval`] (from authentic, post-proposal, durably
///    consumed owner-signed `kind: 24212` v2 approval)
///
/// Carries the original signed `NostrWorkflowDraftEvent` and private patch bytes
/// so the separate trusted publisher can independently verify the signature,
/// patch digest, and tree before signing/pushing. Never passes a normalized
/// worker object as proof.
#[derive(Debug)]
pub struct SignedDraftPublishPermit {
    proposal_id: String,
    repository: String,
    base_ref: String,
    base: String,
    branch: String,
    paths: Vec<String>,
    candidate_ref: String,
    candidate_tree: String,
    patch_sha256: String,
    retained_patch: Vec<u8>,
    approval_event: NostrWorkflowDraftEvent,
    owner_pubkey: String,
    expires_at: u64,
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

    pub fn repository(&self) -> &str {
        &self.repository
    }

    pub fn base_ref(&self) -> &str {
        &self.base_ref
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn branch(&self) -> &str {
        &self.branch
    }

    pub fn paths(&self) -> &[String] {
        &self.paths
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
        &self.owner_pubkey
    }

    pub fn expires_at(&self) -> u64 {
        self.expires_at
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

/// Wire request sent to the separate authenticated trusted publisher peer
/// (`POST /v1/workflow-proposals/publish`).
///
/// Carries the original owner-signed `kind: 24212` Nostr event plus private
/// retained patch bytes (hex-encoded) for independent remote verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedPublisherHttpRequest {
    pub proposal_id: String,
    pub candidate_ref: String,
    pub candidate_tree: String,
    pub patch_sha256: String,
    pub patch_hex: String,
    pub approval_event: NostrWorkflowDraftEvent,
    pub commit_message: String,
    pub pr_title: String,
    pub pr_body: String,
    pub draft_only: bool,
    pub merge_mode: String,
}

/// Wire error response returned by the trusted publisher peer.
#[derive(Debug, Clone, Deserialize)]
struct TrustedPublisherErrorBody {
    #[serde(default)]
    code: String,
    #[serde(default)]
    error: String,
    #[serde(default)]
    pushed_head: Option<String>,
}

/// Concrete authenticated HTTP client for a separate trusted workflow publisher
/// service. Reads its dedicated bearer token per request and never falls back
/// to worker launchers.
#[derive(Debug, Clone)]
pub struct HttpTrustedWorkflowPublisher {
    endpoint_url: String,
    token_file: PathBuf,
    client: reqwest::Client,
}

impl HttpTrustedWorkflowPublisher {
    pub fn new(base_url: String, token_file: PathBuf) -> Result<Self, String> {
        let trimmed = base_url.trim().trim_end_matches('/');
        if !(trimmed.starts_with("https://")
            || trimmed.starts_with("http://127.0.0.1")
            || trimmed.starts_with("http://localhost"))
        {
            return Err(
                "trusted workflow publisher URL must use https:// (or loopback http:// for isolated tests)"
                    .to_owned(),
            );
        }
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
        let raw =
            std::fs::read_to_string(&self.token_file).map_err(|_| PublisherFailure::Sign {
                detail: "trusted publisher bearer token file unreadable".to_owned(),
            })?;
        let token = raw.trim().to_owned();
        if token.is_empty() {
            return Err(PublisherFailure::Sign {
                detail: "trusted publisher bearer token is empty".to_owned(),
            });
        }
        Ok(token)
    }
}

#[async_trait]
impl SignedDraftPublisher for HttpTrustedWorkflowPublisher {
    async fn publish_signed_draft(
        &self,
        permit: SignedDraftPublishPermit,
    ) -> Result<PublishedWorkflowDraft, PublisherFailure> {
        let token = self.read_bearer_token()?;
        let body = TrustedPublisherHttpRequest {
            proposal_id: permit.proposal_id.clone(),
            candidate_ref: permit.candidate_ref.clone(),
            candidate_tree: permit.candidate_tree.clone(),
            patch_sha256: permit.patch_sha256.clone(),
            patch_hex: hex::encode(&permit.retained_patch),
            approval_event: permit.approval_event.clone(),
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
            .map_err(|e| PublisherFailure::Ambiguous {
                detail: format!("trusted publisher request outcome uncertain: {e}"),
                pushed_head: None,
            })?;

        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|e| PublisherFailure::Ambiguous {
                detail: format!("trusted publisher response body unreadable: {e}"),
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
        let detail = err_body
            .as_ref()
            .map(|b| b.error.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("trusted publisher returned HTTP {}", status.as_u16()));
        let pushed_head = err_body.and_then(|b| b.pushed_head);

        Err(match code.as_str() {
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
            _ if status.as_u16() == 504 || status.as_u16() == 503 => PublisherFailure::Ambiguous {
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

    /// Returns sanitized proposal metadata ONLY (never patch bytes).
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

/// Restricted patch & signed-event accessor strictly private to Verifier and
/// Trusted Publisher paths inside this module (never exposed to observers).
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
/// proposal lifecycle with fail-closed gates and full recoverability.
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

    /// Authoritative controller entry point: derives `run`, `attempt`, `target`,
    /// `repository`, `base_ref`, `base`, and managed `branch` from the controller's
    /// authoritative [`RunRow`] and [`TargetProfile`] so workers cannot supply authority.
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
        let branch = expected_branch_for_run(&run.id);
        let scope = ScopeIds {
            kitchen: input.kitchen_id,
            run: run.id.clone(),
            session: input.session_id,
            attempt: run.attempt.to_string(),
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
            expires_at: input.expires_at,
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
    /// publisher.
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
                        // `consume_workflow_approval_event` already recorded an
                        // `"approval_replayed"` audit entry; do NOT overwrite an
                        // already-`Approved` proposal's state with `Failed`.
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

    /// Step 4 (Signed Draft Publisher handoff): Requires BOTH linear proofs,
    /// rechecks complete binding (including live target/base/branch, original
    /// signed event, and private patch digest), hands a [`SignedDraftPublishPermit`]
    /// to the separate authenticated trusted publisher, and preserves
    /// recoverability on any error or ambiguous outcome.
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

        let permit = SignedDraftPublishPermit {
            proposal_id: proposal.proposal_id.clone(),
            repository: proposal.repository.clone(),
            base_ref: proposal.base_ref.clone(),
            base: proposal.base.clone(),
            branch: proposal.branch.clone(),
            paths: proposal.paths.clone(),
            candidate_ref: proposal.candidate.candidate_ref.clone(),
            candidate_tree: proposal.candidate.candidate_tree.clone(),
            patch_sha256: proposal.candidate.patch_sha256.clone(),
            retained_patch,
            approval_event,
            owner_pubkey: consumed_approval.owner_pubkey().to_owned(),
            expires_at: approved.expires,
            draft_only: true,
            merge_mode: MERGE_MODE.to_owned(),
            commit_message,
            pr_title,
            pr_body,
        };

        self.dispatch_permit(publisher, proposal_id, permit, now)
            .await
    }

    /// Controller handler handoff path: rechecks live target/base/branch,
    /// re-verifies the complete diff and structural YAML policy, re-verifies
    /// the durably consumed original signed event against current time/scope,
    /// and dispatches to the separate trusted publisher (never through worker launchers).
    #[allow(clippy::too_many_arguments)]
    pub async fn handoff_approved_proposal(
        &self,
        runner: &dyn CommandRunner,
        repo: &Path,
        publisher: &dyn SignedDraftPublisher,
        target: &TargetProfile,
        current_base: &str,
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
        if proposal.base != current_base
            || proposal.repository != target.repository
            || proposal.base_ref != target.branch
            || proposal.branch != expected_branch_for_run(&proposal.scope.run)
        {
            let reason =
                "proposal base, repository, target branch, or managed branch drifted before handoff"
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
        let verified_approval = verify_v2_event(&approval_event, &expected).map_err(|err| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!("consumed approval failed handoff re-verification: {err}"),
            }
        })?;

        let permit = SignedDraftPublishPermit {
            proposal_id: proposal.proposal_id.clone(),
            repository: proposal.repository.clone(),
            base_ref: proposal.base_ref.clone(),
            base: verified_candidate.base().to_owned(),
            branch: proposal.branch.clone(),
            paths: verified_candidate.paths().to_vec(),
            candidate_ref: proposal.candidate.candidate_ref.clone(),
            candidate_tree: verified_candidate.candidate_tree().to_owned(),
            patch_sha256: verified_candidate.patch_sha256().to_owned(),
            retained_patch,
            approval_event,
            owner_pubkey: verified_approval.owner_pubkey().to_owned(),
            expires_at: verified_approval.expires(),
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

    /// Safe recovery after an ambiguous publish outcome (`PublishUncertain` or
    /// `Failed` with an already-pushed head): records the confirmed remote draft
    /// PR URL and signed head without re-pushing or replaying approval consumption.
    pub async fn reconcile_ambiguous_publication(
        &self,
        proposal_id: &str,
        observed_head: &str,
        observed_pr_url: &str,
        now: u64,
    ) -> Result<WorkflowProposalMetadata, WorkflowProposalCoordinatorError> {
        if !is_valid_oid(observed_head) || !observed_pr_url.starts_with("https://github.com/") {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "reconciliation requires a valid 40-hex head SHA and GitHub PR URL"
                    .to_owned(),
            });
        }
        let updated = self
            .db
            .reconcile_workflow_proposal_publication(
                proposal_id.to_owned(),
                observed_head.to_owned(),
                observed_pr_url.to_owned(),
                now,
            )
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?;
        if !updated {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "proposal is not eligible for ambiguous publication reconciliation"
                    .to_owned(),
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
