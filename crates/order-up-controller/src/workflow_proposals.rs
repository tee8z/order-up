//! Controller-side orchestration for owner-authorized workflow draft proposals.
//!
//! Enforces:
//! - Default-off fail-closed gating (both controller and target must opt in).
//! - Strict authority separation:
//!   - Worker: submits isolated candidate patch/tree metadata only (no tokens, grants, or self-approval).
//!   - Observer ([`WorkflowProposalObserver`]): read-only inspection over `OrderUpReadDb`.
//!   - Verifier: independent complete diff validation and trusted workflow policy review -> [`VerifiedWorkflowCandidate`].
//!   - Owner Approval Gate: verifies post-proposal authentic owner-signed `kind: 24212` v2 event
//!     and durably consumes its unique event ID once -> [`ConsumedWorkflowDraftApproval`].
//!   - Signed Draft Publisher ([`SignedDraftPublisher`]): requires [`SignedDraftPublishPermit`]
//!     constructed from BOTH linear proofs; enforces `draft_only = true` and `merge_mode = "human_manual"`.
//! - Typed `policy`, `permission`, `sign`, `push`, and `pull_request` failures with
//!   audit trail and full candidate recoverability on error.

use std::path::Path;

use async_trait::async_trait;
use uuid::Uuid;

use order_up_adapters::command::CommandRunner;
use order_up_core::config::TargetProfile;
use order_up_core::workflow_proposals::{
    expected_branch_for_run, is_lower_hex, is_valid_base_ref, is_valid_branch, is_valid_oid,
    is_valid_repository, is_valid_run_id, is_valid_sha256, sha256_hex, validate_v2_paths,
    verify_v2_event, ConsumedWorkflowDraftApproval, ExpectedWorkflowDraftV2,
    NostrWorkflowDraftEvent, ScopeIds, VerifiedWorkflowDraftPayload, WorkflowCandidateRef,
    WorkflowDraftError, WorkflowProposalActorRole, WorkflowProposalAuditEntry,
    WorkflowProposalFailureKind, WorkflowProposalRecord, MAX_LIFETIME_SECS, MAX_PATCH_BYTES,
    MERGE_MODE,
};
use order_up_db::{
    ConsumeApprovalEventOutcome, CreateWorkflowProposalRequest, OrderUpReadDb, OrderUpWriteDb,
};
use order_up_policy::workflow_proposals::{
    validate_workflow_candidate_diff, VerifiedWorkflowCandidate, WorkflowPolicyViolation,
};

/// Controller-level workflow proposal trust prerequisites.
/// Strictly disabled by default; fails closed if disabled or missing enrolled owner.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkflowProposalControllerConfig {
    pub enabled: bool,
    pub developer: Option<String>,
    pub enrolled_owner_pubkey: Option<String>,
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

/// Typed publisher failure preserving recoverability (e.g., `pushed_head` when
/// branch push succeeded before draft PR creation failed).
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
}

impl PublisherFailure {
    pub fn failure_kind(&self) -> WorkflowProposalFailureKind {
        match self {
            Self::Sign { .. } => WorkflowProposalFailureKind::Sign,
            Self::Push { .. } => WorkflowProposalFailureKind::Push,
            Self::PullRequest { .. } => WorkflowProposalFailureKind::PullRequest,
        }
    }

    pub fn detail(&self) -> &str {
        match self {
            Self::Sign { detail } | Self::Push { detail } | Self::PullRequest { detail, .. } => {
                detail
            }
        }
    }

    pub fn pushed_head(&self) -> Option<&str> {
        match self {
            Self::PullRequest { pushed_head, .. } => pushed_head.as_deref(),
            Self::Sign { .. } | Self::Push { .. } => None,
        }
    }
}

/// Output of a successful signed draft publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedWorkflowDraft {
    pub head_commit: String,
    pub pr_url: String,
    pub draft_only: bool,
    pub merge_mode: String,
}

/// Linear non-`Clone` publication permit constructed ONLY by consuming BOTH:
/// 1. [`VerifiedWorkflowCandidate`] (from independent diff & policy review)
/// 2. [`ConsumedWorkflowDraftApproval`] (from authentic, post-proposal, durably
///    consumed owner-signed `kind: 24212` v2 approval)
///
/// The publisher cannot forge or clone this permit and must publish draft-only.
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
    approval_event_id: String,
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

    pub fn approval_event_id(&self) -> &str {
        &self.approval_event_id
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
/// Implementations sign the commit, push to the exact managed branch, and open
/// a draft-only PR (`draft: true`, never ready-for-review, never merged).
#[async_trait]
pub trait SignedDraftPublisher: Send + Sync {
    async fn publish_signed_draft(
        &self,
        permit: SignedDraftPublishPermit,
    ) -> Result<PublishedWorkflowDraft, PublisherFailure>;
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
            Self::PullRequest { .. } => Some(WorkflowProposalFailureKind::PullRequest),
            Self::Storage(_) => None,
        }
    }
}

/// Strictly read-only Observer role over workflow proposals and audit logs.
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
    ) -> Result<Option<(WorkflowProposalRecord, Vec<u8>)>, WorkflowProposalCoordinatorError> {
        self.read_db
            .get_workflow_proposal(proposal_id)
            .await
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

    /// Step 1: Records an isolated worker proposal with a recoverable private
    /// candidate reference (`refs/order-up/private/workflow-proposals/<id>`),
    /// immutable `candidate_tree`, and `patch_sha256`.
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
            patch_sha256: patch_sha256.clone(),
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

        let (record, _) = self
            .observer()
            .get_proposal(&proposal_id)
            .await?
            .ok_or_else(|| {
                WorkflowProposalCoordinatorError::Storage(
                    "created workflow proposal missing on readback".to_owned(),
                )
            })?;
        Ok(record)
    }

    /// Step 2 (Verifier authority): Performs independent complete diff validation
    /// and trusted policy review on the retained private candidate.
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

        let (proposal, retained_patch) = self
            .observer()
            .get_proposal(proposal_id)
            .await?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "workflow proposal not found".to_owned(),
            })?;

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
                    "Verified complete diff ({} path(s), {} workflow file(s)) and trusted policy review",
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
    /// v2 event created at or after proposal creation, independent of worker text,
    /// and durably consumes its unique event ID once in SQLite.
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

        let (proposal, _) = self
            .observer()
            .get_proposal(proposal_id)
            .await?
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

        let db = self.db.clone();
        let pid = proposal_id.to_owned();
        verified
            .consume_with(|event_id, owner_pk, expires_at| async move {
                match db
                    .consume_workflow_approval_event(
                        pid.clone(),
                        event_id,
                        owner_pk,
                        expires_at,
                        now,
                    )
                    .await
                {
                    Ok(ConsumeApprovalEventOutcome::Consumed) => Ok(()),
                    Ok(ConsumeApprovalEventOutcome::AlreadyConsumed) => {
                        let reason = WorkflowDraftError::Replayed.to_string();
                        let _ = db
                            .record_workflow_proposal_failure(
                                pid.clone(),
                                WorkflowProposalActorRole::Owner,
                                WorkflowProposalFailureKind::Permission,
                                reason.clone(),
                                None,
                                now,
                            )
                            .await;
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

    /// Step 4 (Signed Draft Publisher handoff): Requires BOTH linear proofs
    /// (`VerifiedWorkflowCandidate` and `ConsumedWorkflowDraftApproval`),
    /// rechecks all bindings and expiry, hands a single-use [`SignedDraftPublishPermit`]
    /// to the trusted publisher, and preserves recoverability on any error.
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
        self.config
            .validate_prerequisites(target)
            .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason,
            })?;

        let (proposal, retained_patch) = self
            .observer()
            .get_proposal(proposal_id)
            .await?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "workflow proposal not found".to_owned(),
            })?;

        let VerifiedWorkflowDraftPayload::V2(approved) = consumed_approval.payload() else {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "publisher requires a v2 workflow draft approval".to_owned(),
            });
        };

        // Cross-check both linear proofs against the persisted proposal and current time.
        let binding_ok = verified_candidate.base() == proposal.base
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
                "candidate, approval, or proposal drifted or expired before publisher handoff"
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
            approval_event_id: consumed_approval.event_id().to_owned(),
            owner_pubkey: consumed_approval.owner_pubkey().to_owned(),
            expires_at: approved.expires,
            draft_only: true,
            merge_mode: MERGE_MODE.to_owned(),
            commit_message,
            pr_title,
            pr_body,
        };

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
                })
            }
        }
    }
}
