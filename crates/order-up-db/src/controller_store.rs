//! Pure SQLite write & coordination queries for order up's controller daemon,
//! background workers, outbox, publication claims, PR observers, rollout receipts,
//! phase activity, and browser-review sessions.
//!
//! Zero `sole-writer` imports live here: every function takes `&mut SqliteConnection`
//! and `now: OffsetDateTime` (or reads on `&SqlitePool` / `&mut SqliteConnection`),
//! and is wired into [`crate::write_db::OrderUpWriteDb`] via `#[sole_writer::write]`
//! or [`crate::durable_splits::OrderUpDurableCommands`].

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;
use uuid::Uuid;

use order_up_core::actor::CONTROLLER_ACTOR;
use order_up_core::amendments::canonical_json;
use order_up_core::forge::PrUrlObservation;
use order_up_core::format_utc_seconds;
use order_up_core::model::{AttemptCeiling, RunRow};
use order_up_core::stations::soft_rows;
use order_up_core::{OrderUpError, Result};

use crate::db::derive_status_with;
use crate::store::{OrderUpReadStore, WorkLesson, WorkLessonSummary};
use crate::write_store::{CreateOrderRequest, OrderUpWriteStore};

/// Persist the requested action with the round, before any worker can resume.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrResumeAction {
    VerifyPr,
    ResumePr,
}

/// Reason a retained same-head draft PR is eligible for a single bounded
/// explicit `resume_pr` fresh verification and independent review pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrResumeEligibility {
    /// Draft was interrupted before a valid structured review response arrived.
    RetainedReviewInterruption,
    /// Draft's single exact-head review round was a verified infrastructure-only
    /// `escalate` failure (for example `missing_socket` preventing reviewer checkout).
    VerifiedInfraEscalation(order_up_core::review_recovery::VerifiedReviewerInfraEscalation),
}

/// Maximum number of phase telemetry rows persisted in a single batch.
pub const MAX_PHASE_TELEMETRY_BATCH: usize = 256;
/// Retention window (in days) for `verification_phase_telemetry` rows.
pub const PHASE_TELEMETRY_RETENTION_DAYS: i64 = 30;
/// Maximum retained rows in `verification_phase_telemetry` so metrics and summaries stay bounded.
pub const MAX_PHASE_TELEMETRY_ROWS: i64 = 50_000;

/// Active (non-terminal) run stages.
pub const ACTIVE_STAGES: &[&str] = &[
    "claiming",
    "queued",
    "preparing",
    "coding",
    "packaging",
    "verification_queued",
    "checking",
    "review_queued",
    "reviewing",
    "ready",
    "publish_queued",
    "publishing",
    "publication_retry",
    "publication_attention",
    "pr_open",
];

/// Setting that holds the last head the Land Queue verified before merging.
pub fn verified_landing_head_key(run_id: &str) -> String {
    format!("verified_landing_head:{run_id}")
}

/// Terminal run stages.
pub const TERMINAL_STAGES: &[&str] = &[
    "done",
    "merged",
    "closed",
    "failed",
    "needs_you",
    "interrupted",
    "cancelled",
];

/// Executing stages inspected by `recover_interrupted_runs`.
pub const EXECUTING_STAGES: &[&str] = &[
    "preparing",
    "coding",
    "packaging",
    "checking",
    "reviewing",
    "publishing",
];

/// Waiting stages inspected by `settle_stops` and dispatch.
pub const WAITING_STAGES: &[&str] = &[
    "queued",
    "ready",
    "publish_queued",
    "publication_attention",
    "publication_retry",
    "publishing",
    "coding",
    "verification_queued",
    "review_queued",
];

fn db_err(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

// ---------------------------------------------------------------------------
// Request / Row DTOs
// ---------------------------------------------------------------------------

/// One recorded `rounds` row fetched for structured PR evidence rendering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrEvidenceRoundRow {
    pub kind: String,
    pub outcome: Option<String>,
    pub started: String,
    pub finished: Option<String>,
    pub reviewer_provider: Option<String>,
    pub detail: Option<String>,
}

/// Snapshot of persisted verification and review records for a run candidate.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrEvidenceRecords {
    pub rounds: Vec<PrEvidenceRoundRow>,
    pub verifier_inputs: Option<String>,
    pub verifier_result: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InsertRunRequest {
    pub run_id: Option<String>,
    pub issue_id: i64,
    pub identifier: String,
    pub title: String,
    pub instructions: String,
    pub fingerprint: String,
    pub target_id: String,
    pub profile_hash: String,
    pub stage_id: String,
    pub stage_hash: Option<String>,
    pub stage_spec: Option<String>,
    pub task_spec: Option<String>,
    pub feedback_parent: Option<String>,
    /// Optional explicit order kind (or default kind) to attach/create when `stage_id` is empty.
    pub attach_kind: Option<String>,
    pub initial_stage: String,
    pub initial_summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InsertRunOutcome {
    pub run_id: String,
    pub order_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordRunEventRequest {
    pub run_id: String,
    pub stage: String,
    pub summary: String,
    pub stamp: Option<String>,
    pub notice: Option<String>,
    /// When false, updates `runs` without inserting an outbox notification.
    #[serde(default = "default_true")]
    pub emit_outbox: bool,
}

/// Key prefix for persisted pending PR branch-update intents in `settings`.
pub const PENDING_PR_BRANCH_UPDATE_PREFIX: &str = "pr-branch-update-pending:";

/// Setting key for one run attempt's persisted pending PR branch-update intent.
pub fn pending_pr_branch_update_key(run_id: &str, attempt: i64) -> String {
    format!("{PENDING_PR_BRANCH_UPDATE_PREFIX}{run_id}:{attempt}")
}

/// Returns `true` when any `settings` row exists for `pending_pr_branch_update_key(run_id, attempt)`
/// (valid unresolved intent, malformed JSON, or BLOB — existence alone fails closed without
/// speculative payload decoding), propagating SQLite query errors to callers.
pub(crate) async fn has_pending_pr_branch_update_row(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
) -> Result<bool> {
    let key = pending_pr_branch_update_key(run_id, attempt);
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM settings WHERE key = ?1)")
        .bind(&key)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)
}

/// Lifecycle state of a persisted [`PendingPrBranchUpdate`] intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PendingPrBranchUpdateStatus {
    /// GitHub write was initiated/accepted and awaits read-only confirmation of
    /// a merge commit incorporating both `previous_head` and `expected_base_oid`.
    Pending,
    /// An unrelated head movement or policy/ref/draft violation was observed on
    /// GitHub while pending. Old approvals have been invalidated; repeat writes
    /// and stale landing remain blocked until human/fresh-run intervention.
    UnresolvedUnrelatedHead,
}

/// Durable pending intent for an explicit `update_branch` RPC.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingPrBranchUpdate {
    pub run_id: String,
    pub attempt: i64,
    pub target_id: String,
    pub profile_hash: String,
    pub repository: String,
    pub pr_url: String,
    pub pr_number: u64,
    pub branch: String,
    pub base_branch: String,
    pub previous_head: String,
    pub expected_base_oid: String,
    pub expected_is_draft: bool,
    pub actor_owner: String,
    pub server_id: String,
    pub conversation_agent_id: String,
    pub submission_id: String,
    pub status: PendingPrBranchUpdateStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Request to mark a pending branch update unresolved after observing an unrelated
/// head movement or unsafe post-write state, invalidating stale approvals without
/// trusting the unrelated head into `runs.head`.
#[derive(Debug, Clone)]
pub struct MarkPrBranchUpdateUnresolvedRequest {
    pub intent: PendingPrBranchUpdate,
    pub stage: String,
    pub observed_head: Option<String>,
    pub reason: String,
}

/// Request to atomically record a confirmed GitHub PR branch update, advance
/// the tracked head, clear stale tree/verification identity, invalidate prior
/// approvals/land authorizations, and append an audit trail entry.
#[derive(Debug, Clone)]
pub struct RecordPrBranchUpdatedRequest {
    pub expected: RunRow,
    pub previous_head: String,
    pub new_head: String,
    pub new_base: Option<String>,
    pub pr_url: String,
    pub pr_number: u64,
    pub branch: String,
    pub base_branch: String,
    pub is_draft: bool,
    pub actor_owner: String,
    pub server_id: String,
    pub conversation_agent_id: String,
    pub submission_id: String,
}

/// Result of [`ControllerStore::record_pr_branch_updated`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrBranchUpdatedDbOutcome {
    pub invalidated_approvals: u64,
}

/// Request to audit an accepted (`202 Accepted`) GitHub PR branch update that
/// has not yet been confirmed with a fresh head commit.
#[derive(Debug, Clone)]
pub struct RecordPrBranchUpdatePendingRequest {
    pub expected: RunRow,
    pub expected_head: String,
    pub pr_url: String,
    pub pr_number: u64,
    pub branch: String,
    pub base_branch: String,
    pub reason: String,
    pub actor_owner: String,
    pub server_id: String,
    pub conversation_agent_id: String,
    pub submission_id: String,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateRunFieldsRequest {
    pub run_id: String,
    pub stage: Option<String>,
    pub head: Option<String>,
    pub tree: Option<String>,
    pub base: Option<String>,
    pub stage_hash: Option<String>,
    pub agent_id: Option<String>,
    pub summary: Option<String>,
    pub pr_url: Option<String>,
    pub published_head: Option<String>,
    pub published_branch: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxRow {
    pub id: i64,
    pub issue_id: i64,
    pub content: String,
    pub sent: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnqueueOutboxRequest {
    pub op_key: String,
    pub issue_id: i64,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarkOutboxSentRequest {
    pub outbox_id: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimPublicationRequest {
    pub run_id: String,
    pub repository: String,
    pub base_ref: String,
    pub branch: String,
    pub head: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompletePublicationRequest {
    pub run_id: String,
    pub pr_url: String,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AbandonPublicationRequest {
    pub run_id: String,
    pub head: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicationClaimRow {
    pub run_id: String,
    pub repository: String,
    pub base_ref: String,
    pub branch: String,
    pub head: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AbandonedPublicationRow {
    pub run_id: String,
    pub repository: String,
    pub base_ref: String,
    pub branch: String,
    pub head: String,
    pub recorded: String,
    pub reason: String,
    pub checked: f64,
    pub late_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordCodingSessionRequest {
    pub run_id: String,
    pub attempt: i64,
    pub session: String,
    pub base: String,
    pub bundle: String,
    pub provider: String,
    pub model: String,
    pub preferences_json: String,
    pub deadline_unix: f64,
    pub agent_id: Option<String>,
    pub coder_family: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodingSessionRow {
    pub run_id: String,
    pub attempt: i64,
    pub session: String,
    pub base: String,
    pub bundle: String,
    pub provider: String,
    pub model: String,
    pub preferences: String,
    pub deadline: f64,
    pub agent_id: Option<String>,
    pub coder_family: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunProviderAssignment {
    pub coder_provider: Option<String>,
    pub coder_model: Option<String>,
    pub reviewer_provider: Option<String>,
    pub reviewer_model: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingCoderCleanupRow {
    pub session: String,
    pub run_id: String,
    pub attempt: i64,
    pub provider: String,
    pub model: String,
    pub agent_id: Option<String>,
    pub manual: i64,
    pub released: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueReviewRevisionRequest {
    pub run_id: String,
    pub from_attempt: i64,
    pub from_head: String,
    pub max_revisions: i64,
    pub detail_json: String,
    pub reviewer_provider: Option<String>,
    pub summary: String,
    pub outbox_notice: String,
    #[serde(default)]
    pub ceiling: AttemptCeiling,
}

/// Result of [`ControllerStore::queue_review_revision`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueReviewRevisionOutcome {
    /// The revision round is recorded and the run is queued at `attempt + 1`.
    Queued,
    /// The run is eligible, but the runtime cannot start `attempt + 1`.
    /// Nothing was written.
    AttemptCeiling { attempt: i64, cap: i64 },
    /// Caps or preconditions prevent an automatic revision. Nothing was written.
    Skipped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueLandConflictRecoveryRequest {
    pub run_id: String,
    pub pr_url: String,
    pub target_id: String,
    pub profile_hash: String,
    pub from_head: String,
    pub max_attempts: i64,
    pub max_recoveries: i64,
    pub detail_json: String,
    pub summary: String,
    pub outbox_notice: String,
    #[serde(default)]
    pub ceiling: AttemptCeiling,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueLandConflictOutcome {
    Queued {
        from_attempt: i64,
        recovery_index: i64,
    },
    Skipped(&'static str),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompleteLandConflictRecoveryRequest {
    pub run_id: String,
    pub attempt: i64,
    pub round_id: i64,
    pub head: String,
    pub branch: String,
    pub pr_url: String,
    pub summary: String,
}

/// A controller-recorded instruction, with the timestamp used to merge tracker replies.
#[derive(Debug, Clone)]
pub struct OwnerDecision {
    pub created_at: String,
    pub summary: String,
    pub paseo_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordTestOutcomeRequest {
    pub repository: String,
    pub test_name: String,
    pub source: String,
    pub outcome: String,
    pub head: Option<String>,
    pub branch: Option<String>,
    pub run_id: Option<String>,
    pub detail_url: Option<String>,
    pub observed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrFlakeProposalRow {
    pub source: String,
    pub proposal: String,
    pub issue: Option<String>,
    pub retry_after: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrFlakeCheckRequest {
    pub run_id: String,
    pub attempt: i64,
    pub head: String,
    pub check_id: i64,
    pub job_attempt: i64,
    pub retry_after: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordChangeIdentityRequest {
    pub run_id: String,
    pub attempt: i64,
    pub head: String,
    pub base: String,
    pub patch_id: String,
    pub changed_paths: Vec<String>,
    pub recorded_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarkChangeIdentityReviewedRequest {
    pub run_id: String,
    pub attempt: i64,
    pub head: String,
    pub review_detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnqueueLandRequest {
    pub repository: String,
    pub target_id: String,
    pub pr_number: u64,
    pub pr_url: String,
    pub branch: String,
    pub base_branch: String,
    pub queued_head: String,
    pub patch_id: Option<String>,
    pub run_id: Option<String>,
    pub queued_by: String,
    /// Parent PR number for a stack child (enqueued as `blocked`).
    pub depends_on_pr: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EnqueueLandOutcome {
    Queued(order_up_core::land_queue::LandQueueEntry),
    AlreadyQueued(order_up_core::land_queue::LandQueueEntry),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateLandQueueStateRequest {
    pub id: i64,
    pub state: order_up_core::land_queue::LandQueueState,
    pub rebased_head: Option<String>,
    pub patch_id: Option<String>,
    pub reason: Option<String>,
    pub failing_checks: Option<Vec<String>>,
    pub batch_id: Option<Option<String>>,
    /// Structured failure card (set on dequeue); `None` leaves the stored card unchanged.
    #[serde(default)]
    pub failure_card: Option<order_up_core::land_queue::FailureCard>,
}

/// Outcome of an atomic compare-and-set operation guarded by an active land-queue
/// entry's effective head (`COALESCE(rebased_head, queued_head)`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LandQueueHeadGuardOutcome {
    /// Entry was active and `COALESCE(rebased_head, queued_head)` matched the expected head;
    /// the write committed atomically.
    Updated,
    /// Entry is missing or already in a terminal state (`merged`, `dequeued`, `cancelled`);
    /// no write was applied.
    NotActive,
    /// Entry is still active, but `COALESCE(rebased_head, queued_head)` diverged from the
    /// expected head; no write was applied and the stored head is preserved untouched.
    EffectiveHeadMismatch { actual_effective_head: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordSpeculativeLaneRequest {
    pub train_id: String,
    pub entry_id: i64,
    pub repository: String,
    pub pr_number: u64,
    pub lane_index: usize,
    pub base_sha: String,
    pub queued_head: String,
    pub speculative_head: String,
    pub speculative_tree: String,
    pub policy_hash: String,
    pub predecessor_entry_ids: Vec<i64>,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordVerificationReceiptRequest {
    pub target_id: String,
    pub repository: String,
    pub base_sha: String,
    pub commit_sha: String,
    pub tree_sha: String,
    pub policy_hash: String,
    pub profile_hash: String,
    pub tier: order_up_core::land_queue::VerificationTier,
    pub source: order_up_core::land_queue::VerificationReceiptSource,
    pub patch_id: Option<String>,
    pub changed_paths: Vec<String>,
    pub passed_stages: Vec<String>,
    pub scope_json: String,
    pub run_id: Option<String>,
    pub pr_number: Option<u64>,
}

/// Request to persist one verification phase/stage duration or skip telemetry row
/// (`0014_compatible_phase_telemetry`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordPhaseTelemetryRequest {
    pub target_id: String,
    pub repository: String,
    pub source: order_up_core::land_queue::PhaseTelemetrySource,
    pub tier: String,
    pub stage_key: String,
    pub phase_name: String,
    pub outcome: order_up_core::land_queue::PhaseTelemetryOutcome,
    pub duration_ms: u64,
    pub skip_reason: Option<String>,
    pub run_id: Option<String>,
    pub pr_number: Option<u64>,
    pub head_sha: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordRoundRequest {
    pub run_id: String,
    pub attempt: i64,
    pub round: i64,
    pub kind: String,
    pub head: Option<String>,
    pub started: String,
    pub finished: Option<String>,
    pub outcome: Option<String>,
    pub detail: Option<String>,
    pub reviewer_provider: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoundRow {
    pub id: i64,
    pub run_id: String,
    pub attempt: i64,
    pub round: i64,
    pub kind: String,
    pub head: Option<String>,
    pub started: String,
    pub finished: Option<String>,
    pub outcome: Option<String>,
    pub detail: Option<String>,
    pub reviewer_provider: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveAdvisorRoundRequest {
    pub run_id: String,
    pub attempt: i64,
    pub max_calls: u8,
    pub head: Option<String>,
    pub started: String,
    pub reviewer_provider: Option<String>,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReserveAdvisorRoundOutcome {
    Reserved {
        id: i64,
        round: i64,
        calls_used: usize,
    },
    BudgetExhausted {
        calls_used: usize,
        max_calls: u8,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordVerifierExecutionRequest {
    pub run_id: String,
    pub attempt: i64,
    pub generation: i64,
    pub identity: String,
    pub inputs_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordTerminalPrRequest {
    pub run_id: String,
    pub attempt: i64,
    pub expected_stage: String,
    pub expected_pr_url: Option<String>,
    /// Head that GitHub reported for a merged PR.
    #[serde(default)]
    pub merged_head: Option<String>,
    pub terminal_stage: String,
    pub pr_url: String,
    pub opened_at: String,
    pub finished_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertPrCiObservationRequest {
    pub run_id: String,
    pub attempt: i64,
    pub head: String,
    pub pr_url: String,
    pub observed: String,
    pub checks_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertPrOwnerFeedbackRequest {
    pub run_id: String,
    pub attempt: i64,
    pub head: String,
    pub pr_url: String,
    pub owner: String,
    pub observed: String,
    pub reviews_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertDeliveryPrRequest {
    pub issue_ref: String,
    pub repository: String,
    pub number: i64,
    pub opened_at: String,
    pub merged_at: Option<String>,
    pub closed_at: Option<String>,
    pub url: String,
    pub observed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordDeliveryRolloutRequest {
    pub source: String,
    pub app: String,
    pub target: String,
    pub repository: String,
    pub branch: String,
    pub environment: String,
    pub profile_hash: String,
    pub revision: String,
    pub started: Option<f64>,
    pub finished: Option<f64>,
    pub duration: Option<f64>,
    pub observed: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhaseActivityRequest {
    pub run_id: String,
    pub attempt: i64,
    pub target: String,
    pub revision: String,
    pub pid: i64,
    pub boot: String,
    pub started: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordDeploymentRequest {
    pub run_id: String,
    pub attempt: i64,
    pub target: String,
    pub revision: String,
    pub environment: String,
    pub observed_at: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrowserReviewReplyRequest {
    pub session: String,
    pub head: String,
    pub request_id: String,
    pub command_json: String,
    pub reply_json: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrowserReviewCheckRequest {
    pub session: String,
    pub head: String,
    pub criterion: String,
    pub step: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RecoveryOutcome {
    /// Run IDs that were moved to `interrupted` and need Paseo `stop_run` reconciliation.
    pub interrupted_run_ids: Vec<String>,
    pub moved_to_publication_attention: Vec<String>,
    pub moved_to_review_queued: Vec<String>,
    pub moved_to_verification_queued: Vec<String>,
    pub kept_coding_reattach: Vec<String>,
    /// Run IDs that crashed in `preparing` after writing a `coding_sessions` row and
    /// were moved back to `queued` so `step_queued_to_coding` can adopt any already-launched
    /// worker session before starting a new one.
    pub moved_to_queued_adoption: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StationTickOutcome {
    pub next_cursor: String,
    pub visited: usize,
    pub completed_orders: Vec<String>,
    pub soft_rows_written: usize,
    pub failures: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OfferTickOutcome {
    pub next_cursor: String,
    pub visited: usize,
    pub offers_created: usize,
    pub failures: BTreeMap<String, String>,
}

/// Request to persist one structured Orderup work lesson into `work_lessons`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordWorkLessonRequest {
    /// Optional deterministic ID for idempotent recording (generates UUIDv4 if omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub target_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    /// One of: `review_finding`, `gate_retry`, `pr_comment`, `owner_decision`.
    pub source_kind: String,
    /// One of: `instructed`, `stated`, `observed`, `inferred`.
    pub explicitness: String,
    /// One of: `repo`, `area`, `owner_profile`.
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_ref: Option<String>,
    #[serde(default)]
    pub repeat_violation: bool,
    #[serde(default)]
    pub deterministic_check_candidate: bool,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_path: Option<String>,
    /// Area assigned when this lesson was recorded. Older rows have no area.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    /// Optional RFC3339 timestamp; defaults to sole-writer `now` if omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

/// Request to persist per-session token usage, execution churn, and optional
/// advisory reviewer efficiency telemetry into `session_usage` (`LAB-126`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordSessionUsageRequest {
    /// Optional deterministic ID for idempotent recording (`{run_id}:{attempt}:{role}:{session}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub target_id: String,
    pub run_id: String,
    pub attempt: i64,
    /// One of: `implement`, `review`, `second-review`, `advisor`, `recon`.
    pub role: String,
    pub provider: String,
    pub model: String,
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub cached_tokens: u64,
    #[serde(default)]
    pub cache_write_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
    #[serde(default)]
    pub cost_usd: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_secs: Option<u64>,
    #[serde(default)]
    pub tool_calls: u64,
    #[serde(default)]
    pub tool_errors: u64,
    #[serde(default)]
    pub repeated_file_reads: u64,
    #[serde(default)]
    pub files_changed: u64,
    #[serde(default)]
    pub insertions: u64,
    #[serde(default)]
    pub deletions: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub efficiency_rating: Option<String>,
    #[serde(default)]
    pub efficiency_suggestions: u64,
    /// Optional RFC3339 timestamp; defaults to sole-writer `now` if omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

/// Replace the trigger's per-attempt fallback inside the same writer transaction.
/// A new prompt can arrive without a stage change. Retried prompts keep their
/// original timestamp, even when the owner's decision chat has another agent.
async fn identify_owner_call(
    conn: &mut SqliteConnection,
    run_id: &str,
    summary: &str,
    stamp: &str,
) -> Result<()> {
    let question = summary.trim();
    if question.is_empty() {
        return Ok(());
    }
    let hash = order_up_core::workstreams::decision_text_hash(question);
    sqlx::query(
        "DELETE FROM owner_calls WHERE run_id=?1 AND stage='needs_you'
           AND revision='attempt:'||(SELECT attempt FROM runs WHERE id=?1)
           AND surfaced=unixepoch(?2)",
    )
    .bind(run_id)
    .bind(stamp)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    sqlx::query(
        "INSERT INTO owner_calls(run_id,stage,revision,issue_id,agent_id,surfaced)
         SELECT id,'needs_you',?2,issue_id,agent_id,unixepoch(?3)
         FROM runs r WHERE id=?1 AND unixepoch(?3) IS NOT NULL AND NOT EXISTS (
             SELECT 1 FROM run_questions q WHERE q.run_id=r.id
             AND q.attempt=r.attempt AND q.status='pending')
         ON CONFLICT DO NOTHING",
    )
    .bind(run_id)
    .bind(hash)
    .bind(stamp)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

const PR_OBSERVATION_VERSION: i64 = 1;
const PR_OBSERVATION_PAGE_SIZE: i64 = 32;

/// Volatile position within one sweep. Never use a SQLite rowid as run identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrObservationCursor {
    start: i64,
    through: i64,
}

/// Counts only. A missing next cursor ends this sweep, including on an empty table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrObservationPage {
    pub scanned: usize,
    pub repaired: u64,
    pub next: Option<PrObservationCursor>,
}

/// One page as it was read. The write compares each URL again.
struct PrObservationSnapshot {
    scanned: usize,
    next: Option<PrObservationCursor>,
    /// Run ID, storage class and exact bytes of each row to observe.
    rows: Vec<(String, String, Option<Vec<u8>>)>,
}

/// Limit the indexed run range, not the number of missing observations. Freeze
/// the upper bound so continuous appends cannot starve older invalidations.
pub(crate) async fn repair_run_pr_observations(
    conn: &mut SqliteConnection,
    cursor: Option<PrObservationCursor>,
) -> Result<Option<PrObservationPage>> {
    match read_pr_observation_page(conn, cursor).await? {
        Some(page) => write_pr_observation_page(conn, page).await.map(Some),
        None => Ok(None),
    }
}

async fn read_pr_observation_page(
    conn: &mut SqliteConnection,
    cursor: Option<PrObservationCursor>,
) -> Result<Option<PrObservationSnapshot>> {
    if !crate::scorers::has_table(conn, "run_pr_observations").await? {
        return Ok(None);
    }
    let (start, through) = match cursor {
        Some(cursor) => (cursor.start, cursor.through),
        None => {
            let last: Option<i64> =
                sqlx::query_scalar("SELECT rowid FROM runs ORDER BY rowid DESC LIMIT 1")
                    .fetch_optional(&mut *conn)
                    .await
                    .map_err(db_err)?;
            (i64::MIN, last.unwrap_or(i64::MIN))
        }
    };
    // Snapshot the page before writing. No trigger invalidates a row, so one
    // at this parser version can be stale after an earlier release wrote the
    // URL. Re-read every row this parser may replace. A newer parser's row only
    // advances the cursor. Invalid or absent legacy IDs cannot name an
    // observation but must still count against the scan budget.
    let rows = sqlx::query(
        "SELECT r.rowid AS position,
                CASE WHEN o.run_id IS NULL AND typeof(r.id) = 'text'
                     THEN CAST(r.id AS BLOB) END AS repair_id,
                typeof(r.pr_url) AS kind,
                CASE WHEN o.run_id IS NULL THEN CAST(r.pr_url AS BLOB) END AS raw
         FROM runs r LEFT JOIN run_pr_observations o
           ON o.run_id = r.id AND o.parser_version > ?
         WHERE r.rowid BETWEEN ? AND ?
         ORDER BY r.rowid LIMIT ?",
    )
    .bind(PR_OBSERVATION_VERSION)
    .bind(start)
    .bind(through)
    .bind(PR_OBSERVATION_PAGE_SIZE)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    let scanned = rows.len();
    let next = match rows.last() {
        Some(last) if scanned == PR_OBSERVATION_PAGE_SIZE as usize => {
            let position: i64 = last.try_get("position").map_err(db_err)?;
            (position < through).then(|| PrObservationCursor {
                start: position + 1,
                through,
            })
        }
        _ => None,
    };
    let mut snapshot = Vec::with_capacity(scanned);
    for row in rows {
        let id: Option<&[u8]> = row.try_get("repair_id").map_err(db_err)?;
        let Some(run_id) = id.and_then(|bytes| std::str::from_utf8(bytes).ok()) else {
            continue;
        };
        snapshot.push((
            run_id.to_owned(),
            row.try_get("kind").map_err(db_err)?,
            row.try_get("raw").map_err(db_err)?,
        ));
    }
    Ok(Some(PrObservationSnapshot {
        scanned,
        next,
        rows: snapshot,
    }))
}

async fn write_pr_observation_page(
    conn: &mut SqliteConnection,
    page: PrObservationSnapshot,
) -> Result<PrObservationPage> {
    let mut repaired = 0;
    for (run_id, kind, raw) in page.rows {
        repaired += apply_pr_observation(conn, &run_id, &kind, raw.as_deref()).await?;
    }
    Ok(PrObservationPage {
        scanned: page.scanned,
        repaired,
        next: page.next,
    })
}

/// Storage class and exact bytes of one run's `pr_url`. `None` means no run.
/// SQLx is not asked to decode malformed legacy TEXT or coerce a BLOB to a URL.
type StoredPrUrl = Option<(String, Option<Vec<u8>>)>;

async fn stored_pr_url(conn: &mut SqliteConnection, run_id: &str) -> Result<StoredPrUrl> {
    sqlx::query_as("SELECT typeof(pr_url), CAST(pr_url AS BLOB) FROM runs WHERE id = ?")
        .bind(run_id)
        .fetch_optional(conn)
        .await
        .map_err(db_err)
}

/// Brackets one statement that inserts a run or writes `runs.pr_url`. Call
/// `begin` before it and `finish` after it, in the same write transaction.
/// Every such statement needs this: no trigger invalidates observations.
///
/// Nothing in the application deletes a run or changes its ID. A new statement
/// that does must also delete the observation.
#[must_use = "call finish after the statement"]
pub(crate) struct PrUrlWrite<'a> {
    run_id: &'a str,
    before: StoredPrUrl,
}

impl<'a> PrUrlWrite<'a> {
    pub(crate) async fn begin(conn: &mut SqliteConnection, run_id: &'a str) -> Result<Self> {
        let before = if crate::scorers::has_table(conn, "run_pr_observations").await? {
            stored_pr_url(conn, run_id).await?
        } else {
            None
        };
        Ok(Self { run_id, before })
    }

    /// Drop the observation if the stored bytes changed, then observe them.
    /// Bytes that did not change keep a newer parser's result. A result of
    /// this or an older parser is replaced, which repairs a row left behind by
    /// an earlier release.
    pub(crate) async fn finish(
        self,
        conn: &mut SqliteConnection,
        store: &ControllerStore,
    ) -> Result<()> {
        if !crate::scorers::has_table(conn, "run_pr_observations").await? {
            return Ok(());
        }
        let after = stored_pr_url(conn, self.run_id).await?;
        if after != self.before {
            ControllerStore::ensure_not_closing(conn, self.run_id).await?;
            // Every publication path uses this writer transaction. If it
            // precedes reservation, reserve_pr_close sees the new owner.
            // Otherwise the close guard prevents a transfer during preflight.
            store.ensure_pr_admission(
                after
                    .as_ref()
                    .and_then(|(_, raw)| raw.as_deref())
                    .and_then(|bytes| std::str::from_utf8(bytes).ok()),
            )?;
            sqlx::query("DELETE FROM run_pr_observations WHERE run_id = ?")
                .bind(self.run_id)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        if let Some((kind, raw)) = after {
            apply_pr_observation(conn, self.run_id, &kind, raw.as_deref()).await?;
        }
        Ok(())
    }
}

/// Compare identity, storage class and exact bytes (including NULL) again in
/// the write. A stale snapshot, an identical result or a newer parser's result
/// is a no-op.
async fn apply_pr_observation(
    conn: &mut SqliteConnection,
    run_id: &str,
    kind: &str,
    raw: Option<&[u8]>,
) -> Result<u64> {
    let observation = match (kind, raw) {
        ("null", None) => PrUrlObservation::Blank,
        ("text", Some(bytes)) => match std::str::from_utf8(bytes) {
            Ok(url) => PrUrlObservation::parse(Some(url)),
            Err(_) => PrUrlObservation::Invalid,
        },
        _ => PrUrlObservation::Invalid,
    };
    let (state, authority, repository, route, digits) = match &observation {
        PrUrlObservation::Blank => ("blank", None, None, None, None),
        PrUrlObservation::Invalid => ("invalid", None, None, None, None),
        PrUrlObservation::Parsed(parts) => (
            "parsed",
            Some(parts.observed_authority()),
            Some(parts.repository().as_str()),
            Some(parts.route().as_key()),
            Some(parts.number_digits()),
        ),
    };
    let applied = sqlx::query(
        "INSERT INTO run_pr_observations
            (run_id, parser_version, state, observed_authority, repository, route, number_digits)
         SELECT id, ?, ?, ?, ?, ?, ? FROM runs
         WHERE id = ? AND typeof(pr_url) = ? AND CAST(pr_url AS BLOB) IS ?
         ON CONFLICT(run_id) DO UPDATE SET
            parser_version = excluded.parser_version, state = excluded.state,
            observed_authority = excluded.observed_authority, repository = excluded.repository,
            route = excluded.route, number_digits = excluded.number_digits
         WHERE run_pr_observations.parser_version <= excluded.parser_version
           AND (run_pr_observations.parser_version, run_pr_observations.state,
                run_pr_observations.observed_authority, run_pr_observations.repository,
                run_pr_observations.route, run_pr_observations.number_digits)
               IS NOT (excluded.parser_version, excluded.state, excluded.observed_authority,
                excluded.repository, excluded.route, excluded.number_digits)",
    )
    .bind(PR_OBSERVATION_VERSION)
    .bind(state)
    .bind(authority)
    .bind(repository)
    .bind(route)
    .bind(digits)
    .bind(run_id)
    .bind(kind)
    .bind(raw)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(applied.rows_affected())
}

#[derive(Debug, Eq, PartialEq, Hash)]
enum AdmissionKey {
    PullRequest(String, u64),
    Branch(String, String),
}

type LandAdmissions = std::sync::Mutex<
    std::collections::HashMap<AdmissionKey, std::sync::Weak<tokio::sync::Mutex<()>>>,
>;

/// Pure SQLite store for controller mutations.
#[derive(Debug, Clone, Default)]
pub struct ControllerStore {
    land_admissions: Arc<LandAdmissions>,
    read: OrderUpReadStore,
    orders: OrderUpWriteStore,
}

/// Outcome of attempting to reconcile a `pending_coder_cleanup` row for a
/// legacy over-limit local-cook attempt rejected before coder launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnlaunchedOverLimitCleanupOutcome {
    /// All write-time preconditions held and the exact cleanup row was removed.
    Reconciled,
    /// Preconditions did not hold or the row was already absent; nothing changed.
    Preserved,
}

async fn is_provably_unlaunched_over_limit_cook_cleanup(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    session: &str,
) -> Result<bool> {
    if attempt <= order_up_core::model::LOCAL_COOK_MAX_ATTEMPT {
        return Ok(false);
    }

    let pending: Option<(String, String, Option<String>, i64)> = sqlx::query_as(
        "SELECT provider, model, agent_id, manual
         FROM pending_coder_cleanup
         WHERE session = ?1 AND run_id = ?2 AND attempt = ?3",
    )
    .bind(session)
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some((pending_provider, pending_model, pending_agent_id, manual)) = pending else {
        return Ok(false);
    };
    if manual != 0 || pending_agent_id.is_some() {
        return Ok(false);
    }

    let coding_session: Option<(String, String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT session, bundle, provider, model, agent_id
         FROM coding_sessions
         WHERE run_id = ?1 AND attempt = ?2",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some((cs_session, bundle, cs_provider, cs_model, cs_agent_id)) = coding_session else {
        return Ok(false);
    };
    if cs_session != session
        || bundle.is_empty()
        || cs_agent_id.is_some()
        || cs_provider != pending_provider
        || cs_model != pending_model
    {
        return Ok(false);
    }

    let run: Option<(String, i64, Option<String>, String)> = sqlx::query_as(
        "SELECT stage, attempt, agent_id, summary
         FROM runs
         WHERE id = ?1",
    )
    .bind(run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some((run_stage, run_attempt, run_agent_id, run_summary)) = run else {
        return Ok(false);
    };
    if !TERMINAL_STAGES.contains(&run_stage.as_str()) || run_attempt < attempt {
        return Ok(false);
    }
    if run_attempt == attempt
        && (run_agent_id.is_some()
            || !matches!(
                run_stage.as_str(),
                "needs_you" | "closed" | "cancelled" | "failed" | "interrupted"
            ))
    {
        return Ok(false);
    }

    // Confirm transition history moved from preparing to a pre-launch terminal
    // stage without ever entering coding or any post-coding stage.
    let has_preparing_transition: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM run_transitions
             WHERE run_id = ?1 AND attempt = ?2 AND stage = 'preparing'
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if !has_preparing_transition {
        return Ok(false);
    }
    let has_post_preparing_transition: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM run_transitions
             WHERE run_id = ?1 AND attempt = ?2
               AND stage NOT IN ('queued', 'preparing', 'needs_you', 'closed', 'cancelled', 'failed', 'interrupted')
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_post_preparing_transition {
        return Ok(false);
    }

    let first_preparing_delivery_id: Option<i64> = sqlx::query_scalar(
        "SELECT MIN(id) FROM delivery_events
         WHERE run_id = ?1 AND attempt = ?2 AND stage = 'preparing'",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(prep_id) = first_preparing_delivery_id else {
        return Ok(false);
    };
    let has_terminal_delivery_after_preparing: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM delivery_events
             WHERE run_id = ?1 AND attempt = ?2 AND id > ?3
               AND stage IN ('needs_you', 'closed', 'cancelled', 'failed', 'interrupted')
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(prep_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if !has_terminal_delivery_after_preparing {
        return Ok(false);
    }
    let has_post_preparing_delivery: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM delivery_events
             WHERE run_id = ?1 AND attempt = ?2
               AND stage NOT IN ('queued', 'preparing', 'needs_you', 'closed', 'cancelled', 'failed', 'interrupted')
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_post_preparing_delivery {
        return Ok(false);
    }

    // Rule out any recorded worker launch, reported agent, coder activity,
    // worker questions, attempt checkpoints, or post-assignment rounds.
    let has_worker_session: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM run_worker_sessions
             WHERE (run_id = ?1 AND attempt = ?2 AND role = 'implement')
                OR session_uuid = ?3
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(session)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_worker_session {
        return Ok(false);
    }

    let has_reported_agent: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM reported_coding_agents
             WHERE (run_id = ?1 AND attempt = ?2)
                OR session = ?3
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(session)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_reported_agent {
        return Ok(false);
    }

    if has_coder_activity(&mut *conn, run_id, attempt).await? {
        return Ok(false);
    }
    let has_non_controller_events: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM attempt_events
             WHERE run_id = ?1 AND attempt = ?2 AND source <> 'controller'
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_non_controller_events {
        return Ok(false);
    }

    let has_question_or_checkpoint: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM run_questions WHERE run_id = ?1 AND attempt = ?2
         ) OR EXISTS(
             SELECT 1 FROM run_checkpoints WHERE run_id = ?1 AND attempt = ?2
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_question_or_checkpoint {
        return Ok(false);
    }

    let has_post_launch_or_mismatched_round: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM rounds
             WHERE run_id = ?1 AND attempt = ?2
               AND (
                   kind NOT IN ('coder_assignment', 'setup_retry', 'auto_recovery')
                   OR (kind = 'coder_assignment'
                       AND CASE WHEN json_valid(detail)
                           THEN COALESCE(json_extract(detail, '$.session'), '') NOT IN ('', ?3)
                           ELSE 0 END)
               )
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(session)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_post_launch_or_mismatched_round {
        return Ok(false);
    }

    // Require positive durable evidence that this exact attempt failed before
    // launch with the local cook checkout limit error. Missing agent IDs alone
    // cannot rule out an interrupted launch.
    let expected_error = order_up_core::model::invalid_cook_attempt_message(attempt);
    if run_attempt == attempt
        && matches!(
            run_stage.as_str(),
            "needs_you" | "cancelled" | "failed" | "interrupted"
        )
        && run_summary.trim() == expected_error
    {
        return Ok(true);
    }

    let has_thread_event_evidence: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM run_thread_events
             WHERE run_id = ?1 AND attempt = ?2
               AND (
                   (stage IN ('needs_you', 'cancelled', 'failed', 'interrupted')
                    AND trim(summary) = ?3)
                   OR (stage = 'closed'
                       AND CASE WHEN json_valid(payload_json)
                           THEN json_extract(payload_json, '$.previous_stage') = 'needs_you'
                                AND trim(COALESCE(json_extract(payload_json, '$.previous_summary'), '')) = ?3
                           ELSE 0 END)
               )
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(&expected_error)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_thread_event_evidence {
        return Ok(true);
    }

    let expected_hash = order_up_core::workstreams::decision_text_hash(&expected_error);
    let has_owner_call_evidence: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM owner_calls oc
             WHERE oc.run_id = ?1
               AND oc.stage = 'needs_you'
               AND oc.revision = ?3
               AND oc.agent_id IS NULL
               AND (
                   EXISTS(
                       SELECT 1 FROM delivery_events de
                       WHERE de.run_id = ?1 AND de.attempt = ?2 AND de.stage = 'needs_you'
                         AND unixepoch(de.stamp) = oc.surfaced
                   )
                   OR EXISTS(
                       SELECT 1 FROM run_transitions rt
                       WHERE rt.run_id = ?1 AND rt.attempt = ?2 AND rt.stage = 'needs_you'
                         AND unixepoch(rt.stamp) = oc.surfaced
                   )
               )
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(&expected_hash)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(has_owner_call_evidence)
}

pub(crate) async fn paseo_permits_pr_mutation(conn: &mut SqliteConnection) -> Result<bool> {
    use order_up_core::settings::{PaseoReleaseSetting, PASEO_RELEASE};
    let raw = OrderUpReadStore
        .setting_raw(conn, PASEO_RELEASE.as_str())
        .await?;
    Ok(PaseoReleaseSetting::permits_pr_mutation(raw.as_deref()))
}

/// A sibling may already have committed its update before close admission.
/// Unlike the reconciliation scan, malformed evidence cannot be skipped here.
pub(crate) async fn close_blocked_by_branch_update(
    conn: &mut SqliteConnection,
    run: &RunRow,
    repository: &str,
    number: i64,
) -> Result<bool> {
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT key, value FROM settings WHERE key LIKE ?")
            .bind(format!("{PENDING_PR_BRANCH_UPDATE_PREFIX}%"))
            .fetch_all(conn)
            .await
            .map_err(db_err)?;
    for (key, raw) in rows {
        let update: PendingPrBranchUpdate = serde_json::from_str(&raw).map_err(|_| {
            OrderUpError::Conflict("Malformed pending PR branch-update state".into())
        })?;
        if key != pending_pr_branch_update_key(&update.run_id, update.attempt)
            || update.run_id == run.id
            || (update.repository.eq_ignore_ascii_case(repository)
                && i64::try_from(update.pr_number).ok() == Some(number))
            || (update.target_id == run.target_id
                && run.published_branch.as_deref() == Some(update.branch.as_str()))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Normalize a GitHub PR URL for comparisons (case-insensitive, no trailing slash).
pub fn normalize_pr_url(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
}

/// Find an in-flight run that already owns the pull request or its branch.
///
/// Runs parked in `pr_open` only observe the PR (CI, owner reviews, merge) and
/// tolerate new commits, so they do not block a revision. Read-only
/// `pr-review` runs never push and also do not block. Any other active run
/// with the same PR URL, the same published branch on the same target, or a
/// queued `pr-revise` for the same PR owns it.
pub fn conflicting_revision_owner<'a>(
    runs: &'a [RunRow],
    exclude_run_id: Option<&str>,
    target_id: &str,
    pr_url: &str,
    head_branch: &str,
) -> Option<&'a RunRow> {
    use order_up_core::lessons::{pr_review_inputs, pr_revise_inputs, PR_REVIEW_TASK};
    let wanted = normalize_pr_url(pr_url);
    runs.iter().find(|r| {
        if exclude_run_id == Some(r.id.as_str())
            || r.stage == "pr_open"
            || !ACTIVE_STAGES.contains(&r.stage.as_str())
            || r.is_cancelled()
        {
            return false;
        }
        let task_spec = r.task_spec.as_deref();
        if pr_review_inputs(task_spec).is_some()
            || order_up_core::lessons::run_task_kind(task_spec).as_deref() == Some(PR_REVIEW_TASK)
        {
            return false;
        }
        let same_url = r
            .pr_url
            .as_deref()
            .is_some_and(|u| normalize_pr_url(u) == wanted);
        let same_branch =
            r.target_id == target_id && r.published_branch.as_deref() == Some(head_branch);
        let queued_revise = pr_revise_inputs(task_spec).is_some_and(|rv| {
            normalize_pr_url(&rv.pr_url) == wanted
                || (r.target_id == target_id && rv.head_branch == head_branch)
        });
        same_url || same_branch || queued_revise
    })
}

/// Match a completed publication, never just the intended branch of a ready run.
pub fn matches_published_pr(
    run: &RunRow,
    target: &str,
    url: &str,
    branch: &str,
    head: &str,
) -> bool {
    use order_up_core::{
        forge::PrRef,
        lessons::{run_task_kind, PR_REVIEW_TASK},
    };
    !run.is_cancelled()
        && run.target_id == target
        && order_up_core::is_valid_git_sha1(head)
        && !head.bytes().all(|b| b == b'0')
        && run.head.as_deref() == Some(head)
        && run.published_head.as_deref() == Some(head)
        && run.published_branch.as_deref() == Some(branch)
        && run
            .pr_url
            .as_deref()
            .and_then(PrRef::parse_github_pr)
            .zip(PrRef::parse_github_pr(url))
            .is_some_and(|(a, b)| a.canonical_url().eq_ignore_ascii_case(&b.canonical_url()))
        && run_task_kind(run.task_spec.as_deref()).as_deref() != Some(PR_REVIEW_TASK)
}

/// A manual revision can name one completed ready draft inspected at intake.
/// Automatic revisions can never inherit this exception.
#[derive(serde::Deserialize)]
pub struct PriorDraft {
    pub prior_run_id: String,
    prior_stage: String,
    pub prior_head: String,
    queued_head: String,
}

struct ReplacementPredecessor {
    id: String,
    pr: order_up_core::forge::PrRef,
    branch: String,
}

pub fn prior_ready_draft(task: Option<&str>) -> Option<PriorDraft> {
    #[derive(serde::Deserialize)]
    struct RevisionAudit {
        inputs: PriorDraft,
    }
    if order_up_core::lessons::pr_revise_inputs(task)?
        .auto_revise_batch_key
        .is_some()
    {
        return None;
    }
    let audit = serde_json::from_str::<RevisionAudit>(task?).ok()?.inputs;
    (audit.prior_stage == "ready" && audit.prior_head == audit.queued_head).then_some(audit)
}

// Claiming a revision and reactivating its parent are competing writes.
// Repeat the controller's ownership test in the same transaction as each.
async fn ensure_revision_unowned(
    conn: &mut SqliteConnection,
    target: &str,
    url: &str,
    branch: &str,
    prior: Option<PriorDraft>,
) -> Result<()> {
    let runs = OrderUpReadStore
        .active_runs_in_stages(conn, ACTIVE_STAGES)
        .await?;
    if let Some(audit) = &prior {
        if !runs.iter().any(|r| {
            r.id == audit.prior_run_id
                && r.stage == "ready"
                && matches_published_pr(r, target, url, branch, &audit.prior_head)
        }) {
            return Err(OrderUpError::Conflict(
                "Draft publication changed during revision admission".into(),
            ));
        }
    }
    let exclude = prior.as_ref().map(|p| p.prior_run_id.as_str());
    if conflicting_revision_owner(&runs, exclude, target, url, branch).is_some() {
        return Err(OrderUpError::Conflict(
            "Another active run owns this PR or branch".into(),
        ));
    }
    Ok(())
}

/// Both sides of the close/revision interlock must agree on task identity.
pub(crate) fn revision_identity(
    task: Option<&str>,
) -> Result<Option<(order_up_core::forge::PrRef, String)>> {
    use order_up_core::lessons::{parse_pr_revise_task, ParsedPrReviseTask};
    let Some(raw) = task.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    let invalid = || OrderUpError::Conflict("Cannot establish queued revision identity".into());
    order_up_core::expediter::parse_json_no_duplicate_keys(raw).map_err(|_| invalid())?;
    match parse_pr_revise_task(Some(raw)) {
        ParsedPrReviseTask::NotRevise => Ok(None),
        ParsedPrReviseTask::Invalid(_) => Err(invalid()),
        ParsedPrReviseTask::Valid(r) => {
            let pr = order_up_core::forge::PrRef::parse_github_pr(&r.pr_url)
                .filter(|pr| pr.number() == r.pr_number)
                .ok_or_else(invalid)?;
            Ok(Some((pr, r.head_branch)))
        }
    }
}

/// Check all durable close identities on the writer admitting a revision or branch update.
/// Manual revisions may have no parent, so PR and branch are independent keys.
pub(crate) async fn pr_mutation_blocked_by_close(
    conn: &mut SqliteConnection,
    parent: Option<&str>,
    repository: &str,
    number: u64,
    target: &str,
    branch: &str,
) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pending_pr_closes
         WHERE run_id = ? OR (repository = ? AND pr_number = ?)
            OR (target_id = ? AND branch = ?))",
    )
    .bind(parent)
    .bind(repository)
    .bind(
        i64::try_from(number)
            .map_err(|_| OrderUpError::InvalidData("PR number exceeds SQLite range".to_owned()))?,
    )
    .bind(target)
    .bind(branch)
    .fetch_one(conn)
    .await
    .map_err(db_err)
}

impl ControllerStore {
    pub fn new(read: OrderUpReadStore, orders: OrderUpWriteStore) -> Self {
        Self {
            read,
            orders,
            land_admissions: Default::default(),
        }
    }

    // Changing a URL and promoting an existing sibling to pr_open both
    // establish ownership. The writer serializes either with reservation.
    fn ensure_pr_admission(&self, url: Option<&str>) -> Result<()> {
        if let Some(pr) = url.and_then(|url| {
            order_up_core::forge::PrRef::parse_github_canonical(
                &url.trim().trim_end_matches('/').to_ascii_lowercase(),
            )
        }) {
            let admission = self.land_admission(pr.repo().path().as_str(), pr.number());
            if admission.try_lock().is_err() {
                return Err(OrderUpError::Conflict(
                    "PR admission already in progress".into(),
                ));
            }
        }
        Ok(())
    }

    fn ensure_branch_admission(&self, target: &str, branch: Option<&str>) -> Result<()> {
        if let Some(branch) = branch {
            if self.branch_admission(target, branch).try_lock().is_err() {
                return Err(OrderUpError::Conflict(
                    "PR admission already in progress".into(),
                ));
            }
        }
        Ok(())
    }

    async fn ensure_revision_admission(
        &self,
        conn: &mut SqliteConnection,
        target: &str,
        parent: Option<&str>,
        task: Option<&str>,
        entering: bool,
    ) -> Result<()> {
        let (pr, branch) = match revision_identity(task) {
            Ok(Some(identity)) => identity,
            Ok(None) => return Ok(()),
            Err(error) => {
                // Preserve legacy task handling outside close admission. An
                // ambiguous task cannot prove disjointness from a durable hold.
                let held: bool =
                    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pending_pr_closes)")
                        .fetch_one(conn)
                        .await
                        .map_err(db_err)?;
                return if held { Err(error) } else { Ok(()) };
            }
        };
        self.ensure_pr_admission(Some(&pr.canonical_url()))?;
        self.ensure_branch_admission(target, Some(&branch))?;
        if pr_mutation_blocked_by_close(
            conn,
            parent,
            pr.repo().path().as_str(),
            pr.number(),
            target,
            &branch,
        )
        .await?
        {
            return Err(OrderUpError::Conflict(
                "PR close pending reconciliation".into(),
            ));
        }
        if entering {
            let prior = if parent.is_none() {
                prior_ready_draft(task)
            } else {
                None
            };
            ensure_revision_unowned(conn, target, &pr.canonical_url(), &branch, prior).await?;
        }
        Ok(())
    }

    async fn ensure_run_admission(&self, conn: &mut SqliteConnection, run: &RunRow) -> Result<()> {
        self.ensure_pr_admission(run.pr_url.as_deref())?;
        self.ensure_branch_admission(&run.target_id, run.published_branch.as_deref())?;
        self.ensure_revision_admission(
            conn,
            &run.target_id,
            run.feedback_parent.as_deref(),
            run.task_spec.as_deref(),
            !ACTIVE_STAGES.contains(&run.stage.as_str()),
        )
        .await
    }

    pub(crate) fn land_admission(&self, repo: &str, number: u64) -> Arc<tokio::sync::Mutex<()>> {
        self.admission(AdmissionKey::PullRequest(repo.to_ascii_lowercase(), number))
    }

    pub(crate) fn branch_admission(
        &self,
        target: &str,
        branch: &str,
    ) -> Arc<tokio::sync::Mutex<()>> {
        self.admission(AdmissionKey::Branch(target.into(), branch.into()))
    }

    fn admission(&self, key: AdmissionKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .land_admissions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        locks.retain(|_, v| v.strong_count() > 0);
        let slot = locks.entry(key).or_default();
        if let Some(lock) = slot.upgrade() {
            return lock;
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        *slot = Arc::downgrade(&lock);
        lock
    }

    pub async fn set_setting(
        &self,
        conn: &mut SqliteConnection,
        key: &str,
        value: &Value,
    ) -> Result<()> {
        let raw = serde_json::to_string(value)
            .map_err(|e| OrderUpError::InvalidData(format!("encode setting `{key}`: {e}")))?;
        sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
            .bind(key)
            .bind(raw)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// Reads `settings[key]` on the writer connection, transforms it via `mutate`, and
    /// persists the updated JSON inside the caller's single sole-writer transaction.
    pub async fn update_setting_atomic<T, F>(
        &self,
        conn: &mut SqliteConnection,
        key: &str,
        mutate: F,
    ) -> Result<T>
    where
        F: FnOnce(Option<Value>) -> Result<(Value, T)>,
    {
        let current = self.read.setting_json(conn, key).await?;
        let (next, output) = mutate(current)?;
        self.set_setting(conn, key, &next).await?;
        Ok(output)
    }

    pub async fn delete_setting(&self, conn: &mut SqliteConnection, key: &str) -> Result<()> {
        sqlx::query("DELETE FROM settings WHERE key = ?")
            .bind(key)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_heartbeat(&self, conn: &mut SqliteConnection, unix_ts: f64) -> Result<()> {
        self.set_setting(conn, "heartbeat", &json!(unix_ts)).await
    }

    pub async fn set_setting_typed<T: serde::Serialize>(
        &self,
        conn: &mut SqliteConnection,
        key: &order_up_core::settings::SettingKey<T>,
        value: &T,
    ) -> Result<()> {
        let encoded = serde_json::to_value(value).map_err(|e| {
            OrderUpError::InvalidData(format!("setting `{}` encode: {e}", key.as_str()))
        })?;
        self.set_setting(conn, key.as_str(), &encoded).await
    }

    pub async fn set_provider_cooldown(
        &self,
        conn: &mut SqliteConnection,
        provider: &str,
        reason: &str,
        until_unix: f64,
    ) -> Result<()> {
        let key = order_up_core::settings::provider_cooldown_key(provider);
        let payload = order_up_core::settings::ProviderCooldownSetting::new(reason, until_unix);
        self.set_setting_typed(conn, &key, &payload).await
    }

    pub async fn remember_models(
        &self,
        conn: &mut SqliteConnection,
        models: &[(String, String)],
    ) -> Result<()> {
        for (provider, model) in models {
            sqlx::query("INSERT OR IGNORE INTO assignment_models (provider, model) VALUES (?, ?)")
                .bind(provider)
                .bind(model)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        Ok(())
    }

    pub async fn insert_run(
        &self,
        conn: &mut SqliteConnection,
        req: &InsertRunRequest,
        now: OffsetDateTime,
    ) -> Result<InsertRunOutcome> {
        self.ensure_revision_admission(
            conn,
            &req.target_id,
            req.feedback_parent.as_deref(),
            req.task_spec.as_deref(),
            ACTIVE_STAGES.contains(&req.initial_stage.as_str()),
        )
        .await?;
        let run_id = req
            .run_id
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let stamp = format_utc_seconds(now);

        let url_write = PrUrlWrite::begin(conn, &run_id).await?;
        let insert_res = sqlx::query(
            "INSERT INTO runs (
                id, issue_id, identifier, title, instructions, fingerprint, stage,
                created, updated, target_id, profile_hash, stage_id, stage_hash,
                stage_spec, task_spec, feedback_parent, summary
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&run_id)
        .bind(req.issue_id)
        .bind(&req.identifier)
        .bind(&req.title)
        .bind(&req.instructions)
        .bind(&req.fingerprint)
        .bind(&req.initial_stage)
        .bind(&stamp)
        .bind(&stamp)
        .bind(&req.target_id)
        .bind(&req.profile_hash)
        .bind(&req.stage_id)
        .bind(&req.stage_hash)
        .bind(&req.stage_spec)
        .bind(&req.task_spec)
        .bind(&req.feedback_parent)
        .bind(&req.initial_summary)
        .execute(&mut *conn)
        .await;

        let inserted = insert_res.map_err(|err| {
            let msg = err.to_string();
            if msg.contains("UNIQUE") || msg.contains("one_open_issue") {
                return OrderUpError::Conflict(
                    "This task already has an open order up run".to_owned(),
                );
            }
            db_err(err)
        })?;
        if inserted.rows_affected() != 0 {
            url_write.finish(conn, self).await?;
        }

        if req.initial_stage == "needs_you" {
            identify_owner_call(conn, &run_id, &req.initial_summary, &stamp).await?;
        }

        let mut attached_order_id = None;
        if let Some(ref parent_run_id) = req.feedback_parent {
            let parent_order: Option<String> =
                sqlx::query_scalar("SELECT order_id FROM runs WHERE id = ?")
                    .bind(parent_run_id)
                    .fetch_optional(&mut *conn)
                    .await
                    .map_err(db_err)?
                    .flatten();
            if let Some(oid) = parent_order {
                sqlx::query("UPDATE runs SET order_id = ? WHERE id = ?")
                    .bind(&oid)
                    .bind(&run_id)
                    .execute(&mut *conn)
                    .await
                    .map_err(db_err)?;
                attached_order_id = Some(oid);
            }
        } else if req.stage_id.is_empty() {
            // Attach to existing open order for this issue if one exists, otherwise create one if kind recorded.
            let existing: Option<String> = sqlx::query_scalar(
                "SELECT o.id FROM orders o
                 JOIN order_issues oi ON oi.order_id = o.id
                 WHERE oi.issue_id = ? AND o.state = 'open'
                 ORDER BY o.created DESC LIMIT 1",
            )
            .bind(req.issue_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;

            if let Some(oid) = existing {
                sqlx::query("UPDATE runs SET order_id = ? WHERE id = ?")
                    .bind(&oid)
                    .bind(&run_id)
                    .execute(&mut *conn)
                    .await
                    .map_err(db_err)?;
                attached_order_id = Some(oid);
            } else if let Some(ref kind) = req.attach_kind {
                let newest: Option<i64> =
                    sqlx::query_scalar("SELECT MAX(version) FROM kind_versions WHERE kind = ?")
                        .bind(kind)
                        .fetch_optional(&mut *conn)
                        .await
                        .map_err(db_err)?
                        .flatten();
                if let Some(version) = newest {
                    let created = self
                        .orders
                        .create_order(
                            conn,
                            &CreateOrderRequest {
                                kind: kind.clone(),
                                version,
                                issue_id: req.issue_id,
                                identifier: req.identifier.clone(),
                                target_id: req.target_id.clone(),
                                title: req.title.clone(),
                                split_from: None,
                                order_id: None,
                            },
                            now,
                        )
                        .await?;
                    sqlx::query("UPDATE runs SET order_id = ? WHERE id = ?")
                        .bind(&created.order_id)
                        .bind(&run_id)
                        .execute(&mut *conn)
                        .await
                        .map_err(db_err)?;
                    attached_order_id = Some(created.order_id);
                }
            }
        }

        if req.issue_id > 0 && !req.initial_summary.is_empty() {
            let marker = format!("kitchen:{run_id}:1:{}", req.initial_stage);
            let label = req.initial_stage.replace('_', " ");
            let content = format!(
                "**order up · {label}**\n\n{}\n\n<!-- {marker} -->",
                req.initial_summary
            );
            sqlx::query("INSERT INTO outbox (issue_id, content) VALUES (?, ?)")
                .bind(req.issue_id)
                .bind(content)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }

        Ok(InsertRunOutcome {
            run_id,
            order_id: attached_order_id,
        })
    }

    pub async fn record_run_event(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordRunEventRequest,
        now: OffsetDateTime,
    ) -> Result<RunRow> {
        let run = self
            .read
            .run_by_id(conn, &req.run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))?;

        if ACTIVE_STAGES.contains(&req.stage.as_str()) {
            self.ensure_run_admission(conn, &run).await?;
        }
        if run.stage != req.stage {
            Self::ensure_not_closing(conn, &run.id).await?;
        }

        // Includes live question replies and retained PR verification. Direct
        // retry SQL uses the same guard before incrementing the attempt.
        if TERMINAL_STAGES.contains(&run.stage.as_str())
            && ACTIVE_STAGES.contains(&req.stage.as_str())
        {
            crate::dream_batches::check_retry(conn, &run).await?;
        }

        // A retry can reproduce the rejected commit. Preserve the owner's retry
        // path instead of advertising a candidate that can never be published.
        let rejection;
        let req = if req.stage == "ready"
            && crate::buzz_builds::rejected_head(conn, &run.id, run.head.as_deref())
                .await
                .map_err(db_err)?
        {
            rejection = crate::buzz_builds::changes_requested(&run.id);
            &rejection
        } else {
            req
        };

        // A remote session ID can precede worker startup. Preserve the session
        // history but retract the launch marker on confirmed setup failure.
        if run.stage == "coding"
            && matches!(
                req.notice.as_deref(),
                Some("setup_failed" | "subscription_busy")
            )
            && !has_coder_activity(&mut *conn, &run.id, run.attempt).await?
        {
            sqlx::query("UPDATE runs SET agent_id=NULL WHERE id=? AND attempt=?")
                .bind(&run.id)
                .bind(run.attempt)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        if run.stage == "coding" && TERMINAL_STAGES.contains(&req.stage.as_str()) {
            sqlx::query(
                "INSERT OR IGNORE INTO pending_coder_cleanup (session, run_id, attempt, provider, model, agent_id)
                 SELECT session, run_id, attempt, provider, model, agent_id
                 FROM coding_sessions
                 WHERE run_id = ? AND attempt = ?",
            )
            .bind(&req.run_id)
            .bind(run.attempt)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }

        let stamp = req.stamp.clone().unwrap_or_else(|| format_utc_seconds(now));
        sqlx::query("UPDATE runs SET stage = ?, summary = ?, updated = ? WHERE id = ?")
            .bind(&req.stage)
            .bind(&req.summary)
            .bind(&stamp)
            .bind(&req.run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;

        if run.stage == "coding" && req.stage != "coding" {
            let _ = crate::controller_events::revoke_tokens_for_run(
                conn,
                &req.run_id,
                Some(run.attempt),
                &stamp,
            )
            .await?;
        }

        if run
            .task_spec
            .as_deref()
            .is_some_and(|s| s.contains("skill-consolidate"))
        {
            // Retry increments attempt. A new stop on the same attempt supersedes
            // its old cause, even if it is now an owner question.
            let key = format!("dream_stop:{}:{}", run.id, run.attempt);
            if matches!(req.stage.as_str(), "needs_you" | "interrupted") {
                use crate::dream_batches::Stop;
                let stop = if req.stage == "interrupted" {
                    Stop::Interrupted
                } else {
                    Stop::from_notice(req.notice.as_deref()).unwrap_or(Stop::Owner)
                };
                self.set_setting(conn, &key, &serde_json::json!(stop))
                    .await?;
            } else if req.stage == "cancelled" {
                sqlx::query("DELETE FROM settings WHERE key=?")
                    .bind(key)
                    .execute(&mut *conn)
                    .await
                    .map_err(db_err)?;
            }
        }

        if req.stage == "needs_you" {
            identify_owner_call(conn, &req.run_id, &req.summary, &stamp).await?;
        }

        if req.emit_outbox && run.issue_id > 0 {
            let notice = req.notice.as_deref().unwrap_or(&req.stage);
            let marker = format!("kitchen:{}:{}:{notice}", req.run_id, run.attempt);
            let label = req.stage.replace('_', " ");
            let text = format!(
                "**order up · {label}**\n\n{}\n\n<!-- {marker} -->",
                req.summary
            );
            sqlx::query("INSERT INTO outbox (issue_id, content) VALUES (?, ?)")
                .bind(run.issue_id)
                .bind(text)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }

        if req.stage == "merged" {
            crate::replacements::settle(conn, &run, &stamp, now).await?;
        }
        if req.stage == "cancelled" {
            let _ = crate::paseo_threads::supersede_pending_questions(
                conn,
                &req.run_id,
                "cancelled",
                now,
            )
            .await?;
        }
        crate::paseo_threads::maybe_record_bound_stage_event(
            conn,
            &req.run_id,
            run.attempt,
            &req.stage,
            &req.summary,
            req.notice.as_deref(),
            now,
        )
        .await?;

        self.read
            .run_by_id(conn, &req.run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))
    }

    pub async fn update_run_fields(
        &self,
        conn: &mut SqliteConnection,
        req: &UpdateRunFieldsRequest,
        now: OffsetDateTime,
    ) -> Result<()> {
        if req.stage.is_some()
            || req.head.is_some()
            || req.pr_url.is_some()
            || req.published_head.is_some()
            || req.published_branch.is_some()
        {
            if let Some((target, branch, task, parent)) =
                sqlx::query_as::<_, (String, Option<String>, Option<String>, Option<String>)>(
                    "SELECT target_id, published_branch, task_spec, feedback_parent FROM runs WHERE id=?",
                )
                .bind(&req.run_id)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?
            {
                self.ensure_branch_admission(&target, branch.as_deref())?;
                self.ensure_branch_admission(&target, req.published_branch.as_deref())?;
                self.ensure_revision_admission(conn, &target, parent.as_deref(), task.as_deref(), false).await?;
            }
            let existing = stored_pr_url(conn, &req.run_id).await?;
            self.ensure_pr_admission(
                existing
                    .as_ref()
                    .and_then(|(_, raw)| raw.as_deref())
                    .and_then(|bytes| std::str::from_utf8(bytes).ok()),
            )?;
            self.ensure_pr_admission(req.pr_url.as_deref())?;
            Self::ensure_not_closing(conn, &req.run_id).await?;
        }
        let stamp = format_utc_seconds(now);
        let url_write = match req.pr_url {
            Some(_) => Some(PrUrlWrite::begin(conn, &req.run_id).await?),
            None => None,
        };
        let updated = sqlx::query(
            "UPDATE runs SET
                stage = COALESCE(?, stage),
                head = COALESCE(?, head),
                tree = COALESCE(?, tree),
                base = COALESCE(?, base),
                stage_hash = COALESCE(?, stage_hash),
                agent_id = COALESCE(?, agent_id),
                summary = COALESCE(?, summary),
                pr_url = COALESCE(?, pr_url),
                published_head = COALESCE(?, published_head),
                published_branch = COALESCE(?, published_branch),
                updated = ?
             WHERE id = ?",
        )
        .bind(&req.stage)
        .bind(&req.head)
        .bind(&req.tree)
        .bind(&req.base)
        .bind(&req.stage_hash)
        .bind(&req.agent_id)
        .bind(&req.summary)
        .bind(&req.pr_url)
        .bind(&req.published_head)
        .bind(&req.published_branch)
        .bind(&stamp)
        .bind(&req.run_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if let Some(url_write) = url_write.filter(|_| updated.rows_affected() != 0) {
            url_write.finish(conn, self).await?;
        }
        Ok(())
    }

    /// Atomically advance `runs.published_head` during `watch_open_prs` ONLY when:
    /// - no `pending_pr_branch_update` setting exists for `(run_id, attempt)` (including any
    ///   malformed persisted row, which fails closed), AND
    /// - the run is still in `pr_open` at the expected `(attempt, head, published_head)`.
    ///
    /// Returns `Ok(true)` iff the row was updated; `Ok(false)` when blocked by a pending or
    /// unresolved branch-update intent or a concurrent run state change.
    #[allow(clippy::too_many_arguments)]
    pub async fn advance_pr_watch_published_head(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
        expected_head: Option<&str>,
        expected_published_head: Option<&str>,
        observed_head: &str,
        now: OffsetDateTime,
    ) -> Result<bool> {
        if !order_up_core::is_valid_git_sha1(observed_head) {
            return Err(OrderUpError::InvalidData(
                "invalid observed PR head SHA".to_owned(),
            ));
        }
        let pending_key = pending_pr_branch_update_key(run_id, attempt);
        let has_pending: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM settings WHERE key = ?1)")
                .bind(&pending_key)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
        if has_pending {
            return Ok(false);
        }
        let stamp = format_utc_seconds(now);
        let updated = sqlx::query(
            "UPDATE runs
                SET published_head = ?1,
                    updated = ?2
              WHERE id = ?3
                AND attempt = ?4
                AND stage = 'pr_open'
                AND head IS ?5
                AND published_head IS ?6
                AND NOT EXISTS (SELECT 1 FROM pending_pr_closes WHERE run_id = ?3)",
        )
        .bind(observed_head)
        .bind(&stamp)
        .bind(run_id)
        .bind(attempt)
        .bind(expected_head)
        .bind(expected_published_head)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(updated.rows_affected() == 1)
    }

    pub async fn update_waiting_summary(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
        stage: &str,
        summary: &str,
        now: OffsetDateTime,
    ) -> Result<()> {
        let stamp = format_utc_seconds(now);
        sqlx::query(
            "UPDATE runs SET summary = ?, updated = ?
             WHERE id = ? AND attempt = ? AND stage = ? AND summary != ?",
        )
        .bind(summary)
        .bind(&stamp)
        .bind(run_id)
        .bind(attempt)
        .bind(stage)
        .bind(summary)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    // Preserve the original close snapshot until terminal reconciliation.
    pub(crate) async fn ensure_not_closing(
        conn: &mut SqliteConnection,
        run_id: &str,
    ) -> Result<()> {
        // Legacy field writers also operate against rolled-back schemas.
        // A missing table on a migrated database must still fail closed.
        if !crate::scorers::has_table(conn, "pending_pr_closes").await? {
            let migrated: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM _sqlx_migrations WHERE version >= 46)",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
            if !migrated {
                return Ok(());
            }
        }
        let closing: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pending_pr_closes WHERE run_id=?)")
                .bind(run_id)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
        if closing {
            return Err(OrderUpError::Conflict(
                "PR close pending reconciliation".into(),
            ));
        }
        Ok(())
    }

    pub async fn request_cancel(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        now: OffsetDateTime,
    ) -> Result<()> {
        let run = self
            .read
            .run_by_id(conn, run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{run_id}` not found")))?;
        Self::ensure_not_closing(conn, run_id).await?;
        let uncancellable = matches!(
            run.stage.as_str(),
            "publishing" | "publication_retry" | "publication_attention" | "pr_open"
        );
        let is_needs_you = run.stage == "needs_you";
        if (!ACTIVE_STAGES.contains(&run.stage.as_str()) && !is_needs_you) || uncancellable {
            return Err(OrderUpError::InvalidInput(
                "This run is no longer cancellable".to_owned(),
            ));
        }
        // Admission rechecks the predecessor in this same writer. Whichever
        // operation commits first owns the decision, even before a replacement
        // records its PR URL and while its branch push is in flight.
        if run.stage == "ready" {
            let active = self.read.active_runs_in_stages(conn, ACTIVE_STAGES).await?;
            if active.iter().any(|other| {
                other.stage != "pr_open"
                    && other.target_id == run.target_id
                    && other.feedback_parent.is_none()
                    && prior_ready_draft(other.task_spec.as_deref())
                        .is_some_and(|audit| audit.prior_run_id == run.id)
            }) {
                return Err(OrderUpError::Conflict(
                    "An active draft replacement owns this publication. Resolve the replacement first.".into(),
                ));
            }
        }
        let stamp = format_utc_seconds(now);
        if is_needs_you {
            sqlx::query(
                "UPDATE runs SET stage = 'cancelled', cancel = 1, summary = 'Cancelled by owner.', updated = ? WHERE id = ?",
            )
            .bind(&stamp)
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
            let _ =
                crate::paseo_threads::supersede_pending_questions(conn, run_id, "cancelled", now)
                    .await?;
            crate::paseo_threads::maybe_record_bound_stage_event(
                conn,
                run_id,
                run.attempt,
                "cancelled",
                "Cancelled by owner.",
                Some("cancelled"),
                now,
            )
            .await?;
        } else {
            sqlx::query("UPDATE runs SET cancel = 1, updated = ? WHERE id = ?")
                .bind(&stamp)
                .bind(run_id)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
            let _ =
                crate::paseo_threads::supersede_pending_questions(conn, run_id, "cancelled", now)
                    .await?;
        }
        // The process may die before a verifier sees its cancellation token.
        // Keep the stop and all unresolved creates for this run in one commit,
        // including an ambiguous POST deferred back to verification_queued.
        crate::sandbox_receipts::cancel_run(conn, run_id)
            .await
            .map_err(db_err)?;
        let _ = crate::controller_events::revoke_tokens_for_run(conn, run_id, None, &stamp).await?;
        crate::workflow_proposals::revoke_workflow_proposals_for_run(conn, run_id).await?;
        Ok(())
    }

    /// Close a `needs_you` run whose work shipped or was replaced elsewhere.
    ///
    /// Returns `false` without writing when the run left `needs_you`, moved to
    /// another attempt, was cancelled since the caller read it, or its latest
    /// question has an answer that may still be on its way to the worker. The run moves
    /// to the `closed` history stage with a summary that names the evidence, so
    /// it is not reported as an owner cancellation. Pending questions are
    /// superseded and undelivered owner prompts are retired from chat delivery.
    /// Worker tokens and sandbox receipts are revoked as for a cancel. Retained
    /// candidates and work directories are left for normal cleanup.
    pub async fn reconcile_needs_you(
        &self,
        conn: &mut SqliteConnection,
        stop: &crate::needs_you::Stop,
        owned: &crate::needs_you::Ownership,
        observation: &crate::needs_you::Observation,
        now: OffsetDateTime,
    ) -> Result<bool> {
        use crate::needs_you::Observation;
        let run_id = stop.run.id.as_str();
        let attempt = stop.run.attempt;
        if crate::needs_you::held(conn).await? {
            return Ok(false);
        }
        // An answered latest question means delivery to the worker may be in
        // flight; leave the run to the answer path.
        let previous = sqlx::query(
            "SELECT r.* FROM runs r
             WHERE r.id = ? AND r.attempt = ? AND r.stage = 'needs_you' AND r.cancel = 0
               AND NOT EXISTS (SELECT 1 FROM pending_pr_closes WHERE run_id = r.id)
               AND (SELECT MAX(id) FROM delivery_events
                    WHERE run_id = r.id AND attempt = r.attempt) = ?
               AND COALESCE((SELECT q.status FROM run_questions q
                             WHERE q.run_id = r.id AND q.attempt = r.attempt
                             ORDER BY q.created DESC, q.rowid DESC LIMIT 1), '') <> 'answered'",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(stop.generation)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        if previous
            .as_ref()
            .map(try_run_from_row)
            .transpose()?
            .as_ref()
            != Some(&stop.run)
        {
            return Ok(false);
        }
        let previous_summary = &stop.run.summary;
        // Dispatch requires leaving needs_you through this same writer.
        // Check the live supervisor after the last read, before mutating.
        if owned(run_id) {
            return Ok(false);
        }
        let key = crate::needs_you::diagnostic_key(run_id);
        let resolution = match observation {
            Observation::Close(resolution) => resolution,
            Observation::Lookup(issue) => {
                if let Some(issue) = issue {
                    let diagnostic = crate::needs_you::Diagnostic::new(stop, *issue);
                    self.set_setting_typed(conn, &key, &diagnostic).await?;
                } else {
                    self.delete_setting(conn, key.as_str()).await?;
                }
                return Ok(false);
            }
        };
        let stamp = format_utc_seconds(now);
        let summary = resolution.summary();
        sqlx::query(
            "UPDATE runs SET stage = ?, summary = ?, updated = ?
             WHERE id = ? AND attempt = ? AND stage = 'needs_you' AND cancel = 0",
        )
        .bind(order_up_core::needs_you::NeedsYouResolution::STAGE)
        .bind(&summary)
        .bind(&stamp)
        .bind(run_id)
        .bind(attempt)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        self.delete_setting(conn, key.as_str()).await?;
        let _ = crate::paseo_threads::supersede_pending_questions(conn, run_id, "superseded", now)
            .await?;
        // Keep the history, but do not deliver an obsolete owner prompt.
        sqlx::query(
            "UPDATE run_thread_events SET delivered_to_chat = 1
             WHERE run_id = ? AND delivered_to_chat = 0
               AND stage IN ('needs_you', 'interrupted', 'failed')",
        )
        .bind(run_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut payload = resolution.payload();
        payload["previous_stage"] = json!("needs_you");
        payload["previous_summary"] = json!(previous_summary);
        crate::paseo_threads::append_run_thread_event(
            conn,
            &crate::paseo_threads::AppendRunThreadEventRequest {
                run_id: run_id.to_owned(),
                event_id: format!("run:{run_id}:att:{attempt}:{}", resolution.event_kind()),
                attempt,
                kind: resolution.event_kind().to_owned(),
                stage: order_up_core::needs_you::NeedsYouResolution::STAGE.to_owned(),
                summary,
                payload_json: payload.to_string(),
                record_in_history: false,
            },
            now,
        )
        .await?;
        // A worker may still hold a session for this attempt. Revoke it the
        // same way an owner cancel does, and queue its sessions for cleanup.
        sqlx::query(
            "INSERT OR IGNORE INTO pending_coder_cleanup (session, run_id, attempt, provider, model, agent_id)
             SELECT session, run_id, attempt, provider, model, agent_id
             FROM coding_sessions
             WHERE run_id = ? AND attempt = ?",
        )
        .bind(run_id)
        .bind(attempt)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        crate::sandbox_receipts::cancel_run(conn, run_id)
            .await
            .map_err(db_err)?;
        let _ = crate::controller_events::revoke_tokens_for_run(conn, run_id, None, &stamp).await?;
        crate::workflow_proposals::revoke_workflow_proposals_for_run(conn, run_id).await?;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn queue_retry(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        max_attempts: i64,
        max_setup_failures: u32,
        ceiling: AttemptCeiling,
        expected_profile_hash: &str,
        expected_fingerprint: &str,
        now: OffsetDateTime,
    ) -> Result<()> {
        Self::ensure_not_closing(conn, run_id).await?;
        let run = self
            .read
            .run_by_id(conn, run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{run_id}` not found")))?;
        self.ensure_run_admission(conn, &run).await?;
        crate::dream_batches::check_retry(conn, &run).await?;
        if run.retained_review_interruption() {
            return Err(OrderUpError::InvalidInput(
                "Review stopped without a verdict. Check the existing worker and use resume_pr on the retained draft.".into(),
            ));
        }
        if run.feedback_parent.is_some() {
            return Err(OrderUpError::InvalidInput(
                "Each feedback round keeps its own attempt. Inspect the unchanged or superseded PR before starting new work.".to_owned(),
            ));
        }
        if let Some(refusal) = ceiling.refusal(run.attempt) {
            return Err(OrderUpError::InvalidInput(refusal));
        }
        let setup = run.is_setup_attempt();
        let retries = retry_counts(&mut *conn, run_id).await?;
        let allowed = retries.allows(
            run.effective_attempt(),
            setup,
            max_attempts,
            max_setup_failures,
        );
        if setup && !allowed {
            return Err(OrderUpError::InvalidInput(format!(
                "Setup failure limit of {max_setup_failures} reached."
            )));
        }
        if !matches!(run.stage.as_str(), "failed" | "needs_you" | "interrupted") || !allowed {
            return Err(OrderUpError::InvalidInput(format!(
                "Attempts are limited to {max_attempts}. Queue a fresh run after reviewing this one."
            )));
        }
        if run.profile_hash != expected_profile_hash {
            return Err(OrderUpError::InvalidInput(
                "Verification policy changed. Queue a new run.".to_owned(),
            ));
        }
        if run.fingerprint != expected_fingerprint {
            return Err(OrderUpError::InvalidInput(
                "The task changed. Queue it as a new run so its evidence stays separate."
                    .to_owned(),
            ));
        }
        let stamp = format_utc_seconds(now);
        sqlx::query(
            "UPDATE runs
             SET stage = 'queued', attempt = attempt + 1, cancel = 0,
                 head = NULL, tree = NULL, agent_id = NULL,
                 summary = 'Retry queued', updated = ?
             WHERE id = ? AND stage = ?",
        )
        .bind(&stamp)
        .bind(run_id)
        .bind(&run.stage)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        let _ = crate::paseo_threads::supersede_pending_questions(conn, run_id, "superseded", now)
            .await?;
        crate::workflow_proposals::revoke_workflow_proposals_for_run(conn, run_id).await?;
        if setup {
            sqlx::query(
                "INSERT INTO rounds (run_id, attempt, round, kind, started, finished, outcome)
                VALUES (?, ?, ?, 'setup_retry', ?, ?, 'queued')",
            )
            .bind(run_id)
            .bind(run.attempt)
            .bind(retries.setup + 1)
            .bind(&stamp)
            .bind(&stamp)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }
        let next_attempt = run.attempt + 1;
        let retry_summary = if run.summary.trim().is_empty() {
            format!("Retrying as attempt {next_attempt}.")
        } else {
            format!(
                "Retrying as attempt {next_attempt} (previous: {}).",
                run.summary.trim().chars().take(240).collect::<String>()
            )
        };
        crate::paseo_threads::maybe_record_bound_stage_event(
            conn,
            run_id,
            next_attempt,
            "queued",
            &retry_summary,
            Some("retry"),
            now,
        )
        .await?;
        Ok(())
    }

    /// Atomically queue one bounded coder revision round when independent review
    /// returns `verdict = "changes"`. The raw attempt ceiling is checked after
    /// every other precondition and before any write.
    pub async fn queue_review_revision(
        &self,
        conn: &mut SqliteConnection,
        req: &QueueReviewRevisionRequest,
        now: OffsetDateTime,
    ) -> Result<QueueReviewRevisionOutcome> {
        let Some(run) = self.read.run_by_id(conn, &req.run_id).await? else {
            return Ok(QueueReviewRevisionOutcome::Skipped);
        };
        if run.stage != "reviewing"
            || run.attempt != req.from_attempt
            || run.head.as_deref() != Some(req.from_head.as_str())
            || run.is_cancelled()
            || run.feedback_parent.is_some()
            || !run.stage_id.is_empty()
        {
            return Ok(QueueReviewRevisionOutcome::Skipped);
        }
        // A PR resumed for verification alone must return changes to its owner.
        let resumed: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM rounds WHERE run_id = ? AND attempt = ? AND kind = 'pr_resume')",
        ).bind(&req.run_id).bind(req.from_attempt).fetch_one(&mut *conn).await.map_err(db_err)?;
        if resumed {
            return Ok(QueueReviewRevisionOutcome::Skipped);
        }
        let prior_revisions: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM rounds WHERE run_id = ? AND kind = 'review_revision'",
        )
        .bind(&req.run_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if prior_revisions >= req.max_revisions {
            return Ok(QueueReviewRevisionOutcome::Skipped);
        }
        if let Some(cap) = req
            .ceiling
            .cap()
            .filter(|_| !req.ceiling.admits_next(run.attempt))
        {
            return Ok(QueueReviewRevisionOutcome::AttemptCeiling {
                attempt: run.attempt,
                cap,
            });
        }

        let stamp = format_utc_seconds(now);
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, head, started, finished, outcome, detail, reviewer_provider)
             VALUES (?, ?, ?, 'review_revision', ?, ?, ?, 'queued', ?, ?)",
        )
        .bind(&req.run_id)
        .bind(req.from_attempt)
        .bind(prior_revisions + 1)
        .bind(&req.from_head)
        .bind(&stamp)
        .bind(&stamp)
        .bind(&req.detail_json)
        .bind(&req.reviewer_provider)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        let updated = sqlx::query(
            "UPDATE runs
             SET stage = 'queued', attempt = attempt + 1, cancel = 0,
                 head = NULL, tree = NULL, agent_id = NULL,
                 summary = ?, updated = ?
             WHERE id = ? AND stage = 'reviewing' AND attempt = ?",
        )
        .bind(&req.summary)
        .bind(&stamp)
        .bind(&req.run_id)
        .bind(req.from_attempt)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if updated.rows_affected() == 0 {
            return Ok(QueueReviewRevisionOutcome::Skipped);
        }

        let _ =
            crate::paseo_threads::supersede_pending_questions(conn, &req.run_id, "superseded", now)
                .await?;
        crate::paseo_threads::maybe_record_bound_stage_event(
            conn,
            &req.run_id,
            req.from_attempt + 1,
            "queued",
            &req.summary,
            Some("review_changes"),
            now,
        )
        .await?;

        if run.issue_id <= 0 {
            return Ok(QueueReviewRevisionOutcome::Queued);
        }
        let marker = format!(
            "kitchen:{}:{}:review_revision",
            req.run_id, req.from_attempt
        );
        let text = format!(
            "**order up · review revision**\n\n{}\n\n<!-- {marker} -->",
            req.outbox_notice
        );
        sqlx::query("INSERT INTO outbox (issue_id, content) VALUES (?, ?)")
            .bind(run.issue_id)
            .bind(text)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(QueueReviewRevisionOutcome::Queued)
    }

    /// Atomically queue one bounded, strike-free conflict-resolution attempt for a
    /// controller-owned `pr_open` run whose PR hit a direct rebase conflict in The Pass.
    pub async fn queue_land_conflict_recovery(
        &self,
        conn: &mut SqliteConnection,
        req: &QueueLandConflictRecoveryRequest,
        now: OffsetDateTime,
    ) -> Result<QueueLandConflictOutcome> {
        Self::ensure_not_closing(conn, &req.run_id).await?;
        if req.max_recoveries <= 0 {
            return Ok(QueueLandConflictOutcome::Skipped("disabled"));
        }
        let Some(run) = self.read.run_by_id(conn, &req.run_id).await? else {
            return Ok(QueueLandConflictOutcome::Skipped("run_not_found"));
        };
        if run.stage != "pr_open" {
            return Ok(QueueLandConflictOutcome::Skipped("not_pr_open"));
        }
        if run.is_cancelled() {
            return Ok(QueueLandConflictOutcome::Skipped("cancelled"));
        }
        if !run.stage_id.is_empty() || run.feedback_parent.is_some() {
            return Ok(QueueLandConflictOutcome::Skipped("unsupported_run_kind"));
        }
        if run.target_id != req.target_id {
            return Ok(QueueLandConflictOutcome::Skipped("target_mismatch"));
        }
        if run.pr_url.as_deref() != Some(req.pr_url.as_str()) {
            return Ok(QueueLandConflictOutcome::Skipped("pr_url_mismatch"));
        }
        if run.profile_hash != req.profile_hash {
            return Ok(QueueLandConflictOutcome::Skipped("profile_hash_changed"));
        }
        let prior_conflicts: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM rounds WHERE run_id = ? AND kind = 'land_conflict'",
        )
        .bind(&req.run_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if prior_conflicts >= req.max_recoveries {
            return Ok(QueueLandConflictOutcome::Skipped("budget_exhausted"));
        }
        let active_conflicts: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM rounds
             WHERE run_id = ? AND kind = 'land_conflict' AND outcome = 'queued'",
        )
        .bind(&req.run_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if active_conflicts > 0 {
            return Ok(QueueLandConflictOutcome::Skipped("already_recovering"));
        }
        // Strike-free accounting: conflict recovery gets its own attempt headroom above
        // `max_attempts`, bounded strictly by `max_recoveries`.
        if retry_counts(&mut *conn, &req.run_id)
            .await?
            .consumed(run.attempt)
            >= req.max_attempts.saturating_add(req.max_recoveries)
        {
            return Ok(QueueLandConflictOutcome::Skipped("attempt_cap"));
        }
        if !req.ceiling.admits_next(run.attempt) {
            return Ok(QueueLandConflictOutcome::Skipped("attempt_ceiling"));
        }

        let stamp = format_utc_seconds(now);
        let from_attempt = run.attempt;
        let recovery_index = prior_conflicts + 1;
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, head, started, finished, outcome, detail, reviewer_provider)
             VALUES (?, ?, 1, 'land_conflict', ?, ?, NULL, 'queued', ?, NULL)",
        )
        .bind(&req.run_id)
        .bind(from_attempt)
        .bind(&req.from_head)
        .bind(&stamp)
        .bind(&req.detail_json)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        let updated = sqlx::query(
            "UPDATE runs
             SET stage = 'queued', attempt = attempt + 1, cancel = 0,
                 head = NULL, tree = NULL, agent_id = NULL,
                 summary = ?, updated = ?
             WHERE id = ? AND stage = 'pr_open' AND attempt = ?",
        )
        .bind(&req.summary)
        .bind(&stamp)
        .bind(&req.run_id)
        .bind(from_attempt)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if updated.rows_affected() == 0 {
            return Ok(QueueLandConflictOutcome::Skipped("concurrent_change"));
        }

        if run.issue_id > 0 {
            let marker = format!("kitchen:{}:{}:land_conflict", req.run_id, from_attempt);
            let text = format!(
                "**order up · land conflict recovery**\n\n{}\n\n<!-- {marker} -->",
                req.outbox_notice
            );
            sqlx::query("INSERT INTO outbox (issue_id, content) VALUES (?, ?)")
                .bind(run.issue_id)
                .bind(text)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }

        Ok(QueueLandConflictOutcome::Queued {
            from_attempt,
            recovery_index,
        })
    }

    /// Atomically finalize an active `land_conflict` recovery round once the resolved commit
    /// has been verified, independently reviewed, and force-pushed to the existing PR branch.
    pub async fn complete_land_conflict_recovery(
        &self,
        conn: &mut SqliteConnection,
        req: &CompleteLandConflictRecoveryRequest,
        now: OffsetDateTime,
    ) -> Result<bool> {
        let stamp = format_utc_seconds(now);
        let closed = sqlx::query(
            "UPDATE rounds
             SET outcome = 'resolved', finished = ?
             WHERE id = ? AND run_id = ? AND kind = 'land_conflict' AND outcome = 'queued'",
        )
        .bind(&stamp)
        .bind(req.round_id)
        .bind(&req.run_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if closed.rows_affected() == 0 {
            return Ok(false);
        }
        let url_write = PrUrlWrite::begin(conn, &req.run_id).await?;
        let updated = sqlx::query(
            "UPDATE runs
             SET pr_url = ?, published_branch = ?, published_head = ?, updated = ?
             WHERE id = ? AND attempt = ? AND head = ?",
        )
        .bind(&req.pr_url)
        .bind(&req.branch)
        .bind(&req.head)
        .bind(&stamp)
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.head)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if updated.rows_affected() != 0 {
            url_write.finish(conn, self).await?;
        }
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: req.run_id.clone(),
                stage: "pr_open".to_owned(),
                summary: req.summary.clone(),
                stamp: None,
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        Ok(true)
    }

    pub async fn close_land_conflict_round(
        &self,
        conn: &mut SqliteConnection,
        round_id: i64,
        run_id: &str,
        outcome: &str,
        now: OffsetDateTime,
    ) -> Result<()> {
        let stamp = format_utc_seconds(now);
        sqlx::query(
            "UPDATE rounds
             SET outcome = ?, finished = ?
             WHERE id = ? AND run_id = ? AND kind = 'land_conflict' AND outcome = 'queued'",
        )
        .bind(outcome)
        .bind(&stamp)
        .bind(round_id)
        .bind(run_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// True when the run has been linked to a replacement run or superseded.
    pub async fn is_run_superseded(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
    ) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM run_thread_events
                 WHERE run_id = ?1 AND attempt = ?2
                   AND kind IN ('superseded', 'replacement_linked')
            )",
        )
        .bind(run_id)
        .bind(attempt)
        .fetch_one(pool)
        .await
        .map_err(db_err)
    }

    /// Read a persisted pending PR branch-update intent for `(run_id, attempt)`.
    pub async fn pending_pr_branch_update(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
    ) -> Result<Option<PendingPrBranchUpdate>> {
        let key = pending_pr_branch_update_key(run_id, attempt);
        let raw: Option<String> = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?1")
            .bind(&key)
            .fetch_optional(pool)
            .await
            .map_err(db_err)?;
        let Some(raw) = raw else {
            return Ok(None);
        };
        let parsed: PendingPrBranchUpdate = serde_json::from_str(&raw).map_err(|_| {
            OrderUpError::Conflict(
                "Malformed pending PR branch-update state; refusing to proceed.".into(),
            )
        })?;
        Ok(Some(parsed))
    }

    /// List all persisted pending PR branch-update intents (for tick and restart reconciliation).
    pub async fn list_pending_pr_branch_updates(
        &self,
        pool: &sqlx::SqlitePool,
    ) -> Result<Vec<PendingPrBranchUpdate>> {
        let pattern = format!("{PENDING_PR_BRANCH_UPDATE_PREFIX}%");
        let rows: Vec<String> =
            sqlx::query_scalar("SELECT value FROM settings WHERE key LIKE ?1 ORDER BY key ASC")
                .bind(&pattern)
                .fetch_all(pool)
                .await
                .map_err(db_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for raw in rows {
            if let Ok(parsed) = serde_json::from_str::<PendingPrBranchUpdate>(&raw) {
                out.push(parsed);
            }
        }
        Ok(out)
    }

    /// Atomically persist a new pending PR branch-update intent before invoking GitHub.
    /// Rejects duplicate intents for the same `(run_id, attempt)` to block repeat writes.
    pub async fn create_pending_pr_branch_update(
        &self,
        conn: &mut SqliteConnection,
        intent: &PendingPrBranchUpdate,
        _now: OffsetDateTime,
    ) -> Result<()> {
        if pr_mutation_blocked_by_close(
            conn,
            Some(&intent.run_id),
            &intent.repository,
            intent.pr_number,
            &intent.target_id,
            &intent.branch,
        )
        .await?
        {
            return Err(OrderUpError::Conflict(
                "PR close pending reconciliation".into(),
            ));
        }
        let key = pending_pr_branch_update_key(&intent.run_id, intent.attempt);
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM settings WHERE key = ?1)")
                .bind(&key)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
        if exists {
            return Err(OrderUpError::Conflict(
                "A PR branch update is already pending for this run attempt.".into(),
            ));
        }
        let value = serde_json::to_value(intent)
            .map_err(|e| OrderUpError::InvalidInput(format!("Invalid pending intent: {e}")))?;
        self.set_setting(conn, &key, &value).await
    }

    /// Remove a pending PR branch-update intent ONLY after a deterministic non-ambiguous
    /// refusal from GitHub where no write occurred.
    pub async fn clear_pending_pr_branch_update(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
    ) -> Result<()> {
        let key = pending_pr_branch_update_key(run_id, attempt);
        self.delete_setting(conn, &key).await
    }

    /// Mark a pending PR branch update unresolved (e.g. unrelated head movement on GitHub).
    /// Does NOT advance `runs.head`, atomically invalidates prior approvals/authorizations,
    /// keeps the blocking intent persisted, and records an audit event.
    pub async fn mark_pr_branch_update_unresolved(
        &self,
        conn: &mut SqliteConnection,
        req: &MarkPrBranchUpdateUnresolvedRequest,
        now: OffsetDateTime,
    ) -> Result<u64> {
        let mut updated = req.intent.clone();
        updated.status = PendingPrBranchUpdateStatus::UnresolvedUnrelatedHead;
        updated.observed_head = req.observed_head.clone();
        updated.reason = Some(req.reason.clone());
        let key = pending_pr_branch_update_key(&updated.run_id, updated.attempt);
        let value = serde_json::to_value(&updated)
            .map_err(|e| OrderUpError::InvalidInput(format!("Invalid unresolved intent: {e}")))?;
        self.set_setting(conn, &key, &value).await?;

        let approval_pattern = format!("git-approval:{}:{}:%", updated.run_id, updated.attempt);
        let auth_pattern = format!(
            "land-authorization:{}:{}:%",
            updated.run_id, updated.attempt
        );
        let deleted = sqlx::query("DELETE FROM settings WHERE key LIKE ?1 OR key LIKE ?2")
            .bind(&approval_pattern)
            .bind(&auth_pattern)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected();

        let summary = format!(
            "PR #{} branch update unresolved ({}); prior approvals invalidated and repeat writes blocked.",
            updated.pr_number, req.reason
        );
        crate::paseo_threads::append_run_thread_event(
            conn,
            &crate::paseo_threads::AppendRunThreadEventRequest {
                run_id: updated.run_id.clone(),
                attempt: updated.attempt,
                stage: req.stage.clone(),
                event_id: format!(
                    "run:{}:att:{}:update_branch_unresolved:{}:{}",
                    updated.run_id,
                    updated.attempt,
                    updated.previous_head,
                    req.observed_head.as_deref().unwrap_or("unknown")
                ),
                kind: "pr_branch_update_unresolved".into(),
                summary: summary.clone(),
                payload_json: serde_json::json!({
                    "actor_owner": updated.actor_owner,
                    "server_id": updated.server_id,
                    "conversation_agent_id": updated.conversation_agent_id,
                    "submission_id": updated.submission_id,
                    "run_id": updated.run_id,
                    "attempt": updated.attempt,
                    "pr_url": updated.pr_url,
                    "pr_number": updated.pr_number,
                    "branch": updated.branch,
                    "base_branch": updated.base_branch,
                    "previous_head": updated.previous_head,
                    "expected_base_oid": updated.expected_base_oid,
                    "observed_head": req.observed_head,
                    "reason": req.reason,
                    "invalidated_approvals": deleted,
                })
                .to_string(),
                record_in_history: false,
            },
            now,
        )
        .await?;

        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: updated.run_id.clone(),
                stage: req.stage.clone(),
                summary,
                stamp: Some(format_utc_seconds(now)),
                notice: None,
                emit_outbox: false,
            },
            now,
        )
        .await?;

        Ok(deleted)
    }

    /// Atomically record a confirmed GitHub PR branch update on a fresh head:
    /// advances `runs.head` / `runs.published_head`, clears stale `runs.tree`,
    /// updates `runs.base`, invalidates prior `git-approval:*` and
    /// `land-authorization:*` receipts, and records an audit event.
    ///
    /// Preserves `runs.stage` (never promotes drafts or enqueues landing).
    pub async fn record_pr_branch_updated(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordPrBranchUpdatedRequest,
        now: OffsetDateTime,
    ) -> Result<PrBranchUpdatedDbOutcome> {
        let current = self.read.run_by_id(conn, &req.expected.id).await?;
        if current.as_ref() != Some(&req.expected) {
            return Err(OrderUpError::Conflict(
                "Run changed while updating PR branch. Refresh the run.".into(),
            ));
        }
        let stamp = format_utc_seconds(now);
        let short_prev = &req.previous_head[..req.previous_head.len().min(8)];
        let short_new = &req.new_head[..req.new_head.len().min(8)];
        let summary = format!(
            "Updated PR #{} branch `{}` from `{}` ({short_prev} -> {short_new}). Fresh CI and independent review are required; prior approvals invalidated.",
            req.pr_number, req.branch, req.base_branch
        );
        sqlx::query(
            "UPDATE runs
                SET head = ?1,
                    published_head = ?1,
                    tree = NULL,
                    base = ?2,
                    summary = ?3,
                    updated = ?4
              WHERE id = ?5 AND attempt = ?6",
        )
        .bind(&req.new_head)
        .bind(&req.new_base)
        .bind(&summary)
        .bind(&stamp)
        .bind(&req.expected.id)
        .bind(req.expected.attempt)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        let approval_pattern = format!(
            "git-approval:{}:{}:%",
            req.expected.id, req.expected.attempt
        );
        let auth_pattern = format!(
            "land-authorization:{}:{}:%",
            req.expected.id, req.expected.attempt
        );
        let deleted = sqlx::query("DELETE FROM settings WHERE key LIKE ?1 OR key LIKE ?2")
            .bind(&approval_pattern)
            .bind(&auth_pattern)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected();

        let pending_key = pending_pr_branch_update_key(&req.expected.id, req.expected.attempt);
        self.delete_setting(conn, &pending_key).await?;

        crate::paseo_threads::append_run_thread_event(
            conn,
            &crate::paseo_threads::AppendRunThreadEventRequest {
                run_id: req.expected.id.clone(),
                attempt: req.expected.attempt,
                stage: req.expected.stage.clone(),
                event_id: format!(
                    "run:{}:att:{}:update_branch:{}:{}",
                    req.expected.id, req.expected.attempt, req.previous_head, req.new_head
                ),
                kind: "pr_branch_updated".into(),
                summary: summary.clone(),
                payload_json: serde_json::json!({
                    "actor_owner": req.actor_owner,
                    "server_id": req.server_id,
                    "conversation_agent_id": req.conversation_agent_id,
                    "submission_id": req.submission_id,
                    "run_id": req.expected.id,
                    "attempt": req.expected.attempt,
                    "pr_url": req.pr_url,
                    "pr_number": req.pr_number,
                    "branch": req.branch,
                    "base_branch": req.base_branch,
                    "previous_head": req.previous_head,
                    "new_head": req.new_head,
                    "is_draft": req.is_draft,
                    "invalidated_approvals": deleted,
                    "requires_fresh_ci": true,
                    "requires_fresh_review": true,
                })
                .to_string(),
                record_in_history: false,
            },
            now,
        )
        .await?;

        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: req.expected.id.clone(),
                stage: req.expected.stage.clone(),
                summary,
                stamp: Some(stamp),
                notice: None,
                emit_outbox: false,
            },
            now,
        )
        .await?;

        Ok(PrBranchUpdatedDbOutcome {
            invalidated_approvals: deleted,
        })
    }

    /// Audit an accepted (`202 Accepted`) GitHub PR branch update that has not yet
    /// surfaced a confirmed fresh head commit. Does not overwrite `runs.head`.
    pub async fn record_pr_branch_update_pending(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordPrBranchUpdatePendingRequest,
        now: OffsetDateTime,
    ) -> Result<()> {
        let short_head = &req.expected_head[..req.expected_head.len().min(8)];
        let summary = format!(
            "PR #{} branch update accepted by GitHub at {short_head}; awaiting fresh head confirmation ({})",
            req.pr_number, req.reason
        );
        crate::paseo_threads::append_run_thread_event(
            conn,
            &crate::paseo_threads::AppendRunThreadEventRequest {
                run_id: req.expected.id.clone(),
                attempt: req.expected.attempt,
                stage: req.expected.stage.clone(),
                event_id: format!(
                    "run:{}:att:{}:update_branch_pending:{}:{}",
                    req.expected.id, req.expected.attempt, req.expected_head, req.submission_id
                ),
                kind: "pr_branch_update_pending".into(),
                summary: summary.clone(),
                payload_json: serde_json::json!({
                    "actor_owner": req.actor_owner,
                    "server_id": req.server_id,
                    "conversation_agent_id": req.conversation_agent_id,
                    "submission_id": req.submission_id,
                    "run_id": req.expected.id,
                    "attempt": req.expected.attempt,
                    "pr_url": req.pr_url,
                    "pr_number": req.pr_number,
                    "branch": req.branch,
                    "base_branch": req.base_branch,
                    "expected_head": req.expected_head,
                    "reason": req.reason,
                    "confirmed": false,
                })
                .to_string(),
                record_in_history: false,
            },
            now,
        )
        .await?;
        Ok(())
    }

    /// Evaluate whether `expected` is eligible for a bounded explicit `resume_pr`
    /// verification pass on its retained same-head draft.
    ///
    /// Shared by both `resume_pr_verification` (sole-writer RPC) and read-only
    /// `pr-status` action advertising so advertised eligibility never drifts from
    /// actual write preconditions.
    pub async fn evaluate_pr_resume_eligibility_conn(
        &self,
        conn: &mut SqliteConnection,
        expected: &RunRow,
    ) -> Result<PrResumeEligibility> {
        Self::ensure_not_closing(conn, &expected.id).await?;
        let is_pr_review = order_up_core::lessons::run_task_kind(expected.task_spec.as_deref())
            .as_deref()
            == Some(order_up_core::lessons::PR_REVIEW_TASK);
        if expected.stage != "needs_you"
            || expected.pr_url.is_none()
            || is_pr_review
            || expected.is_cancelled()
            || expected.feedback_parent.is_some()
            || !expected.stage_id.is_empty()
            || expected.head.is_none()
            || expected.tree.is_none()
            || expected.base.is_none()
            || expected.published_head.is_some()
        {
            return Err(OrderUpError::InvalidInput(
                "Only a retained draft interrupted before a valid review response or after a verified infrastructure-only reviewer failure can resume verification."
                    .into(),
            ));
        }

        // Match the reactivation guard in record_run_event for both PR actions.
        crate::dream_batches::check_retry(conn, expected).await?;

        // A retained draft is inactive until the resume commits. A sibling
        // can own it solely via its queued task, before writing its own PR URL.
        ensure_revision_unowned(
            conn,
            &expected.target_id,
            expected
                .pr_url
                .as_deref()
                .ok_or_else(|| OrderUpError::InvalidInput("Missing retained PR".into()))?,
            expected.published_branch.as_deref().unwrap_or_default(),
            None,
        )
        .await?;

        let has_quick_and_unresumed: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM rounds WHERE run_id = ?1 AND attempt = ?2
                AND head = ?3 AND kind = 'quick' AND outcome = 'pass')
             AND NOT EXISTS (SELECT 1 FROM rounds WHERE run_id = ?1 AND attempt = ?2
                AND kind IN ('pr_resume', 'review_revision'))",
        )
        .bind(&expected.id)
        .bind(expected.attempt)
        .bind(&expected.head)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_quick_and_unresumed {
            return Err(OrderUpError::Conflict(
                "Missing passing quick check, already reviewed or already resumed.".into(),
            ));
        }

        let review_rows: Vec<(Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT head, outcome, detail FROM rounds
             WHERE run_id = ?1 AND attempt = ?2 AND kind = 'review'
             ORDER BY id ASC",
        )
        .bind(&expected.id)
        .bind(expected.attempt)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        match review_rows.as_slice() {
            [] => {
                if !expected.retained_review_interruption() {
                    return Err(OrderUpError::InvalidInput(
                        "Only a retained draft interrupted before a valid review response or after a verified infrastructure-only reviewer failure can resume verification."
                            .into(),
                    ));
                }
                Ok(PrResumeEligibility::RetainedReviewInterruption)
            }
            [(rev_head, rev_outcome, rev_detail)] => {
                if rev_head.as_deref() != expected.head.as_deref()
                    || rev_outcome.as_deref() != Some("escalate")
                {
                    return Err(OrderUpError::Conflict(
                        "Missing passing quick check, already reviewed or already resumed.".into(),
                    ));
                }
                let Some(detail) = rev_detail.as_deref() else {
                    return Err(OrderUpError::Conflict(
                        "Missing passing quick check, already reviewed or already resumed.".into(),
                    ));
                };
                let Some(proof) =
                    order_up_core::review_recovery::classify_reviewer_infra_escalation(detail)
                else {
                    return Err(OrderUpError::Conflict(
                        "Only a verified infrastructure-only reviewer failure can resume verification on an already-reviewed draft."
                            .into(),
                    ));
                };
                Ok(PrResumeEligibility::VerifiedInfraEscalation(proof))
            }
            _ => Err(OrderUpError::Conflict(
                "Missing passing quick check, already reviewed or already resumed.".into(),
            )),
        }
    }

    pub async fn check_pr_resume_eligibility(
        &self,
        pool: &sqlx::SqlitePool,
        expected: &RunRow,
    ) -> Result<PrResumeEligibility> {
        let mut conn = pool.acquire().await.map_err(db_err)?;
        self.ensure_run_admission(&mut conn, expected).await?;
        self.evaluate_pr_resume_eligibility_conn(&mut conn, expected)
            .await
    }

    /// Recheck the retained candidate without creating a new coding attempt.
    /// The caller inspected GitHub outside the writer. Reject concurrent changes.
    pub async fn resume_pr_verification(
        &self,
        conn: &mut SqliteConnection,
        expected: &RunRow,
        observer: Option<&crate::paseo_threads::ResumeObserver>,
        action: PrResumeAction,
        now: OffsetDateTime,
    ) -> Result<()> {
        self.ensure_run_admission(conn, expected).await?;
        Self::ensure_not_closing(conn, &expected.id).await?;
        let current = self.read.run_by_id(conn, &expected.id).await?;
        if current.as_ref() != Some(expected) {
            return Err(OrderUpError::Conflict(
                "Run changed. Refresh before resuming.".into(),
            ));
        }

        // A failed review response or verified infrastructure-only reviewer
        // checkout escalation is recoverable once. Never clear an owner's
        // decision, a cancellation, a failed check or a substantive review verdict.
        let eligibility = self
            .evaluate_pr_resume_eligibility_conn(conn, expected)
            .await?;
        let resume_detail = match &eligibility {
            PrResumeEligibility::RetainedReviewInterruption => json!({"action": action}),
            PrResumeEligibility::VerifiedInfraEscalation(proof) => json!({
                "action": action,
                "reason": "verified_reviewer_infra_escalation",
                "kind": proof.kind().as_str(),
            }),
        };
        let stamp = format_utc_seconds(now);
        self.record_round(
            conn,
            &RecordRoundRequest {
                run_id: expected.id.clone(),
                attempt: expected.attempt,
                round: 1,
                kind: "pr_resume".into(),
                head: expected.head.clone(),
                started: stamp.clone(),
                finished: Some(stamp),
                outcome: Some("queued".into()),
                detail: Some(resume_detail.to_string()),
                reviewer_provider: None,
            },
        )
        .await?;
        // Invalidate pre-resume intra-run verifier stage receipts so post-resume
        // verification must re-execute instead of replaying pre-resume passes.
        sqlx::query("DELETE FROM verifier_stage_receipts WHERE run_id = ? AND attempt = ?")
            .bind(&expected.id)
            .bind(expected.attempt)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        crate::paseo_threads::record_pr_resume(conn, expected, observer, None, now).await?;
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: expected.id.clone(),
                stage: "verification_queued".into(),
                summary:
                    "Rechecking the retained PR commit and requesting a fresh independent review."
                        .into(),
                stamp: None,
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        Ok(())
    }

    pub async fn check_readonly_review_retry(
        &self,
        pool: &sqlx::SqlitePool,
        expected: &RunRow,
        max_resumes: i64,
    ) -> Result<()> {
        let mut conn = pool.acquire().await.map_err(db_err)?;
        self.readonly_review_retries_used(&mut conn, expected, max_resumes)
            .await
            .map(|_| ())
    }

    async fn readonly_review_retries_used(
        &self,
        conn: &mut SqliteConnection,
        expected: &RunRow,
        max_resumes: i64,
    ) -> Result<i64> {
        self.ensure_run_admission(conn, expected).await?;
        Self::ensure_not_closing(conn, &expected.id).await?;
        let current = self.read.run_by_id(conn, &expected.id).await?;
        if current.as_ref() != Some(expected) {
            return Err(OrderUpError::Conflict(
                "Run changed. Refresh before resuming review.".into(),
            ));
        }
        use order_up_core::{forge::PrRef, lessons::pr_review_inputs};
        let pr = expected
            .pr_url
            .as_deref()
            .and_then(PrRef::parse_github_pr)
            .ok_or_else(|| OrderUpError::InvalidInput("Missing review PR".into()))?;
        let is_pr_review = pr_review_inputs(expected.task_spec.as_deref()).is_some_and(|task| {
            task.pr_number == pr.number()
                && task.pr_url.as_deref().is_none_or(|url| {
                    normalize_pr_url(url) == normalize_pr_url(&pr.canonical_url())
                })
        });
        if !is_pr_review
            || expected.is_cancelled()
            || !matches!(expected.stage.as_str(), "needs_you" | "interrupted")
            || expected.head.is_none()
            || expected.tree.is_none()
            || expected.base.is_none()
        {
            return Err(OrderUpError::InvalidInput(
                "Only an interrupted read-only PR review run can resume review.".into(),
            ));
        }
        let active = self
            .read
            .active_runs_in_stages(
                conn,
                &[
                    "claiming",
                    "queued",
                    "preparing",
                    "review_queued",
                    "reviewing",
                ],
            )
            .await?;
        let active_duplicate = active.iter().any(|other| {
            other.id != expected.id
                && other.target_id == expected.target_id
                && (other.pr_url.as_deref().is_some_and(|url| {
                    normalize_pr_url(url) == normalize_pr_url(&pr.canonical_url())
                }) || pr_review_inputs(other.task_spec.as_deref())
                    .is_some_and(|task| task.pr_number == pr.number()))
        });
        if active_duplicate {
            return Err(OrderUpError::Conflict(
                "An active review already exists for this pull request.".into(),
            ));
        }
        let used_resumes: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM rounds WHERE run_id = ?1 AND attempt = ?2 AND kind = 'pr_review_resume'",
        )
        .bind(&expected.id)
        .bind(expected.attempt)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if used_resumes >= max_resumes.max(1) {
            return Err(OrderUpError::Conflict(format!(
                "Read-only review resume limit reached ({used_resumes}/{max_resumes}). Inspect the session before queuing a new review."
            )));
        }
        Ok(used_resumes)
    }

    /// Recover an interrupted read-only PR review run within `max_resumes` without
    /// mutating PR state, promoting, publishing, or starting a duplicate active review.
    pub async fn resume_readonly_pr_review(
        &self,
        conn: &mut SqliteConnection,
        expected: &RunRow,
        observer: Option<&crate::paseo_threads::ResumeObserver>,
        max_resumes: i64,
        now: OffsetDateTime,
    ) -> Result<()> {
        let used_resumes = self
            .readonly_review_retries_used(conn, expected, max_resumes)
            .await?;
        let stamp = format_utc_seconds(now);
        let round_id = self
            .record_round(
                conn,
                &RecordRoundRequest {
                    run_id: expected.id.clone(),
                    attempt: expected.attempt,
                    round: used_resumes + 1,
                    kind: "pr_review_resume".into(),
                    head: expected.head.clone(),
                    started: stamp.clone(),
                    finished: Some(stamp),
                    outcome: Some("queued".into()),
                    detail: None,
                    reviewer_provider: None,
                },
            )
            .await?;
        crate::paseo_threads::record_pr_resume(conn, expected, observer, Some(round_id), now)
            .await?;
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: expected.id.clone(),
                stage: "review_queued".into(),
                summary: format!(
                    "Resuming interrupted read-only PR review ({}/{}) without changing PR state.",
                    used_resumes + 1,
                    max_resumes.max(1)
                ),
                stamp: None,
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        Ok(())
    }

    pub async fn queue_publish(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        expected_head: &str,
        now: OffsetDateTime,
    ) -> Result<String> {
        let run = self
            .read
            .run_by_id(conn, run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{run_id}` not found")))?;
        if run.feedback_parent.is_some() && run.stage != "publication_attention" {
            return Err(OrderUpError::InvalidInput(
                "Verified feedback repairs update the existing PR automatically.".to_owned(),
            ));
        }
        let predecessor = self.replacement_predecessor(conn, &run).await?;
        let stamp = format_utc_seconds(now);
        if run.stage == "publication_attention" && run.head.as_deref() == Some(expected_head) {
            let changed = sqlx::query(
                "UPDATE runs SET stage = 'publication_retry', summary = ?, updated = ?
                 WHERE id = ? AND stage = 'publication_attention' AND head = ?",
            )
            .bind("Retry requested for the original publication.")
            .bind(&stamp)
            .bind(run_id)
            .bind(expected_head)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected();
            if changed == 0 {
                return Err(OrderUpError::Conflict(
                    "The publication changed. Refresh the run.".to_owned(),
                ));
            }
            return Ok("Publication retry queued for the same commit.".to_owned());
        }
        if run.stage != "ready" || run.head.as_deref() != Some(expected_head) {
            return Err(OrderUpError::InvalidInput(
                "Only the exact reviewed, tested commit can be published".to_owned(),
            ));
        }
        // A manual revision may already have claimed this completed draft.
        if let (Some(url), Some(branch)) = (run.pr_url.as_deref(), run.published_branch.as_deref())
        {
            let mut active = self.read.active_runs_in_stages(conn, ACTIVE_STAGES).await?;
            if let Some(prior) = predecessor {
                active.retain(|other| other.id != prior.id);
            }
            if conflicting_revision_owner(&active, Some(run_id), &run.target_id, url, branch)
                .is_some()
            {
                return Err(OrderUpError::Conflict(
                    "Another active run owns this PR or branch".into(),
                ));
            }
        }
        sqlx::query(
            "UPDATE runs SET stage = 'publish_queued', summary = ?, updated = ? WHERE id = ?",
        )
        .bind("Draft pull request requested by owner")
        .bind(&stamp)
        .bind(run_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok("Draft pull request queued for the tested commit.".to_owned())
    }

    /// Reconcile interrupted executing runs at controller startup.
    pub async fn recover_interrupted_runs(
        &self,
        conn: &mut SqliteConnection,
        target_profiles: &BTreeMap<String, (String, String, String)>, // target_id -> (repo, branch, digest)
        now: OffsetDateTime,
    ) -> Result<RecoveryOutcome> {
        let mut outcome = RecoveryOutcome::default();
        let rows = sqlx::query(
            "SELECT id, issue_id, identifier, title, instructions, fingerprint, stage, attempt,
                    created, updated, head, tree, agent_id, summary, pr_url, cancel, base,
                    target_id, profile_hash, stage_id, stage_hash, stage_spec, task_spec,
                    feedback_parent, published_head, published_branch, order_id
             FROM runs
             WHERE stage IN ('claiming','preparing','coding','packaging','checking','reviewing','publishing')
             ORDER BY created, rowid",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        for row in rows {
            let run = try_run_from_row(&row)?;
            if run.feedback_parent.is_some() && run.stage == "publishing" {
                self.record_run_event(
                    conn,
                    &RecordRunEventRequest {
                        run_id: run.id.clone(),
                        stage: "publication_attention".to_owned(),
                        summary: "Reconciling the original signed PR repair after restart."
                            .to_owned(),
                        stamp: None,
                        notice: None,
                        emit_outbox: true,
                    },
                    now,
                )
                .await?;
                outcome.moved_to_publication_attention.push(run.id);
                continue;
            }
            if run.stage == "publishing"
                && run.head.is_some()
                && run.tree.is_some()
                && run.base.is_some()
            {
                if let Some((repo, branch, digest)) = target_profiles.get(&run.target_id) {
                    if digest == &run.profile_hash {
                        let pub_branch = run.published_branch.clone().unwrap_or_else(|| {
                            format!(
                                "kitchen/{}-{}",
                                run.identifier.to_ascii_lowercase(),
                                &run.id[..run.id.len().min(8)]
                            )
                        });
                        sqlx::query(
                            "INSERT OR IGNORE INTO publication_claims (run_id, repository, base_ref, branch, head)
                             VALUES (?, ?, ?, ?, ?)",
                        )
                        .bind(&run.id)
                        .bind(repo)
                        .bind(branch)
                        .bind(&pub_branch)
                        .bind(run.head.as_deref().unwrap_or_default())
                        .execute(&mut *conn)
                        .await
                        .map_err(db_err)?;
                    }
                }
                self.record_run_event(
                    conn,
                    &RecordRunEventRequest {
                        run_id: run.id.clone(),
                        stage: "publication_attention".to_owned(),
                        summary: "The controller restarted during publication. Checking GitHub for the original PR. If the write failed, retry publication for this commit.".to_owned(),
                        stamp: None,
                        notice: None,
                        emit_outbox: true,
                    },
                    now,
                )
                .await?;
                outcome.moved_to_publication_attention.push(run.id);
                continue;
            }
            if run.stage == "reviewing" {
                let has_handle: bool = sqlx::query_scalar(
                    "SELECT EXISTS(
                        SELECT 1 FROM review_handles h
                        JOIN rounds r ON r.id = h.round_id
                        WHERE r.run_id = ? AND r.attempt = ? AND r.head = ?
                    )",
                )
                .bind(&run.id)
                .bind(run.attempt)
                .bind(&run.head)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
                if has_handle {
                    let next_stage = if run.is_cancelled() {
                        "cancelled"
                    } else {
                        "review_queued"
                    };
                    self.record_run_event(
                        conn,
                        &RecordRunEventRequest {
                            run_id: run.id.clone(),
                            stage: next_stage.to_owned(),
                            summary: "Controller restarted during independent review. The saved assignment and verification evidence will be checked again.".to_owned(),
                            stamp: None,
                            notice: None,
                            emit_outbox: true,
                        },
                        now,
                    )
                    .await?;
                    outcome.moved_to_review_queued.push(run.id);
                    continue;
                }
            }
            if run.stage == "checking" {
                let last_identity: Option<String> = sqlx::query_scalar(
                    "SELECT identity FROM verifier_executions
                     WHERE run_id = ? AND attempt = ?
                     ORDER BY generation DESC LIMIT 1",
                )
                .bind(&run.id)
                .bind(run.attempt)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
                if last_identity.as_deref() == Some(verifier_identity(&run).as_str()) {
                    let (next_stage, msg) = if run.is_cancelled() {
                        (
                            "cancelled",
                            "Verification stopped before producing a result.",
                        )
                    } else {
                        (
                            "verification_queued",
                            "Controller restarted during verification. The next execution repeats the entire verification step in a fresh checkout.",
                        )
                    };
                    self.record_run_event(
                        conn,
                        &RecordRunEventRequest {
                            run_id: run.id.clone(),
                            stage: next_stage.to_owned(),
                            summary: msg.to_owned(),
                            stamp: None,
                            notice: None,
                            emit_outbox: true,
                        },
                        now,
                    )
                    .await?;
                    outcome.moved_to_verification_queued.push(run.id);
                    continue;
                }
            }
            if run.stage == "preparing" {
                let has_session: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM coding_sessions WHERE run_id = ? AND attempt = ?)",
                )
                .bind(&run.id)
                .bind(run.attempt)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
                if has_session {
                    let next_stage = if run.is_cancelled() {
                        "cancelled"
                    } else {
                        "queued"
                    };
                    self.record_run_event(
                        conn,
                        &RecordRunEventRequest {
                            run_id: run.id.clone(),
                            stage: next_stage.to_owned(),
                            summary: "Controller restarted during coding launch. Checking Paseo for the original worker session before launching again.".to_owned(),
                            stamp: None,
                            notice: None,
                            emit_outbox: false,
                        },
                        now,
                    )
                    .await?;
                    outcome.moved_to_queued_adoption.push(run.id);
                    continue;
                }
            }
            if run.stage == "coding" {
                let has_session: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM coding_sessions WHERE run_id = ? AND attempt = ?)",
                )
                .bind(&run.id)
                .bind(run.attempt)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
                if has_session {
                    outcome.kept_coding_reattach.push(run.id);
                    continue;
                }
            }

            self.record_run_event(
                conn,
                &RecordRunEventRequest {
                    run_id: run.id.clone(),
                    stage: "interrupted".to_owned(),
                    summary:
                        "Controller restarted during work. Review the retained log before retrying."
                            .to_owned(),
                    stamp: None,
                    notice: None,
                    emit_outbox: true,
                },
                now,
            )
            .await?;
            outcome.interrupted_run_ids.push(run.id);
        }
        Ok(outcome)
    }

    /// Settle owner-requested cancellations and expired coding sessions (`pipeline.py::settle_stops`).
    pub async fn settle_stops(
        &self,
        conn: &mut SqliteConnection,
        owned_run_ids: &HashSet<String>,
        now: OffsetDateTime,
    ) -> Result<bool> {
        let now_unix = now.unix_timestamp() as f64;
        let rows = sqlx::query(
            "SELECT id, issue_id, identifier, title, instructions, fingerprint, stage, attempt,
                    created, updated, head, tree, agent_id, summary, pr_url, cancel, base,
                    target_id, profile_hash, stage_id, stage_hash, stage_spec, task_spec,
                    feedback_parent, published_head, published_branch, order_id
             FROM runs
             WHERE stage IN ('queued','ready','publish_queued','publication_attention','publication_retry','publishing','coding','verification_queued','review_queued')
                OR (stage = 'checking' AND cancel = 1)
             ORDER BY created, rowid",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut coder_stopped = false;
        for row in rows {
            let run = try_run_from_row(&row)?;
            if owned_run_ids.contains(&run.id)
                || matches!(
                    run.stage.as_str(),
                    "publishing" | "publication_attention" | "publication_retry"
                )
            {
                continue;
            }
            if run.is_cancelled() {
                self.record_run_event(
                    conn,
                    &RecordRunEventRequest {
                        run_id: run.id.clone(),
                        stage: "cancelled".to_owned(),
                        summary: "Stopped by the owner before the next stage.".to_owned(),
                        stamp: None,
                        notice: None,
                        emit_outbox: true,
                    },
                    now,
                )
                .await?;
                coder_stopped |= run.stage == "coding";
            } else if run.stage == "coding" {
                let deadline: Option<f64> = sqlx::query_scalar(
                    "SELECT deadline FROM coding_sessions WHERE run_id = ? AND attempt = ?",
                )
                .bind(&run.id)
                .bind(run.attempt)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
                if deadline.is_none_or(|d| now_unix >= d) {
                    self.record_run_event(
                        conn,
                        &RecordRunEventRequest {
                            run_id: run.id.clone(),
                            stage: "needs_you".to_owned(),
                            summary: "The coding session is missing or its deadline expired. Review the retained run.".to_owned(),
                            stamp: None,
                            notice: None,
                            emit_outbox: true,
                        },
                        now,
                    )
                    .await?;
                    coder_stopped = true;
                }
            }
        }
        Ok(coder_stopped)
    }

    // --- Durable Outbox & Publication Claim SQL operations ---

    pub async fn enqueue_outbox(
        &self,
        conn: &mut SqliteConnection,
        req: &EnqueueOutboxRequest,
    ) -> Result<()> {
        let already: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM outbox WHERE issue_id = ? AND content = ?)",
        )
        .bind(req.issue_id)
        .bind(&req.content)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !already {
            sqlx::query("INSERT INTO outbox (issue_id, content) VALUES (?, ?)")
                .bind(req.issue_id)
                .bind(&req.content)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        Ok(())
    }

    pub async fn mark_outbox_sent(
        &self,
        conn: &mut SqliteConnection,
        outbox_id: i64,
    ) -> Result<()> {
        sqlx::query("UPDATE outbox SET sent = 1 WHERE id = ?")
            .bind(outbox_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// A missing (including cancelled) predecessor is not evidence that a
    /// replacement is free to publish. Check the audited ID even on claim replay.
    async fn replacement_predecessor(
        &self,
        conn: &mut SqliteConnection,
        run: &RunRow,
    ) -> Result<Option<ReplacementPredecessor>> {
        let Some(audit) = prior_ready_draft(run.task_spec.as_deref()) else {
            return Ok(None);
        };
        let changed = || OrderUpError::Conflict("Draft replacement predecessor changed".into());
        let (pr, branch) = revision_identity(run.task_spec.as_deref())?.ok_or_else(changed)?;
        let url = pr.canonical_url();
        let prior = self
            .read
            .run_by_id(conn, &audit.prior_run_id)
            .await?
            .ok_or_else(changed)?;
        if run.feedback_parent.is_some()
            || run.is_cancelled()
            || run.published_branch.as_deref() != Some(branch.as_str())
            || run
                .pr_url
                .as_deref()
                .is_some_and(|u| normalize_pr_url(u) != normalize_pr_url(&url))
            || prior.stage != "ready"
            || !matches_published_pr(&prior, &run.target_id, &url, &branch, &audit.prior_head)
        {
            return Err(changed());
        }
        Ok(Some(ReplacementPredecessor {
            id: prior.id,
            pr,
            branch,
        }))
    }

    pub(crate) async fn ensure_publication_admission(
        &self,
        conn: &mut SqliteConnection,
        run: &RunRow,
        repository: &str,
        branch: &str,
    ) -> Result<()> {
        if let Some(prior) = self.replacement_predecessor(conn, run).await? {
            if prior.branch != branch
                || !prior
                    .pr
                    .repo()
                    .path()
                    .as_str()
                    .eq_ignore_ascii_case(repository)
            {
                return Err(OrderUpError::Conflict(
                    "Draft publication destination changed".into(),
                ));
            }
        }
        self.ensure_branch_admission(&run.target_id, Some(branch))?;
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pending_pr_closes
              WHERE run_id=? OR (branch=? AND (target_id=? OR repository=?)))",
        )
        .bind(&run.id)
        .bind(branch)
        .bind(&run.target_id)
        .bind(repository)
        .fetch_one(conn)
        .await
        .map_err(db_err)?;
        if blocked {
            return Err(OrderUpError::Conflict(
                "PR close pending reconciliation".into(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn validate_publication_claim(
        &self,
        conn: &mut SqliteConnection,
        req: &ClaimPublicationRequest,
    ) -> Result<()> {
        let run = self
            .read
            .run_by_id(conn, &req.run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))?;
        // The journal checks the original payload, but a live claim
        // can change or disappear after that receipt was written.
        let matches: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM publication_claims
             WHERE run_id = ? AND head = ? AND repository = ? COLLATE NOCASE
               AND branch = ? AND base_ref = ?)",
        )
        .bind(&req.run_id)
        .bind(&req.head)
        .bind(&req.repository)
        .bind(&req.branch)
        .bind(&req.base_ref)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !matches {
            return Err(OrderUpError::Conflict("Publication claim changed".into()));
        }
        self.ensure_publication_admission(conn, &run, &req.repository, &req.branch)
            .await
    }

    pub async fn claim_publication(
        &self,
        conn: &mut SqliteConnection,
        req: &ClaimPublicationRequest,
        now: OffsetDateTime,
    ) -> Result<()> {
        let run = self
            .read
            .run_by_id(conn, &req.run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))?;
        self.ensure_publication_admission(conn, &run, &req.repository, &req.branch)
            .await?;
        if run.is_cancelled() {
            if run.stage == "publishing" {
                return Err(OrderUpError::Conflict(
                    "Inspect the interrupted publication on GitHub before resuming it.".to_owned(),
                ));
            }
            return Err(OrderUpError::InvalidInput(
                "Run stopped by the owner".to_owned(),
            ));
        }
        if !matches!(
            run.stage.as_str(),
            "publish_queued" | "publication_retry" | "publishing"
        ) {
            return Err(OrderUpError::Conflict(
                "This publication request is no longer current".to_owned(),
            ));
        }
        sqlx::query(
            "INSERT OR IGNORE INTO publication_claims (run_id, repository, base_ref, branch, head)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&req.run_id)
        .bind(&req.repository)
        .bind(&req.base_ref)
        .bind(&req.branch)
        .bind(&req.head)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "UPDATE runs SET published_branch = ? WHERE id = ? AND published_branch IS NULL",
        )
        .bind(&req.branch)
        .bind(&req.run_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        if run.stage != "publishing" {
            self.record_run_event(
                conn,
                &RecordRunEventRequest {
                    run_id: req.run_id.clone(),
                    stage: "publishing".to_owned(),
                    summary: "Publishing the verified commit as a draft pull request.".to_owned(),
                    stamp: None,
                    notice: None,
                    emit_outbox: true,
                },
                now,
            )
            .await?;
        }
        Ok(())
    }

    /// Transitions a run in `publication_retry` back to `publishing` once its
    /// durable `publication_claims` row is confirmed. Idempotent if already in
    /// `publishing`.
    pub async fn resume_publishing(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        head: &str,
        now: OffsetDateTime,
    ) -> Result<()> {
        let claim = sqlx::query_as::<_, (String, String, String)>(
            "SELECT head, repository, branch FROM publication_claims WHERE run_id = ?",
        )
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some((claim_head, repository, branch)) = claim else {
            return Err(OrderUpError::Conflict(
                "No active publication claim for this run".to_owned(),
            ));
        };
        if claim_head != head {
            return Err(OrderUpError::Conflict(
                "Publication claim head differs from the candidate commit".to_owned(),
            ));
        }
        let run = self
            .read
            .run_by_id(conn, run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{run_id}` not found")))?;
        self.ensure_publication_admission(conn, &run, &repository, &branch)
            .await?;
        if run.is_cancelled() {
            return Err(OrderUpError::Conflict(
                "Inspect the interrupted publication on GitHub before resuming it.".to_owned(),
            ));
        }
        if run.stage == "publishing" {
            return Ok(());
        }
        if run.stage != "publication_retry" {
            return Err(OrderUpError::Conflict(
                "This publication request is no longer current".to_owned(),
            ));
        }
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: run_id.to_owned(),
                stage: "publishing".to_owned(),
                summary: "Publishing the verified commit as a draft pull request.".to_owned(),
                stamp: None,
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        Ok(())
    }

    /// Release only the ready publication named at manual intake. Keep its history
    /// and the replacement's audit link, but leave a single open PR observer.
    /// This runs inside the same writer transaction as the pr_open transition.
    async fn retire_replaced_draft(
        &self,
        conn: &mut SqliteConnection,
        run: &RunRow,
        url: &str,
        prior: ReplacementPredecessor,
        now: OffsetDateTime,
    ) -> Result<()> {
        let changed = || OrderUpError::Conflict("Draft replacement publication changed".into());
        let ReplacementPredecessor { id, pr, branch } = prior;
        let head = run.head.as_deref().ok_or_else(changed)?;
        if !matches!(run.stage.as_str(), "publishing" | "publication_retry")
            || normalize_pr_url(url) != normalize_pr_url(&pr.canonical_url())
            || !order_up_core::is_valid_git_sha1(head)
            || head.bytes().all(|b| b == b'0')
        {
            return Err(changed());
        }
        let claimed: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM publication_claims WHERE run_id = ?
               AND head = ? AND branch = ? AND repository = ? COLLATE NOCASE)",
        )
        .bind(&run.id)
        .bind(head)
        .bind(&branch)
        .bind(pr.repo().path().as_str())
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !claimed {
            return Err(changed());
        }
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: id,
                stage: "done".into(),
                summary: format!("Draft updated by revision {} at `{head}`.", run.id),
                stamp: None,
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        Ok(())
    }

    pub async fn complete_publication(
        &self,
        conn: &mut SqliteConnection,
        req: &CompletePublicationRequest,
        now: OffsetDateTime,
    ) -> Result<()> {
        // A delayed durable completion can target a run already in pr_open.
        // Guard before changing its URL even if the stage would not change.
        self.ensure_pr_admission(Some(&req.pr_url))?;
        Self::ensure_not_closing(conn, &req.run_id).await?;
        // Validate run existence before mutating `runs` or `publication_claims`.
        let run = self
            .read
            .run_by_id(conn, &req.run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))?;
        if let Some(prior) = self.replacement_predecessor(conn, &run).await? {
            self.retire_replaced_draft(conn, &run, &req.pr_url, prior, now)
                .await?;
        }
        let url_write = PrUrlWrite::begin(conn, &req.run_id).await?;
        let updated = sqlx::query("UPDATE runs SET pr_url = ? WHERE id = ?")
            .bind(&req.pr_url)
            .bind(&req.run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        if updated.rows_affected() != 0 {
            url_write.finish(conn, self).await?;
        }
        sqlx::query("DELETE FROM publication_claims WHERE run_id = ?")
            .bind(&req.run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: req.run_id.clone(),
                stage: "pr_open".to_owned(),
                summary: req.summary.clone(),
                stamp: None,
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        Ok(())
    }

    pub async fn abandon_publication(
        &self,
        conn: &mut SqliteConnection,
        req: &AbandonPublicationRequest,
        now: OffsetDateTime,
    ) -> Result<()> {
        let reason = req.reason.trim();
        if reason.len() < 8 || reason.len() > 500 {
            return Err(OrderUpError::InvalidInput(
                "Record how the operator confirmed the original write is no longer pending"
                    .to_owned(),
            ));
        }
        let claim = sqlx::query(
            "SELECT repository, base_ref, branch, head FROM publication_claims WHERE run_id = ?",
        )
        .bind(&req.run_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
        .ok_or_else(|| {
            OrderUpError::InvalidInput(
                "Select the uncertain publication and its exact verified commit".to_owned(),
            )
        })?;
        let claim_head: String = claim.get("head");
        let run = self
            .read
            .run_by_id(conn, &req.run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))?;
        if claim_head != req.head || run.stage != "publication_attention" {
            return Err(OrderUpError::InvalidInput(
                "Select the uncertain publication and its exact verified commit".to_owned(),
            ));
        }
        let stamp = format_utc_seconds(now);
        sqlx::query(
            "INSERT INTO abandoned_publications (run_id, repository, base_ref, branch, head, recorded, reason)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&req.run_id)
        .bind(claim.get::<String, _>("repository"))
        .bind(claim.get::<String, _>("base_ref"))
        .bind(claim.get::<String, _>("branch"))
        .bind(&req.head)
        .bind(&stamp)
        .bind(reason)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        sqlx::query("DELETE FROM publication_claims WHERE run_id = ?")
            .bind(&req.run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: req.run_id.clone(),
                stage: "cancelled".to_owned(),
                summary: format!(
                    "Operator confirmed that the draft write was abandoned. The controller will watch for a late PR. {reason}"
                ),
                stamp: None,
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        Ok(())
    }

    pub async fn delete_publication_claim(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
    ) -> Result<()> {
        sqlx::query("DELETE FROM publication_claims WHERE run_id = ?")
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_terminal_pr(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordTerminalPrRequest,
        now: OffsetDateTime,
    ) -> Result<bool> {
        // Generic watcher and scorer observations cannot settle an owner
        // close. Only settle_owner_close removes the hold in its transaction.
        let held: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pending_pr_closes WHERE run_id=?)")
                .bind(&req.run_id)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
        if held {
            return Ok(false);
        }
        let url_write = PrUrlWrite::begin(conn, &req.run_id).await?;
        let accepted = sqlx::query(
            "UPDATE runs SET pr_url = ?
             WHERE id = ? AND attempt = ? AND stage = ? AND pr_url IS ?",
        )
        .bind(&req.pr_url)
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.expected_stage)
        .bind(&req.expected_pr_url)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
        .rows_affected();

        if accepted == 0 {
            return Ok(false);
        }
        url_write.finish(conn, self).await?;

        for sql in [
            "DELETE FROM pr_ci_observations WHERE run_id = ? AND attempt = ?",
            "DELETE FROM pr_flake_checks WHERE run_id = ? AND attempt = ?",
            "DELETE FROM pr_owner_feedback WHERE run_id = ? AND attempt = ?",
        ] {
            sqlx::query(sql)
                .bind(&req.run_id)
                .bind(req.attempt)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        sqlx::query(
            "INSERT OR IGNORE INTO published_pr_times (run_id, attempt, created_at) VALUES (?, ?, ?)",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.opened_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "INSERT OR IGNORE INTO run_transitions (run_id, attempt, stage, stamp) VALUES (?, ?, 'pr_open', ?)",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.opened_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        sqlx::query("DELETE FROM publication_claims WHERE run_id = ?")
            .bind(&req.run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;

        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: req.run_id.clone(),
                stage: req.terminal_stage.clone(),
                summary: format!("Pull request {}: {}", req.terminal_stage, req.pr_url),
                stamp: Some(req.finished_at.clone()),
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        if req.terminal_stage == "merged"
            && self
                .verified_delivery(
                    conn,
                    &req.run_id,
                    &req.expected_stage,
                    req.merged_head.as_deref(),
                )
                .await?
        {
            self.mark_run_consolidated_lessons_on_merge(
                conn,
                &req.run_id,
                Some(req.finished_at.as_str()),
                now,
            )
            .await?;
        }
        Ok(true)
    }

    pub async fn mark_abandoned_checked(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        checked_unix: f64,
    ) -> Result<()> {
        sqlx::query("UPDATE abandoned_publications SET checked = ? WHERE run_id = ?")
            .bind(checked_unix)
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub async fn run_stage(&self, conn: &mut SqliteConnection, run_id: &str) -> Result<String> {
        sqlx::query_scalar("SELECT stage FROM runs WHERE id = ?")
            .bind(run_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)
    }

    /// Whether a merged head is one that Order Up verified: the candidate of a
    /// run at or past publication, or a head the Land Queue verified and merged.
    pub async fn verified_delivery(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        stage: &str,
        merged_head: Option<&str>,
    ) -> Result<bool> {
        let Some(merged_head) = merged_head.filter(|head| !head.is_empty()) else {
            return Ok(false);
        };
        let candidate: Option<String> = sqlx::query_scalar("SELECT head FROM runs WHERE id = ?")
            .bind(run_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?
            .flatten();
        let published = matches!(
            stage,
            "ready"
                | "publish_queued"
                | "publishing"
                | "publication_retry"
                | "publication_attention"
                | "pr_open"
        );
        if published && candidate.as_deref() == Some(merged_head) {
            return Ok(true);
        }
        let landed: Option<String> = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
            .bind(verified_landing_head_key(run_id))
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(landed
            .and_then(|raw| serde_json::from_str::<String>(&raw).ok())
            .is_some_and(|head| head == merged_head))
    }

    /// Stop a coding attempt for the owner, finishing its worker session in the
    /// same transaction. Returns `false`, writing nothing, when the run was
    /// cancelled or has moved past this attempt's coding stage.
    pub async fn stop_coding_for_owner(
        &self,
        conn: &mut SqliteConnection,
        attempt: i64,
        agent_id: &str,
        event: &RecordRunEventRequest,
        now: OffsetDateTime,
    ) -> Result<bool> {
        let active: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM runs WHERE id = ? AND attempt = ? AND stage = 'coding' AND cancel = 0",
        )
        .bind(&event.run_id)
        .bind(attempt)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        if active.is_none() {
            return Ok(false);
        }
        crate::paseo_threads::update_worker_session_by_agent(
            conn,
            &event.run_id,
            attempt,
            "implement",
            agent_id,
            "failed",
            event.notice.as_deref(),
            now,
        )
        .await?;
        self.record_run_event(conn, event, now).await?;
        Ok(true)
    }

    pub async fn record_late_abandoned_pr(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        url: &str,
        state_lower: &str,
        now: OffsetDateTime,
    ) -> Result<()> {
        let run = self
            .read
            .run_by_id(conn, run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{run_id}` not found")))?;
        let stamp = format_utc_seconds(now);
        sqlx::query("UPDATE abandoned_publications SET late_url = ? WHERE run_id = ?")
            .bind(url)
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        let url_write = PrUrlWrite::begin(conn, run_id).await?;
        let updated = sqlx::query("UPDATE runs SET pr_url = ?, updated = ? WHERE id = ?")
            .bind(url)
            .bind(&stamp)
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        if updated.rows_affected() != 0 {
            url_write.finish(conn, self).await?;
        }
        let content = format!(
            "A previously abandoned draft appeared on GitHub ({state_lower}): {url}\n\n<!-- kitchen:{}:{}:late-publication -->",
            run.id, run.attempt
        );
        sqlx::query("INSERT INTO outbox (issue_id, content) VALUES (?, ?)")
            .bind(run.issue_id)
            .bind(content)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        if state_lower.eq_ignore_ascii_case("merged") {
            let lesson_ids =
                order_up_core::lessons::skill_consolidate_lesson_ids(run.task_spec.as_deref());
            if !lesson_ids.is_empty() {
                self.mark_work_lessons_consolidated(conn, &lesson_ids, Some(stamp.as_str()), now)
                    .await?;
            }
        }
        Ok(())
    }

    // --- Sessions, Rounds, Verifier Executions, Slots ---

    pub async fn record_coding_session(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordCodingSessionRequest,
    ) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO coding_sessions
             (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, agent_id, coder_family)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.session)
        .bind(&req.base)
        .bind(&req.bundle)
        .bind(&req.provider)
        .bind(&req.model)
        .bind(&req.preferences_json)
        .bind(req.deadline_unix)
        .bind(&req.agent_id)
        .bind(&req.coder_family)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn update_coding_session_agent(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
        agent_id: &str,
    ) -> Result<()> {
        sqlx::query("UPDATE coding_sessions SET agent_id = ? WHERE run_id = ? AND attempt = ?")
            .bind(agent_id)
            .bind(run_id)
            .bind(attempt)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        sqlx::query("UPDATE runs SET agent_id = ? WHERE id = ?")
            .bind(agent_id)
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_start(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        now: OffsetDateTime,
    ) -> Result<()> {
        let stamp = format_utc_seconds(now);
        sqlx::query("INSERT INTO starts (run_id, started) VALUES (?, ?)")
            .bind(run_id)
            .bind(&stamp)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_round(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordRoundRequest,
    ) -> Result<i64> {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO rounds (run_id, attempt, round, kind, head, started, finished, outcome, detail, reviewer_provider)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             RETURNING id",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(req.round)
        .bind(&req.kind)
        .bind(&req.head)
        .bind(&req.started)
        .bind(&req.finished)
        .bind(&req.outcome)
        .bind(&req.detail)
        .bind(&req.reviewer_provider)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(id)
    }

    /// Atomically enforce `max_calls` for `kind = 'advisor'` rounds on `run_id` inside the
    /// sole-writer transaction before reserving a new in-progress advisor round.
    pub async fn reserve_advisor_round(
        &self,
        conn: &mut SqliteConnection,
        req: &ReserveAdvisorRoundRequest,
    ) -> Result<ReserveAdvisorRoundOutcome> {
        let used: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM rounds
             WHERE run_id = ? AND kind = 'advisor' AND COALESCE(outcome, '') != 'error'",
        )
        .bind(&req.run_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        let used_usize = usize::try_from(used).unwrap_or(0);
        if used_usize >= usize::from(req.max_calls) {
            return Ok(ReserveAdvisorRoundOutcome::BudgetExhausted {
                calls_used: used_usize,
                max_calls: req.max_calls,
            });
        }
        let next_round: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(round), 0) + 1 FROM rounds WHERE run_id = ? AND kind = 'advisor'",
        )
        .bind(&req.run_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO rounds (run_id, attempt, round, kind, head, started, finished, outcome, detail, reviewer_provider)
             VALUES (?, ?, ?, 'advisor', ?, ?, NULL, 'in_progress', ?, ?)
             RETURNING id",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(next_round)
        .bind(&req.head)
        .bind(&req.started)
        .bind(&req.detail)
        .bind(&req.reviewer_provider)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(ReserveAdvisorRoundOutcome::Reserved {
            id,
            round: next_round,
            calls_used: used_usize + 1,
        })
    }

    pub async fn complete_round(
        &self,
        conn: &mut SqliteConnection,
        round_id: i64,
        finished: &str,
        outcome: &str,
        detail: Option<&str>,
    ) -> Result<()> {
        sqlx::query("UPDATE rounds SET finished = ?, outcome = ?, detail = ? WHERE id = ?")
            .bind(finished)
            .bind(outcome)
            .bind(detail)
            .bind(round_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// Reconcile any orphaned `in_progress` advisor rounds left behind by an abrupt
    /// controller crash so they stop consuming advisor call budget on restart.
    pub async fn fail_in_progress_advisor_rounds(
        &self,
        conn: &mut SqliteConnection,
        finished: &str,
        reason: &str,
    ) -> Result<u64> {
        let detail = serde_json::json!({ "error": reason }).to_string();
        let res = sqlx::query(
            "UPDATE rounds SET finished = ?, outcome = 'error', detail = COALESCE(detail, ?)
             WHERE kind = 'advisor' AND outcome = 'in_progress'",
        )
        .bind(finished)
        .bind(detail)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn record_verifier_execution(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordVerifierExecutionRequest,
    ) -> Result<()> {
        // A generation that already has a terminal verifier result keeps the
        // identity and inputs it was verified with.
        sqlx::query(
            "INSERT INTO verifier_executions (run_id, attempt, generation, identity, inputs)
             VALUES (?, ?, ?, ?, ?)
             ON CONFLICT(run_id, attempt, generation) DO UPDATE SET
                 identity = excluded.identity,
                 inputs = excluded.inputs
             WHERE NOT EXISTS (
                 SELECT 1 FROM verifier_results r
                 WHERE r.run_id = verifier_executions.run_id
                   AND r.attempt = verifier_executions.attempt
                   AND r.generation = verifier_executions.generation
                   AND json_valid(r.result)
                   AND COALESCE(json_extract(r.result, '$.phase'), '') NOT IN ('', 'quick')
             )",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(req.generation)
        .bind(&req.identity)
        .bind(&req.inputs_json)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_verifier_result(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
        generation: i64,
        result_json: &str,
    ) -> Result<()> {
        // Every phase after `quick` is terminal for its generation: a later
        // `quick` (or unparseable) update never replaces a terminal verdict.
        sqlx::query(
            "INSERT INTO verifier_results (run_id, attempt, generation, result)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(run_id, attempt, generation) DO UPDATE SET result = excluded.result
             WHERE NOT (
                 json_valid(verifier_results.result)
                 AND COALESCE(json_extract(verifier_results.result, '$.phase'), '') NOT IN ('', 'quick')
                 AND (NOT json_valid(excluded.result)
                      OR COALESCE(json_extract(excluded.result, '$.phase'), '') IN ('', 'quick'))
             )",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(generation)
        .bind(result_json)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_first_quick_result(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
        now: OffsetDateTime,
    ) -> Result<()> {
        let stamp = format_utc_seconds(now);
        sqlx::query(
            "INSERT OR IGNORE INTO first_quick_results (run_id, attempt, finished) VALUES (?, ?, ?)",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// Check ownership in the same writer transaction as the transition.
    /// A delayed result must never settle a newer attempt or undo a stop.
    pub(crate) async fn current_verification(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
        identity: &str,
        stage: &str,
        now: OffsetDateTime,
    ) -> Result<Option<RunRow>> {
        let Some(run) = self.read.run_by_id(conn, run_id).await? else {
            return Ok(None);
        };
        if run.stage != stage || run.attempt != attempt || verifier_identity(&run) != identity {
            return Ok(None);
        }
        if !run.is_cancelled() {
            return Ok(Some(run));
        }
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: run.id,
                stage: "cancelled".to_owned(),
                summary: "Verification stopped before producing a result.".to_owned(),
                stamp: None,
                notice: None,
                emit_outbox: true,
            },
            now,
        )
        .await?;
        Ok(None)
    }

    pub async fn record_verifier_deferral(
        &self,
        conn: &mut SqliteConnection,
        expected: &RunRow,
        until_unix: f64,
        summary: String,
        now: OffsetDateTime,
    ) -> Result<()> {
        let Some(run) = self
            .current_verification(
                conn,
                &expected.id,
                expected.attempt,
                &verifier_identity(expected),
                "checking",
                now,
            )
            .await?
        else {
            return Ok(());
        };
        sqlx::query(
            "INSERT OR REPLACE INTO verifier_deferrals (run_id, attempt, until) VALUES (?, ?, ?)",
        )
        .bind(&run.id)
        .bind(run.attempt)
        .bind(until_unix)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        self.record_run_event(
            conn,
            &RecordRunEventRequest {
                run_id: run.id,
                stage: "verification_queued".to_owned(),
                summary,
                stamp: None,
                notice: None,
                emit_outbox: false,
            },
            now,
        )
        .await?;
        Ok(())
    }

    pub async fn complete_pending_coder_cleanup(
        &self,
        conn: &mut SqliteConnection,
        session: &str,
    ) -> Result<()> {
        sqlx::query("DELETE FROM pending_coder_cleanup WHERE session = ?")
            .bind(session)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub(crate) async fn is_unlaunched_over_limit_coder_cleanup(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
        session: &str,
    ) -> Result<bool> {
        let mut conn = pool.acquire().await.map_err(db_err)?;
        is_provably_unlaunched_over_limit_cook_cleanup(&mut conn, run_id, attempt, session).await
    }

    /// Atomically rechecks all pre-launch rejection preconditions at write time
    /// for a validator-issued proof and deletes only the exact
    /// `pending_coder_cleanup` row when they hold.
    pub(crate) async fn complete_unlaunched_over_limit_coder_cleanup(
        &self,
        conn: &mut SqliteConnection,
        proof: crate::unlaunched_coder_cleanup::UnlaunchedOverLimitCleanupProof,
    ) -> Result<UnlaunchedOverLimitCleanupOutcome> {
        let run_id = proof.run_id();
        let attempt = proof.attempt();
        let session = proof.session();
        if !is_provably_unlaunched_over_limit_cook_cleanup(&mut *conn, run_id, attempt, session)
            .await?
        {
            return Ok(UnlaunchedOverLimitCleanupOutcome::Preserved);
        }
        let res = sqlx::query(
            "DELETE FROM pending_coder_cleanup
             WHERE session = ?1 AND run_id = ?2 AND attempt = ?3
               AND manual = 0 AND agent_id IS NULL",
        )
        .bind(session)
        .bind(run_id)
        .bind(attempt)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            Ok(UnlaunchedOverLimitCleanupOutcome::Reconciled)
        } else {
            Ok(UnlaunchedOverLimitCleanupOutcome::Preserved)
        }
    }

    pub(crate) async fn hold_contradictory_coder_cleanup(
        &self,
        conn: &mut SqliteConnection,
        hold: crate::unlaunched_coder_cleanup::ContradictoryCleanupHold,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE pending_coder_cleanup
             SET manual = 1
             WHERE session = ?1 AND run_id = ?2 AND attempt = ?3",
        )
        .bind(hold.session())
        .bind(hold.run_id())
        .bind(hold.attempt())
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn mark_pending_coder_cleanup_manual(
        &self,
        conn: &mut SqliteConnection,
        session: &str,
    ) -> Result<()> {
        sqlx::query("UPDATE pending_coder_cleanup SET manual = 1 WHERE session = ?")
            .bind(session)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub async fn release_coder_slot(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        session: &str,
        now: OffsetDateTime,
    ) -> Result<()> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pending_coder_cleanup WHERE run_id = ? AND session = ?)",
        )
        .bind(run_id)
        .bind(session)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !exists {
            return Err(OrderUpError::NotFound(
                "No matching coding cleanup receipt".to_owned(),
            ));
        }
        let stamp = format_utc_seconds(now);
        sqlx::query(
            "INSERT OR IGNORE INTO released_coder_slots (session, run_id, released) VALUES (?, ?, ?)",
        )
        .bind(session)
        .bind(run_id)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        sqlx::query("UPDATE pending_coder_cleanup SET manual = 0 WHERE session = ?")
            .bind(session)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    // --- PR Observers, Rollouts, Delivery History ---

    pub async fn upsert_pr_ci_observation(
        &self,
        conn: &mut SqliteConnection,
        req: &UpsertPrCiObservationRequest,
    ) -> Result<(String, order_up_core::expediter::ObservationUpsertOutcome)> {
        use order_up_core::expediter::{ObservationUpsertDecision, ObservationUpsertOutcome};

        let parsed_observed =
            order_up_core::parse_strict_rfc3339_utc(&req.observed).ok_or_else(|| {
                OrderUpError::InvalidData(
                    "invalid pr_ci_observations observed timestamp".to_owned(),
                )
            })?;
        let canonical_observed = order_up_core::try_format_utc_rfc3339(parsed_observed)
            .ok_or_else(|| {
                OrderUpError::InvalidData(
                    "invalid pr_ci_observations observed timestamp".to_owned(),
                )
            })?;

        let run_row = sqlx::query(
            "SELECT COALESCE(published_head, head) AS tracked_head, pr_url
             FROM runs
             WHERE id = ? AND attempt = ? AND COALESCE(published_head, head) = ? AND pr_url = ? AND stage = 'pr_open'",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.head)
        .bind(&req.pr_url)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some(run_row) = run_row else {
            return Ok((canonical_observed, ObservationUpsertOutcome::UnmatchedRun));
        };
        let tracked_head: String = run_row.try_get("tracked_head").map_err(db_err)?;
        let run_pr_url: String = run_row.try_get("pr_url").map_err(db_err)?;

        let existing = sqlx::query(
            "SELECT head, pr_url, observed, checks
             FROM pr_ci_observations
             WHERE run_id = ? AND attempt = ?",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;

        match existing {
            None => {
                sqlx::query(
                    "INSERT INTO pr_ci_observations (run_id, attempt, head, pr_url, observed, checks)
                     VALUES (?, ?, ?, ?, ?, ?)",
                )
                .bind(&req.run_id)
                .bind(req.attempt)
                .bind(&tracked_head)
                .bind(&run_pr_url)
                .bind(&canonical_observed)
                .bind(&req.checks_json)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
                Ok((canonical_observed, ObservationUpsertOutcome::Accepted))
            }
            Some(row) => {
                let existing_head: Option<String> = row.try_get("head").ok();
                let existing_pr_url: Option<String> = row.try_get("pr_url").ok();
                let existing_observed: Option<String> = row.try_get("observed").ok();
                let existing_checks: Option<String> = row.try_get("checks").ok();
                let identical = existing_head.as_deref() == Some(tracked_head.as_str())
                    && existing_pr_url.as_deref() == Some(run_pr_url.as_str())
                    && existing_checks.as_deref() == Some(req.checks_json.as_str());
                let (next_observed, next_checks, outcome) =
                    match order_up_core::expediter::decide_observation_upsert(
                        existing_observed.as_deref(),
                        parsed_observed,
                        identical,
                    ) {
                        ObservationUpsertDecision::AcceptIncoming => (
                            canonical_observed.clone(),
                            req.checks_json.as_str(),
                            ObservationUpsertOutcome::Accepted,
                        ),
                        ObservationUpsertDecision::IgnoreStale => {
                            return Ok((
                                canonical_observed,
                                ObservationUpsertOutcome::IgnoredStale,
                            ));
                        }
                        ObservationUpsertDecision::IgnoreIdenticalTie => {
                            return Ok((
                                canonical_observed,
                                ObservationUpsertOutcome::IdenticalTie,
                            ));
                        }
                        ObservationUpsertDecision::InvalidateConflict => {
                            let max_dt = existing_observed
                                .as_deref()
                                .and_then(order_up_core::parse_strict_rfc3339_utc)
                                .map_or(parsed_observed, |prev| prev.max(parsed_observed));
                            let stamped = order_up_core::try_format_utc_rfc3339(max_dt)
                                .unwrap_or_else(|| canonical_observed.clone());
                            (
                                stamped,
                                order_up_core::expediter::INVALID_CI_OBSERVATION_JSON,
                                ObservationUpsertOutcome::InvalidatedConflict,
                            )
                        }
                    };
                sqlx::query(
                    "UPDATE pr_ci_observations
                     SET head = ?, pr_url = ?, observed = ?, checks = ?
                     WHERE run_id = ? AND attempt = ?",
                )
                .bind(&tracked_head)
                .bind(&run_pr_url)
                .bind(&next_observed)
                .bind(next_checks)
                .bind(&req.run_id)
                .bind(req.attempt)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
                Ok((next_observed, outcome))
            }
        }
    }

    pub async fn upsert_pr_owner_feedback(
        &self,
        conn: &mut SqliteConnection,
        req: &UpsertPrOwnerFeedbackRequest,
    ) -> Result<(String, order_up_core::expediter::ObservationUpsertOutcome)> {
        use order_up_core::expediter::{ObservationUpsertDecision, ObservationUpsertOutcome};

        let parsed_observed =
            order_up_core::parse_strict_rfc3339_utc(&req.observed).ok_or_else(|| {
                OrderUpError::InvalidData("invalid pr_owner_feedback observed timestamp".to_owned())
            })?;
        let canonical_observed = order_up_core::try_format_utc_rfc3339(parsed_observed)
            .ok_or_else(|| {
                OrderUpError::InvalidData("invalid pr_owner_feedback observed timestamp".to_owned())
            })?;

        let run_row = sqlx::query(
            "SELECT COALESCE(published_head, head) AS tracked_head, pr_url
             FROM runs
             WHERE id = ? AND attempt = ? AND COALESCE(published_head, head) = ? AND pr_url = ? AND stage = 'pr_open'",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.head)
        .bind(&req.pr_url)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some(run_row) = run_row else {
            return Ok((canonical_observed, ObservationUpsertOutcome::UnmatchedRun));
        };
        let tracked_head: String = run_row.try_get("tracked_head").map_err(db_err)?;
        let run_pr_url: String = run_row.try_get("pr_url").map_err(db_err)?;

        let existing = sqlx::query(
            "SELECT head, pr_url, owner, observed, reviews
             FROM pr_owner_feedback
             WHERE run_id = ? AND attempt = ?",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;

        match existing {
            None => {
                sqlx::query(
                    "INSERT INTO pr_owner_feedback (run_id, attempt, head, pr_url, owner, observed, reviews)
                     VALUES (?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(&req.run_id)
                .bind(req.attempt)
                .bind(&tracked_head)
                .bind(&run_pr_url)
                .bind(&req.owner)
                .bind(&canonical_observed)
                .bind(&req.reviews_json)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
                Ok((canonical_observed, ObservationUpsertOutcome::Accepted))
            }
            Some(row) => {
                let existing_head: Option<String> = row.try_get("head").ok();
                let existing_pr_url: Option<String> = row.try_get("pr_url").ok();
                let existing_owner: Option<String> = row.try_get("owner").ok();
                let existing_observed: Option<String> = row.try_get("observed").ok();
                let existing_reviews: Option<String> = row.try_get("reviews").ok();
                let identical = existing_head.as_deref() == Some(tracked_head.as_str())
                    && existing_pr_url.as_deref() == Some(run_pr_url.as_str())
                    && existing_owner.as_deref() == Some(req.owner.as_str())
                    && existing_reviews.as_deref() == Some(req.reviews_json.as_str());
                let (next_observed, next_reviews, outcome) =
                    match order_up_core::expediter::decide_observation_upsert(
                        existing_observed.as_deref(),
                        parsed_observed,
                        identical,
                    ) {
                        ObservationUpsertDecision::AcceptIncoming => (
                            canonical_observed.clone(),
                            req.reviews_json.as_str(),
                            ObservationUpsertOutcome::Accepted,
                        ),
                        ObservationUpsertDecision::IgnoreStale => {
                            return Ok((
                                canonical_observed,
                                ObservationUpsertOutcome::IgnoredStale,
                            ));
                        }
                        ObservationUpsertDecision::IgnoreIdenticalTie => {
                            return Ok((
                                canonical_observed,
                                ObservationUpsertOutcome::IdenticalTie,
                            ));
                        }
                        ObservationUpsertDecision::InvalidateConflict => {
                            let max_dt = existing_observed
                                .as_deref()
                                .and_then(order_up_core::parse_strict_rfc3339_utc)
                                .map_or(parsed_observed, |prev| prev.max(parsed_observed));
                            let stamped = order_up_core::try_format_utc_rfc3339(max_dt)
                                .unwrap_or_else(|| canonical_observed.clone());
                            (
                                stamped,
                                order_up_core::expediter::INVALID_OWNER_FEEDBACK_JSON,
                                ObservationUpsertOutcome::InvalidatedConflict,
                            )
                        }
                    };
                sqlx::query(
                    "UPDATE pr_owner_feedback
                     SET head = ?, pr_url = ?, owner = ?, observed = ?, reviews = ?
                     WHERE run_id = ? AND attempt = ?",
                )
                .bind(&tracked_head)
                .bind(&run_pr_url)
                .bind(&req.owner)
                .bind(&next_observed)
                .bind(next_reviews)
                .bind(&req.run_id)
                .bind(req.attempt)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
                Ok((next_observed, outcome))
            }
        }
    }

    /// Both normal and retired close recovery release a hold in the same
    /// transaction. A stale receipt must roll that transaction back. A confirmed
    /// terminal observation wins a second-resolution tie with an open one.
    pub(crate) async fn persist_held_receipt(
        &self,
        conn: &mut SqliteConnection,
        req: &UpsertDeliveryPrRequest,
    ) -> Result<()> {
        if req.closed_at.is_none()
            || req.merged_at.is_some()
            || !req.url.eq_ignore_ascii_case(&format!(
                "https://github.com/{}/pull/{}",
                req.repository, req.number
            ))
        {
            return Err(OrderUpError::Conflict("Invalid terminal receipt".into()));
        }
        // A PR can be linked to multiple issues. Consult every observation
        // inside the same transaction that consumes the hold.
        let conflict: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM order_up_delivery_prs
             WHERE repository = ? COLLATE NOCASE AND number = ?
               AND (merged_at IS NOT NULL OR observed_at > ?))",
        )
        .bind(&req.repository)
        .bind(req.number)
        .bind(&req.observed_at)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if conflict {
            return Err(OrderUpError::Conflict(
                "Conflicting terminal receipt".into(),
            ));
        }
        let persisted: bool = sqlx::query_scalar(
            "INSERT INTO order_up_delivery_prs
             (issue_ref, repository, number, opened_at, merged_at, closed_at, url, observed_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(issue_ref, repository, number) DO UPDATE SET
                 opened_at = excluded.opened_at, merged_at = excluded.merged_at,
                 closed_at = excluded.closed_at, url = excluded.url, observed_at = excluded.observed_at
             WHERE excluded.observed_at >= order_up_delivery_prs.observed_at
               AND order_up_delivery_prs.merged_at IS NULL
             RETURNING closed_at IS ? AND merged_at IS ?",
        )
        .bind(&req.issue_ref)
        .bind(&req.repository)
        .bind(req.number)
        .bind(&req.opened_at)
        .bind(&req.merged_at)
        .bind(&req.closed_at)
        .bind(&req.url)
        .bind(&req.observed_at)
        .bind(&req.closed_at)
        .bind(&req.merged_at)
        .fetch_optional(conn).await.map_err(db_err)?.unwrap_or(false);
        if !persisted {
            return Err(OrderUpError::Conflict(
                "Conflicting terminal receipt".into(),
            ));
        }
        Ok(())
    }

    pub async fn upsert_delivery_pr(
        &self,
        conn: &mut SqliteConnection,
        req: &UpsertDeliveryPrRequest,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO order_up_delivery_prs
             (issue_ref, repository, number, opened_at, merged_at, closed_at, url, observed_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(issue_ref, repository, number) DO UPDATE SET
                 opened_at = excluded.opened_at,
                 merged_at = excluded.merged_at,
                 closed_at = excluded.closed_at,
                 url = excluded.url,
                 observed_at = excluded.observed_at
             WHERE excluded.observed_at > order_up_delivery_prs.observed_at",
        )
        .bind(&req.issue_ref)
        .bind(&req.repository)
        .bind(req.number)
        .bind(&req.opened_at)
        .bind(&req.merged_at)
        .bind(&req.closed_at)
        .bind(&req.url)
        .bind(&req.observed_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_delivery_poll(
        &self,
        conn: &mut SqliteConnection,
        repository: &str,
        number: i64,
        attempted: f64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO order_up_delivery_poll (repository, number, attempted) VALUES (?, ?, ?)",
        )
        .bind(repository)
        .bind(number)
        .bind(attempted)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_delivery_rollout(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordDeliveryRolloutRequest,
    ) -> Result<bool> {
        let prior = sqlx::query(
            "SELECT target, repository, branch, environment, profile_hash, observed
             FROM delivery_rollouts
             WHERE source = ? AND app = ? AND revision = ?
             ORDER BY sample_key DESC LIMIT 1",
        )
        .bind(&req.source)
        .bind(&req.app)
        .bind(&req.revision)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;

        if prior.is_some() && req.started.is_none() {
            return Ok(false);
        }

        let mut target = req.target.clone();
        let mut repository = req.repository.clone();
        let mut branch = req.branch.clone();
        let mut environment = req.environment.clone();
        let mut profile_hash = req.profile_hash.clone();

        if prior.is_some() {
            if let Some(started) = req.started {
                let legacy = sqlx::query(
                    "SELECT target, repository, branch, environment, profile_hash, observed
                     FROM delivery_rollouts
                     WHERE source = ? AND app = ? AND revision = ? AND sample_key = -1",
                )
                .bind(&req.source)
                .bind(&req.app)
                .bind(&req.revision)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
                if let Some(leg) = legacy {
                    let leg_obs: f64 = leg.get("observed");
                    if started <= leg_obs {
                        target = leg.get("target");
                        repository = leg.get("repository");
                        branch = leg.get("branch");
                        environment = leg.get("environment");
                        profile_hash = leg.get("profile_hash");
                    }
                }
            }
        }

        let sample_key = req.started.unwrap_or(-1.0);
        let added = sqlx::query(
            "INSERT OR IGNORE INTO delivery_rollouts
             (source, app, target, repository, branch, environment, profile_hash, revision,
              sample_key, started, finished, duration, observed)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&req.source)
        .bind(&req.app)
        .bind(&target)
        .bind(&repository)
        .bind(&branch)
        .bind(&environment)
        .bind(&profile_hash)
        .bind(&req.revision)
        .bind(sample_key)
        .bind(req.started)
        .bind(req.finished)
        .bind(req.duration)
        .bind(req.observed)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
        .rows_affected();

        if added > 0 {
            sqlx::query(
                "INSERT OR IGNORE INTO delivery_rollout_commits
                 (repository, revision, branch, first_seen)
                 VALUES (?, ?, ?, ?)",
            )
            .bind(&repository)
            .bind(&req.revision)
            .bind(&branch)
            .bind(req.observed)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }
        Ok(added > 0)
    }

    pub async fn record_rollout_pr_links(
        &self,
        conn: &mut SqliteConnection,
        repository: &str,
        revision: &str,
        branch: &str,
        urls: &[String],
        next_lookup: f64,
    ) -> Result<()> {
        for url in urls {
            sqlx::query(
                "INSERT OR IGNORE INTO delivery_rollout_prs (repository, revision, url)
                 VALUES (?, ?, ?)",
            )
            .bind(repository)
            .bind(revision)
            .bind(url)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }
        sqlx::query(
            "UPDATE delivery_rollout_commits SET next_lookup = ?
             WHERE repository = ? AND revision = ? AND branch = ?",
        )
        .bind(next_lookup)
        .bind(repository)
        .bind(revision)
        .bind(branch)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    // --- Station & Offer Controller Ticks ---

    pub async fn run_station_tick(
        &self,
        conn: &mut SqliteConnection,
        after_cursor: &str,
        limit: usize,
        live_environments: &[String],
        now: OffsetDateTime,
    ) -> Result<StationTickOutcome> {
        let mut ids: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM orders WHERE state = 'open' AND id > ? ORDER BY id LIMIT ?",
        )
        .bind(after_cursor)
        .bind(limit as i64)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        if !after_cursor.is_empty() && ids.len() < limit {
            let rem = (limit - ids.len()) as i64;
            let wrapped: Vec<String> = sqlx::query_scalar(
                "SELECT id FROM orders WHERE state = 'open' AND id <= ? ORDER BY id LIMIT ?",
            )
            .bind(after_cursor)
            .bind(rem)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            ids.extend(wrapped);
        }

        let mut outcome = StationTickOutcome {
            next_cursor: after_cursor.to_owned(),
            ..Default::default()
        };
        let stamp = format_utc_seconds(now);

        for order_id in ids {
            outcome.next_cursor = order_id.clone();
            outcome.visited += 1;
            match self
                .settle_one_order(conn, &order_id, live_environments, &stamp)
                .await
            {
                Ok((soft_written, completed)) => {
                    outcome.soft_rows_written += soft_written;
                    if completed {
                        outcome.completed_orders.push(order_id);
                    }
                }
                Err(err) => {
                    let msg: String = err.to_string().chars().take(200).collect();
                    outcome.failures.insert(order_id, msg);
                }
            }
        }
        Ok(outcome)
    }

    async fn settle_one_order(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        live_environments: &[String],
        stamp: &str,
    ) -> Result<(usize, bool)> {
        let Some(order) = self.read.order(conn, order_id).await? else {
            return Ok((0, false));
        };
        if order.state != order_up_core::model::OrderState::Open {
            return Ok((0, false));
        }
        let (status, _, _) =
            derive_status_with(&self.read, conn, order_id, live_environments).await?;
        let soft = soft_rows(order_id, &status);
        let mut written = 0usize;
        for row in soft {
            let payload_json = canonical_json(&row.payload);
            let inserted = sqlx::query(
                "INSERT OR IGNORE INTO station_evidence (id, order_id, station_key, entry, payload, actor, reason, at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&row.id)
            .bind(order_id)
            .bind(&row.station_key)
            .bind(&row.entry)
            .bind(&payload_json)
            .bind(CONTROLLER_ACTOR)
            .bind(&row.reason)
            .bind(stamp)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected();
            written += inserted as usize;
        }
        let completed = if status.complete {
            sqlx::query(
                "UPDATE orders SET state = 'done', updated = ? WHERE id = ? AND state = 'open'",
            )
            .bind(stamp)
            .bind(order_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected()
                > 0
        } else {
            false
        };
        Ok((written, completed))
    }

    pub async fn run_offer_tick(
        &self,
        conn: &mut SqliteConnection,
        after_cursor: &str,
        limit: usize,
        now: OffsetDateTime,
    ) -> Result<OfferTickOutcome> {
        let mut rows = sqlx::query(
            "SELECT o.id, kv.max_ver
             FROM orders o
             JOIN (SELECT kind, MAX(version) AS max_ver FROM kind_versions GROUP BY kind) kv
               ON kv.kind = o.kind
             WHERE o.state = 'open'
               AND kv.max_ver > o.kind_version
               AND NOT EXISTS (
                   SELECT 1 FROM route_offers r
                   WHERE r.order_id = o.id AND r.kind = o.kind AND r.to_version = kv.max_ver
               )
               AND o.id > ?
             ORDER BY o.id
             LIMIT ?",
        )
        .bind(after_cursor)
        .bind(limit as i64)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        if !after_cursor.is_empty() && rows.len() < limit {
            let rem = (limit - rows.len()) as i64;
            let wrapped = sqlx::query(
                "SELECT o.id, kv.max_ver
                 FROM orders o
                 JOIN (SELECT kind, MAX(version) AS max_ver FROM kind_versions GROUP BY kind) kv
                   ON kv.kind = o.kind
                 WHERE o.state = 'open'
                   AND kv.max_ver > o.kind_version
                   AND NOT EXISTS (
                       SELECT 1 FROM route_offers r
                       WHERE r.order_id = o.id AND r.kind = o.kind AND r.to_version = kv.max_ver
                   )
                   AND o.id <= ?
                 ORDER BY o.id
                 LIMIT ?",
            )
            .bind(after_cursor)
            .bind(rem)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            rows.extend(wrapped);
        }

        let mut outcome = OfferTickOutcome {
            next_cursor: after_cursor.to_owned(),
            ..Default::default()
        };
        for row in rows {
            let order_id: String = row.get("id");
            let max_ver: i64 = row.get("max_ver");
            outcome.next_cursor = order_id.clone();
            outcome.visited += 1;
            match self
                .orders
                .create_offer(conn, &order_id, max_ver, now)
                .await
            {
                Ok(true) => outcome.offers_created += 1,
                Ok(false) => {}
                Err(err) => {
                    let msg: String = err.to_string().chars().take(200).collect();
                    outcome.failures.insert(order_id, msg);
                }
            }
        }
        Ok(outcome)
    }

    // --- Phase activity & Browser review (eliminating direct auxiliary writers) ---

    pub async fn record_phase_activity(
        &self,
        conn: &mut SqliteConnection,
        req: &PhaseActivityRequest,
    ) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO delivery_phase_activity
             (run_id, attempt, target, revision, pid, boot, started)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.target)
        .bind(&req.revision)
        .bind(req.pid)
        .bind(&req.boot)
        .bind(&req.started)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn clear_phase_activity(
        &self,
        conn: &mut SqliteConnection,
        req: &PhaseActivityRequest,
    ) -> Result<()> {
        sqlx::query(
            "DELETE FROM delivery_phase_activity
             WHERE run_id = ? AND attempt = ? AND target = ? AND revision = ?
               AND pid = ? AND boot = ? AND started = ?",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.target)
        .bind(&req.revision)
        .bind(req.pid)
        .bind(&req.boot)
        .bind(&req.started)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_delivery_deployment(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordDeploymentRequest,
    ) -> Result<()> {
        sqlx::query(
            "INSERT OR IGNORE INTO delivery_deployments
             (run_id, attempt, target, revision, environment, observed_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.target)
        .bind(&req.revision)
        .bind(&req.environment)
        .bind(req.observed_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_browser_review_reply(
        &self,
        conn: &mut SqliteConnection,
        req: &BrowserReviewReplyRequest,
    ) -> Result<()> {
        let existing: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT command, reply FROM browser_review_replies
             WHERE session = ? AND head = ? AND request_id = ?",
        )
        .bind(&req.session)
        .bind(&req.head)
        .bind(&req.request_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;

        if let Some((prev_cmd, _)) = existing {
            if prev_cmd != req.command_json {
                return Err(OrderUpError::Conflict(
                    "Request ID already used with a different command".to_owned(),
                ));
            }
            if req.reply_json.is_some() {
                sqlx::query(
                    "UPDATE browser_review_replies SET reply = ?
                     WHERE session = ? AND head = ? AND request_id = ?",
                )
                .bind(&req.reply_json)
                .bind(&req.session)
                .bind(&req.head)
                .bind(&req.request_id)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
            }
            return Ok(());
        }

        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM browser_review_replies WHERE session = ?")
                .bind(&req.session)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
        if count >= 128 {
            return Err(OrderUpError::InvalidInput(
                "Browser review command budget exceeded (max 128)".to_owned(),
            ));
        }
        sqlx::query(
            "INSERT INTO browser_review_replies (session, head, request_id, command, reply)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&req.session)
        .bind(&req.head)
        .bind(&req.request_id)
        .bind(&req.command_json)
        .bind(&req.reply_json)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_browser_review_check(
        &self,
        conn: &mut SqliteConnection,
        req: &BrowserReviewCheckRequest,
    ) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO browser_review_checks (session, head, criterion, step)
             VALUES (?, ?, ?, ?)",
        )
        .bind(&req.session)
        .bind(&req.head)
        .bind(&req.criterion)
        .bind(req.step)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    // --- Controller read queries (executed on the read-only pool) ---

    pub async fn list_unsent_outbox(
        &self,
        pool: &sqlx::SqlitePool,
        limit: i64,
    ) -> Result<Vec<OutboxRow>> {
        let rows = sqlx::query(
            "SELECT id, issue_id, content, sent FROM outbox WHERE sent = 0 ORDER BY id LIMIT ?",
        )
        .bind(limit)
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|r| OutboxRow {
                id: r.get("id"),
                issue_id: r.get("issue_id"),
                content: r.get("content"),
                sent: r.get("sent"),
            })
            .collect())
    }

    pub async fn runs_in_stages(
        &self,
        pool: &sqlx::SqlitePool,
        stages: &[&str],
    ) -> Result<Vec<RunRow>> {
        if stages.is_empty() {
            return Ok(Vec::new());
        }
        let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT id, issue_id, identifier, title, instructions, fingerprint, stage, attempt,
                    created, updated, head, tree, agent_id, summary, pr_url, cancel, base,
                    target_id, profile_hash, stage_id, stage_hash, stage_spec, task_spec,
                    feedback_parent, published_head, published_branch, order_id
             FROM runs
             WHERE stage IN (",
        );
        let mut sep = qb.separated(", ");
        for s in stages {
            sep.push_bind(*s);
        }
        sep.push_unseparated(") ORDER BY created, rowid");
        let rows = qb.build().fetch_all(pool).await.map_err(db_err)?;
        rows.iter().map(try_run_from_row).collect()
    }

    pub async fn coding_session(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
    ) -> Result<Option<CodingSessionRow>> {
        let row = sqlx::query(
            "SELECT run_id, attempt, session, base, bundle, provider, model, preferences,
                    deadline, agent_id, coder_family
             FROM coding_sessions
             WHERE run_id = ? AND attempt = ?",
        )
        .bind(run_id)
        .bind(attempt)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(|r| CodingSessionRow {
            run_id: r.get("run_id"),
            attempt: r.get("attempt"),
            session: r.get("session"),
            base: r.get("base"),
            bundle: r.get("bundle"),
            provider: r.get("provider"),
            model: r.get("model"),
            preferences: r.get("preferences"),
            deadline: r.get("deadline"),
            agent_id: r.get("agent_id"),
            coder_family: r.get("coder_family"),
        }))
    }

    /// Batch lookup of coder and reviewer provider/model attribution keyed by `(run_id, attempt)`.
    ///
    /// Reads active `coding_sessions` and historical `rounds` (`coder_assignment`, `review`,
    /// `second_review`) in deterministic chronological order (`round ASC, rowid ASC`) so both
    /// active and completed runs (including carried-forward reviews) show accurate provider/model pairs.
    pub async fn run_provider_assignments(
        &self,
        pool: &sqlx::SqlitePool,
    ) -> Result<std::collections::BTreeMap<(String, i64), RunProviderAssignment>> {
        let mut out: std::collections::BTreeMap<(String, i64), RunProviderAssignment> =
            std::collections::BTreeMap::new();

        let round_rows = sqlx::query(
            "SELECT run_id, attempt, round, kind, reviewer_provider, detail
             FROM rounds
             WHERE kind IN ('coder_assignment', 'review', 'second_review')
             ORDER BY round ASC, rowid ASC",
        )
        .fetch_all(pool)
        .await
        .map_err(db_err)?;

        for r in round_rows {
            let run_id: String = r.get("run_id");
            let attempt: i64 = r.get("attempt");
            let kind: String = r.get("kind");
            let rev_col: Option<String> = r.get("reviewer_provider");
            let detail_str: Option<String> = r.get("detail");
            let detail = detail_str
                .as_deref()
                .and_then(|s| serde_json::from_str::<Value>(s).ok());
            let prior_detail = detail
                .as_ref()
                .and_then(|d| d.get("prior_review_detail"))
                .and_then(Value::as_str)
                .and_then(|s| serde_json::from_str::<Value>(s).ok());
            let effective_detail = detail
                .as_ref()
                .filter(|d| d.get("reviewer").is_some() || d.get("coder").is_some())
                .or(prior_detail.as_ref());

            let entry = out.entry((run_id, attempt)).or_default();
            if let Some(coder) = effective_detail.and_then(|d| d.get("coder")) {
                if let Some(p) = coder
                    .get("provider")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    let m = coder
                        .get("model")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    entry.coder_provider = Some(p.to_owned());
                    entry.coder_model = m;
                }
            }
            if kind == "review" || kind == "second_review" {
                let rev_obj = effective_detail.and_then(|d| d.get("reviewer"));
                let rev_provider = rev_obj
                    .and_then(|rv| rv.get("provider"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .or_else(|| rev_col.as_deref().filter(|s| !s.is_empty()));
                if let Some(p) = rev_provider {
                    let rev_model = rev_obj
                        .and_then(|rv| rv.get("model"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    entry.reviewer_provider = Some(p.to_owned());
                    entry.reviewer_model = rev_model;
                }
            }
        }

        let coding_rows =
            sqlx::query("SELECT run_id, attempt, provider, model FROM coding_sessions")
                .fetch_all(pool)
                .await
                .map_err(db_err)?;

        for r in coding_rows {
            let run_id: String = r.get("run_id");
            let attempt: i64 = r.get("attempt");
            let provider: String = r.get("provider");
            let model: String = r.get("model");
            let entry = out.entry((run_id, attempt)).or_default();
            if !provider.is_empty() {
                entry.coder_provider = Some(provider);
                entry.coder_model = (!model.is_empty()).then_some(model);
            }
        }

        Ok(out)
    }

    pub async fn pending_coder_cleanups(
        &self,
        pool: &sqlx::SqlitePool,
    ) -> Result<Vec<PendingCoderCleanupRow>> {
        let rows = sqlx::query(
            "SELECT p.session, p.run_id, p.attempt, p.provider, p.model, p.agent_id, p.manual, r.released
             FROM pending_coder_cleanup p
             LEFT JOIN released_coder_slots r USING (session)
             ORDER BY p.run_id, p.attempt",
        )
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|r| PendingCoderCleanupRow {
                session: r.get("session"),
                run_id: r.get("run_id"),
                attempt: r.get("attempt"),
                provider: r.get("provider"),
                model: r.get("model"),
                agent_id: r.get("agent_id"),
                manual: r.get("manual"),
                released: r.get("released"),
            })
            .collect())
    }

    pub(crate) async fn occupied_coder_providers(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Vec<String>> {
        sqlx::query_scalar(
            "SELECT c.provider FROM coding_sessions c
             JOIN runs r ON r.id = c.run_id AND r.attempt = c.attempt
             WHERE r.stage IN ('preparing', 'coding')
             UNION
             SELECT p.provider FROM pending_coder_cleanup p
             WHERE NOT EXISTS (SELECT 1 FROM released_coder_slots s WHERE s.session = p.session)",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)
    }

    pub(crate) async fn commit_coding_assignment(
        &self,
        conn: &mut SqliteConnection,
        model: (String, String),
        session: &RecordCodingSessionRequest,
        mut round: RecordRoundRequest,
        now: OffsetDateTime,
    ) -> Result<i64> {
        let stamp = format_utc_seconds(now);
        if round.started.is_empty() {
            round.started = stamp.clone();
        }
        if round.finished.is_none() {
            round.finished = Some(stamp);
        }
        self.remember_models(conn, &[model]).await?;
        self.record_coding_session(conn, session).await?;
        let round_id = self.record_round(conn, &round).await?;
        self.record_start(conn, &session.run_id, now).await?;
        Ok(round_id)
    }

    pub async fn coding_slots_used(&self, pool: &sqlx::SqlitePool) -> Result<usize> {
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runs WHERE stage = 'coding'")
            .fetch_one(pool)
            .await
            .map_err(db_err)?;
        let watches: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pending_coder_cleanup p
             WHERE NOT EXISTS (SELECT 1 FROM released_coder_slots r WHERE r.session = p.session)",
        )
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
        Ok((active + watches).max(0) as usize)
    }

    pub async fn daily_starts_count(
        &self,
        pool: &sqlx::SqlitePool,
        utc_day_prefix: &str,
    ) -> Result<usize> {
        let pattern = format!("{utc_day_prefix}%");
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM starts WHERE started LIKE ?")
            .bind(pattern)
            .fetch_one(pool)
            .await
            .map_err(db_err)?;
        Ok(count.max(0) as usize)
    }

    pub async fn publication_claim(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
    ) -> Result<Option<PublicationClaimRow>> {
        let row = sqlx::query(
            "SELECT run_id, repository, base_ref, branch, head FROM publication_claims WHERE run_id = ?",
        )
        .bind(run_id)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(|r| PublicationClaimRow {
            run_id: r.get("run_id"),
            repository: r.get("repository"),
            base_ref: r.get("base_ref"),
            branch: r.get("branch"),
            head: r.get("head"),
        }))
    }

    pub async fn all_publication_claims(
        &self,
        pool: &sqlx::SqlitePool,
    ) -> Result<Vec<PublicationClaimRow>> {
        let rows = sqlx::query(
            "SELECT run_id, repository, base_ref, branch, head FROM publication_claims ORDER BY run_id",
        )
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|r| PublicationClaimRow {
                run_id: r.get("run_id"),
                repository: r.get("repository"),
                base_ref: r.get("base_ref"),
                branch: r.get("branch"),
                head: r.get("head"),
            })
            .collect())
    }

    pub async fn next_due_abandoned_publication(
        &self,
        pool: &sqlx::SqlitePool,
        checked_before_unix: f64,
    ) -> Result<Option<AbandonedPublicationRow>> {
        let row = sqlx::query(
            "SELECT run_id, repository, base_ref, branch, head, recorded, reason, checked, late_url
             FROM abandoned_publications
             WHERE late_url IS NULL AND checked < ?
             ORDER BY checked, run_id LIMIT 1",
        )
        .bind(checked_before_unix)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(|r| AbandonedPublicationRow {
            run_id: r.get("run_id"),
            repository: r.get("repository"),
            base_ref: r.get("base_ref"),
            branch: r.get("branch"),
            head: r.get("head"),
            recorded: r.get("recorded"),
            reason: r.get("reason"),
            checked: r.get("checked"),
            late_url: r.get("late_url"),
        }))
    }

    pub async fn due_rollout_commits(
        &self,
        pool: &sqlx::SqlitePool,
        now_unix: f64,
        limit: i64,
    ) -> Result<Vec<(String, String, String, f64)>> {
        let rows = sqlx::query(
            "SELECT repository, revision, branch, first_seen
             FROM delivery_rollout_commits
             WHERE next_lookup >= 0 AND next_lookup <= ?
             ORDER BY next_lookup, first_seen LIMIT ?",
        )
        .bind(now_unix)
        .bind(limit)
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    r.get("repository"),
                    r.get("revision"),
                    r.get("branch"),
                    r.get("first_seen"),
                )
            })
            .collect())
    }

    pub async fn setting_value(&self, pool: &sqlx::SqlitePool, key: &str) -> Result<Option<Value>> {
        let raw: Option<String> = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
            .bind(key)
            .fetch_optional(pool)
            .await
            .map_err(db_err)?;
        match raw {
            Some(text) => serde_json::from_str(&text)
                .map(Some)
                .map_err(|e| OrderUpError::InvalidData(format!("setting `{key}` JSON: {e}"))),
            None => Ok(None),
        }
    }

    pub async fn setting_typed<T: serde::de::DeserializeOwned>(
        &self,
        pool: &sqlx::SqlitePool,
        key: &order_up_core::settings::SettingKey<T>,
    ) -> Result<Option<T>> {
        let raw: Option<String> = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
            .bind(key.as_str())
            .fetch_optional(pool)
            .await
            .map_err(db_err)?;
        match raw {
            Some(text) => serde_json::from_str(&text).map(Some).map_err(|e| {
                OrderUpError::InvalidData(format!("setting `{}` JSON: {e}", key.as_str()))
            }),
            None => Ok(None),
        }
    }

    pub async fn verifier_deferrals(
        &self,
        pool: &sqlx::SqlitePool,
    ) -> Result<BTreeMap<(String, i64), f64>> {
        let rows = sqlx::query("SELECT run_id, attempt, until FROM verifier_deferrals")
            .fetch_all(pool)
            .await
            .map_err(db_err)?;
        let mut map = BTreeMap::new();
        for r in rows {
            map.insert((r.get("run_id"), r.get("attempt")), r.get("until"));
        }
        Ok(map)
    }

    pub async fn has_pr_resume(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
    ) -> Result<bool> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM rounds WHERE run_id = ? AND attempt = ? AND kind = 'pr_resume')",
        )
        .bind(run_id)
        .bind(attempt)
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
        Ok(exists)
    }

    pub async fn full_verification_pass_detail(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
        head: &str,
    ) -> Result<Option<String>> {
        let resume_floor: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(id), 0) FROM rounds
             WHERE run_id = ? AND attempt = ? AND kind = 'pr_resume'",
        )
        .bind(run_id)
        .bind(attempt)
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
        let latest: Option<(Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT outcome, detail FROM rounds
             WHERE run_id = ? AND attempt = ? AND round = 1 AND kind = 'full' AND head = ? AND id > ?
             ORDER BY id DESC LIMIT 1",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(head)
        .bind(resume_floor)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(latest.and_then(|(outcome, detail)| {
            (outcome.as_deref() == Some("pass"))
                .then_some(detail)
                .flatten()
        }))
    }

    pub async fn passing_review_detail(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
        head: &str,
    ) -> Result<Option<String>> {
        let resume_floor: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(id), 0) FROM rounds
             WHERE run_id = ? AND attempt = ? AND kind = 'pr_resume'",
        )
        .bind(run_id)
        .bind(attempt)
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
        let latest: Option<(Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT outcome, detail FROM rounds
             WHERE run_id = ? AND attempt = ? AND kind = 'review' AND head = ? AND id > ?
             ORDER BY id DESC LIMIT 1",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(head)
        .bind(resume_floor)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(latest.and_then(|(outcome, detail)| {
            (outcome.as_deref() == Some("pass"))
                .then_some(detail)
                .flatten()
        }))
    }

    /// Reads persisted round records and verifier execution inputs/results for
    /// `(run_id, attempt, head)` so PR publication can render structured evidence.
    ///
    /// `generation` selects one execution generation; `None` keeps the latest, which is
    /// what rendering wants. A caller that will *act* on the result — replaying a
    /// receipt, say — must name its own generation, because the latest execution for a
    /// head need not be the one that caller is standing in for.
    pub async fn pr_evidence_records(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
        head: &str,
        generation: Option<i64>,
    ) -> Result<PrEvidenceRecords> {
        let round_rows = sqlx::query(
            "SELECT kind, outcome, started, finished, reviewer_provider, detail
             FROM rounds
             WHERE run_id = ? AND attempt = ? AND head = ?
             ORDER BY id ASC",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(head)
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        let rounds = round_rows
            .into_iter()
            .map(|r| PrEvidenceRoundRow {
                kind: r.get("kind"),
                outcome: r.get("outcome"),
                started: r.get::<Option<String>, _>("started").unwrap_or_default(),
                finished: r.get("finished"),
                reviewer_provider: r.get("reviewer_provider"),
                detail: r.get("detail"),
            })
            .collect();

        let exec_rows = sqlx::query(
            "SELECT e.identity, e.inputs, r.result
             FROM verifier_executions e
             LEFT JOIN verifier_results r
               ON r.run_id = e.run_id
              AND r.attempt = e.attempt
              AND r.generation = e.generation
             WHERE e.run_id = ?1 AND e.attempt = ?2
               AND (?3 IS NULL OR e.generation = ?3)
             ORDER BY e.generation DESC",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(generation)
        .fetch_all(pool)
        .await
        .map_err(db_err)?;

        let mut verifier_inputs = None;
        let mut verifier_result = None;
        for row in exec_rows {
            let identity_raw: String = row.get("identity");
            let id_head = serde_json::from_str::<Value>(&identity_raw)
                .ok()
                .and_then(|v| v.get("head").and_then(Value::as_str).map(ToOwned::to_owned));
            if id_head.as_deref() != Some(head) {
                continue;
            }
            verifier_inputs = Some(row.get::<String, _>("inputs"));
            let res_opt: Option<String> = row.get("result");
            verifier_result = res_opt.filter(|raw| {
                serde_json::from_str::<Value>(raw)
                    .ok()
                    .and_then(|v| v.get("head").and_then(Value::as_str).map(ToOwned::to_owned))
                    .as_deref()
                    == Some(head)
            });
            break;
        }

        Ok(PrEvidenceRecords {
            rounds,
            verifier_inputs,
            verifier_result,
        })
    }

    /// Return all rounds of a given `kind` (e.g. `advisor`, `recon`, `quick`, `full`) for `run_id`,
    /// ordered chronologically by `id ASC`.
    pub async fn rounds_for_run_kind(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        kind: &str,
    ) -> Result<Vec<RoundRow>> {
        let rows = sqlx::query(
            "SELECT id, run_id, attempt, round, kind, head, started, finished, outcome, detail, reviewer_provider
             FROM rounds
             WHERE run_id = ? AND kind = ?
             ORDER BY id ASC",
        )
        .bind(run_id)
        .bind(kind)
        .fetch_all(pool)
        .await
        .map_err(db_err)?;

        Ok(rows
            .into_iter()
            .map(|row| RoundRow {
                id: row.get("id"),
                run_id: row.get("run_id"),
                attempt: row.get("attempt"),
                round: row.get("round"),
                kind: row.get("kind"),
                head: row.get("head"),
                started: row.get("started"),
                finished: row.get("finished"),
                outcome: row.get("outcome"),
                detail: row.get("detail"),
                reviewer_provider: row.get("reviewer_provider"),
            })
            .collect())
    }

    /// Read decisions recorded by the controller even when the tracker posts as a bot.
    /// A cleared wait alone is not an instruction. An amendment replaces its receipt.
    pub async fn owner_decisions(
        &self,
        pool: &sqlx::SqlitePool,
        issue_ref: &str,
    ) -> Result<Vec<OwnerDecision>> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT id, summary, created_at FROM work_lessons
             WHERE issue_ref = ? AND source_kind = 'owner_decision'
               AND id NOT LIKE 'owner-wait-cleared:%'
             ORDER BY created_at DESC, rowid DESC LIMIT 50",
        )
        .bind(issue_ref)
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        let mut seen_waits = HashSet::new();
        let mut answers = Vec::new();
        for (id, summary, created_at) in rows {
            let paseo_key = id
                .strip_prefix("owner-paseo-decision:")
                .or_else(|| id.strip_prefix("owner-paseo-amendment:"))
                .map(|key| key.split(':').take(3).collect::<Vec<_>>().join(":"));
            if let Some(key) = &paseo_key {
                if !seen_waits.insert(key.clone()) {
                    continue;
                }
            }
            answers.push(OwnerDecision {
                created_at,
                summary,
                paseo_key,
            });
        }
        Ok(answers)
    }

    pub async fn review_revision_detail(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        from_attempt: i64,
    ) -> Result<Option<String>> {
        let detail: Option<String> = sqlx::query_scalar(
            "SELECT CASE WHEN kind='review_revision' THEN detail END FROM rounds
             WHERE run_id = ? AND attempt <= ? AND kind IN ('review_revision','land_conflict')
             ORDER BY attempt DESC, id DESC LIMIT 1",
        )
        .bind(run_id)
        .bind(from_attempt)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?
        .flatten();
        Ok(detail)
    }

    pub async fn land_conflict_detail(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        from_attempt: i64,
    ) -> Result<Option<String>> {
        let detail: Option<String> = sqlx::query_scalar(
            "SELECT detail FROM rounds
             WHERE run_id = ? AND attempt = ? AND kind = 'land_conflict'
             ORDER BY id DESC LIMIT 1",
        )
        .bind(run_id)
        .bind(from_attempt)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?
        .flatten();
        Ok(detail)
    }

    pub async fn active_land_conflict(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
    ) -> Result<Option<(i64, String)>> {
        let row = sqlx::query(
            "SELECT id, detail FROM rounds
             WHERE run_id = ? AND kind = 'land_conflict' AND outcome = 'queued'
             ORDER BY id DESC LIMIT 1",
        )
        .bind(run_id)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.and_then(|r| {
            let id: i64 = r.get("id");
            let detail: Option<String> = r.get("detail");
            detail.map(|d| (id, d))
        }))
    }

    pub async fn count_land_conflicts(&self, pool: &sqlx::SqlitePool, run_id: &str) -> Result<i64> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM rounds WHERE run_id = ? AND kind = 'land_conflict'",
        )
        .bind(run_id)
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
        Ok(count)
    }

    /// Return recent `review` and `review_revision` round detail JSON payloads for `run_id`
    /// (newest first, bounded) so conflict recovery can carry forward prior findings and assumptions.
    pub async fn prior_review_details_for_run(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        limit: i64,
    ) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query(
            "SELECT kind, detail FROM rounds
             WHERE run_id = ? AND kind IN ('review', 'review_revision') AND detail IS NOT NULL
             ORDER BY id DESC LIMIT ?",
        )
        .bind(run_id)
        .bind(limit.clamp(1, 32))
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let kind: String = r.get("kind");
                let detail: Option<String> = r.get("detail");
                detail.map(|d| (kind, d))
            })
            .collect())
    }

    pub async fn record_test_outcomes(
        &self,
        conn: &mut SqliteConnection,
        outcomes: &[RecordTestOutcomeRequest],
    ) -> Result<()> {
        for req in outcomes.iter().take(64) {
            sqlx::query(
                "INSERT INTO test_outcomes
                 (repository, test_name, source, outcome, head, branch, run_id, detail_url, observed_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&req.repository)
            .bind(&req.test_name)
            .bind(&req.source)
            .bind(&req.outcome)
            .bind(&req.head)
            .bind(&req.branch)
            .bind(&req.run_id)
            .bind(&req.detail_url)
            .bind(&req.observed_at)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }
        Ok(())
    }

    pub async fn pr_flake_check_retry_after(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
        head: &str,
        check_id: i64,
        job_attempt: i64,
    ) -> Result<Option<f64>> {
        let retry_after: Option<f64> = sqlx::query_scalar(
            "SELECT retry_after FROM pr_flake_checks
             WHERE run_id = ? AND attempt = ? AND head = ? AND check_id = ? AND job_attempt = ?",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(head)
        .bind(check_id)
        .bind(job_attempt)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(retry_after)
    }

    pub async fn upsert_pr_flake_check(
        &self,
        conn: &mut SqliteConnection,
        req: &PrFlakeCheckRequest,
    ) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO pr_flake_checks
             (run_id, attempt, head, check_id, job_attempt, retry_after)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.head)
        .bind(req.check_id)
        .bind(req.job_attempt)
        .bind(req.retry_after)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn pr_flake_proposal(
        &self,
        pool: &sqlx::SqlitePool,
        source: &str,
    ) -> Result<Option<PrFlakeProposalRow>> {
        let row = sqlx::query(
            "SELECT source, proposal, issue, retry_after FROM pr_flake_proposals WHERE source = ?",
        )
        .bind(source)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(|r| PrFlakeProposalRow {
            source: r.get("source"),
            proposal: r.get("proposal"),
            issue: r.get("issue"),
            retry_after: r.get("retry_after"),
        }))
    }

    pub async fn upsert_pr_flake_proposal(
        &self,
        conn: &mut SqliteConnection,
        source: &str,
        proposal: &str,
        issue: Option<&str>,
        retry_after: f64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO pr_flake_proposals (source, proposal, issue, retry_after)
             VALUES (?, ?, ?, ?)",
        )
        .bind(source)
        .bind(proposal)
        .bind(issue)
        .bind(retry_after)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn due_pr_flake_proposals(
        &self,
        pool: &sqlx::SqlitePool,
        now_unix: f64,
    ) -> Result<Vec<PrFlakeProposalRow>> {
        let rows = sqlx::query(
            "SELECT source, proposal, issue, retry_after
             FROM pr_flake_proposals
             WHERE (issue IS NULL OR issue = '') AND retry_after <= ?
             ORDER BY retry_after ASC
             LIMIT 32",
        )
        .bind(now_unix)
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|r| PrFlakeProposalRow {
                source: r.get("source"),
                proposal: r.get("proposal"),
                issue: r.get("issue"),
                retry_after: r.get("retry_after"),
            })
            .collect())
    }

    pub async fn record_change_identity(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordChangeIdentityRequest,
    ) -> Result<()> {
        let paths_json = serde_json::to_string(&req.changed_paths).unwrap_or_else(|_| "[]".into());
        sqlx::query(
            "INSERT INTO change_identities
             (run_id, attempt, head, base, patch_id, changed_paths, review_passed, review_detail, recorded_at)
             VALUES (?, ?, ?, ?, ?, ?, 0, NULL, ?)
             ON CONFLICT(run_id, attempt, head) DO UPDATE SET
                 base = excluded.base,
                 patch_id = excluded.patch_id,
                 changed_paths = excluded.changed_paths,
                 recorded_at = excluded.recorded_at",
        )
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.head)
        .bind(&req.base)
        .bind(&req.patch_id)
        .bind(&paths_json)
        .bind(&req.recorded_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn mark_change_identity_reviewed(
        &self,
        conn: &mut SqliteConnection,
        req: &MarkChangeIdentityReviewedRequest,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE change_identities
             SET review_passed = 1, review_detail = ?
             WHERE run_id = ? AND attempt = ? AND head = ?",
        )
        .bind(&req.review_detail)
        .bind(&req.run_id)
        .bind(req.attempt)
        .bind(&req.head)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn latest_passing_review_by_patch_id(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        patch_id: &str,
    ) -> Result<Option<order_up_core::land_queue::ChangeIdentityRecord>> {
        let row = sqlx::query(
            "SELECT run_id, attempt, head, base, patch_id, changed_paths, review_passed, review_detail, recorded_at
             FROM change_identities
             WHERE run_id = ? AND patch_id = ? AND review_passed = 1
             ORDER BY attempt DESC, recorded_at DESC
             LIMIT 1",
        )
        .bind(run_id)
        .bind(patch_id)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(|r| change_identity_from_row(&r)))
    }

    pub async fn change_identity_for_head(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
        head: &str,
    ) -> Result<Option<order_up_core::land_queue::ChangeIdentityRecord>> {
        let row = sqlx::query(
            "SELECT run_id, attempt, head, base, patch_id, changed_paths, review_passed, review_detail, recorded_at
             FROM change_identities
             WHERE run_id = ? AND attempt = ? AND head = ?",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(head)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(|r| change_identity_from_row(&r)))
    }

    async fn landing_blocked_by_close(
        conn: &mut SqliteConnection,
        repository: &str,
        number: i64,
        run_id: Option<&str>,
    ) -> Result<bool> {
        // A previously inspected enqueue may resume after a failed readback
        // or a restart. Check the PR even for requests without a run ID.
        // A newer sibling can still be pr_open after the old owner settled.
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pending_pr_closes
                WHERE (repository=? AND pr_number=?) OR run_id=?)
             OR EXISTS(SELECT 1 FROM runs WHERE id=? AND stage IN ('closed','merged'))
             OR EXISTS(SELECT 1 FROM order_up_delivery_prs
                WHERE repository=?1 COLLATE NOCASE AND number=?2 AND (closed_at IS NOT NULL OR merged_at IS NOT NULL))
             OR COALESCE((SELECT stage IN ('closed','merged') FROM runs
                WHERE lower(rtrim(pr_url,'/'))=?5 AND pr_url IS NOT NULL
                ORDER BY created DESC, rowid DESC LIMIT 1), 0)",
        )
        .bind(repository)
        .bind(number)
        .bind(run_id)
        .bind(run_id)
        .bind(format!(
            "https://github.com/{}/pull/{}",
            repository.to_ascii_lowercase(),
            number
        ))
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(blocked)
    }

    pub async fn enqueue_land_pr(
        &self,
        conn: &mut SqliteConnection,
        req: &EnqueueLandRequest,
        now: OffsetDateTime,
    ) -> Result<EnqueueLandOutcome> {
        let blocked = Self::landing_blocked_by_close(
            conn,
            &req.repository,
            req.pr_number as i64,
            req.run_id.as_deref(),
        )
        .await?;
        if blocked {
            return Err(OrderUpError::InvalidInput("PR closing or terminal".into()));
        }
        let existing = sqlx::query(
            "SELECT id, repository, target_id, pr_number, pr_url, branch, base_branch,
                    queued_head, rebased_head, patch_id, run_id, state, reason,
                    failing_checks, failure_card, batch_id, queued_by, queued_at, updated_at,
                    depends_on_pr, stack_base
             FROM land_queue
             WHERE lower(repository) = lower(?) AND pr_number = ?
               AND state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked')
             ORDER BY id DESC LIMIT 1",
        )
        .bind(&req.repository)
        .bind(req.pr_number as i64)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        if let Some(row) = existing {
            return Ok(EnqueueLandOutcome::AlreadyQueued(land_queue_from_row(&row)));
        }

        if let Some(parent) = req.depends_on_pr {
            // Checked inside the serialized write so concurrent enqueues cannot form a cycle.
            let rows = sqlx::query(
                "SELECT pr_number, depends_on_pr FROM land_queue
                 WHERE lower(repository) = lower(?) AND depends_on_pr IS NOT NULL
                   AND state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked')",
            )
            .bind(&req.repository)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            let edges: Vec<(u64, u64)> = rows
                .iter()
                .map(|r| {
                    (
                        r.get::<i64, _>("pr_number").max(0) as u64,
                        r.get::<i64, _>("depends_on_pr").max(0) as u64,
                    )
                })
                .collect();
            if order_up_core::land_queue::would_create_stack_cycle(&edges, req.pr_number, parent) {
                return Err(OrderUpError::Conflict(format!(
                    "PR #{} depending on #{parent} would create a stack cycle",
                    req.pr_number
                )));
            }
        }

        let stamp = format_utc_seconds(now);
        let (initial_state, initial_reason) = match req.depends_on_pr {
            Some(parent) => (
                order_up_core::land_queue::LandQueueState::Blocked,
                format!("Blocked on parent PR #{parent}."),
            ),
            None => (
                order_up_core::land_queue::LandQueueState::Queued,
                String::new(),
            ),
        };
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO land_queue
             (repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
              rebased_head, patch_id, run_id, state, reason, failing_checks, batch_id,
              queued_by, queued_at, updated_at, depends_on_pr)
             VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, '[]', NULL, ?, ?, ?, ?)
             RETURNING id",
        )
        .bind(&req.repository)
        .bind(&req.target_id)
        .bind(req.pr_number as i64)
        .bind(&req.pr_url)
        .bind(&req.branch)
        .bind(&req.base_branch)
        .bind(&req.queued_head)
        .bind(&req.patch_id)
        .bind(&req.run_id)
        .bind(initial_state.as_str())
        .bind(&initial_reason)
        .bind(&req.queued_by)
        .bind(&stamp)
        .bind(&stamp)
        .bind(req.depends_on_pr.map(|n| n as i64))
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;

        Ok(EnqueueLandOutcome::Queued(
            order_up_core::land_queue::LandQueueEntry {
                id,
                repository: req.repository.clone(),
                target_id: req.target_id.clone(),
                pr_number: req.pr_number,
                pr_url: req.pr_url.clone(),
                branch: req.branch.clone(),
                base_branch: req.base_branch.clone(),
                queued_head: req.queued_head.clone(),
                rebased_head: None,
                patch_id: req.patch_id.clone(),
                run_id: req.run_id.clone(),
                state: initial_state,
                reason: initial_reason,
                failing_checks: Vec::new(),
                failure_card: None,
                batch_id: None,
                queued_by: req.queued_by.clone(),
                queued_at: stamp.clone(),
                updated_at: stamp,
                depends_on_pr: req.depends_on_pr,
                stack_base: None,
            },
        ))
    }

    pub async fn update_land_queue_state(
        &self,
        conn: &mut SqliteConnection,
        req: &UpdateLandQueueStateRequest,
        now: OffsetDateTime,
    ) -> Result<bool> {
        let stamp = format_utc_seconds(now);
        let existing = sqlx::query(
            "SELECT state, rebased_head, patch_id, reason, failing_checks, failure_card, batch_id
             FROM land_queue WHERE id = ?",
        )
        .bind(req.id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some(row) = existing else {
            return Ok(false);
        };
        let cur_state: String = row.get("state");
        if !order_up_core::land_queue::LandQueueState::parse(&cur_state)
            .is_some_and(|s| s.is_active())
        {
            return Ok(false);
        }
        let rebased_head: Option<String> =
            req.rebased_head.clone().or_else(|| row.get("rebased_head"));
        // Preserve the originally recorded patch_id write-once across successive
        // rebases so later re-verification passes cannot overwrite reviewed identity.
        let existing_patch_id: Option<String> = row
            .get::<Option<String>, _>("patch_id")
            .filter(|s| !s.is_empty());
        let patch_id: Option<String> =
            existing_patch_id.or_else(|| req.patch_id.clone().filter(|s| !s.is_empty()));
        let reason: String = req.reason.clone().unwrap_or_else(|| row.get("reason"));
        let failing_checks_json: String = match &req.failing_checks {
            Some(list) => serde_json::to_string(list).unwrap_or_else(|_| "[]".into()),
            None => row.get("failing_checks"),
        };
        let batch_id: Option<String> = match &req.batch_id {
            Some(v) => v.clone(),
            None => row.get("batch_id"),
        };
        let failure_card_json: Option<String> = match &req.failure_card {
            Some(card) => serde_json::to_string(card).ok(),
            None => row.get("failure_card"),
        };
        let res = sqlx::query(
            "UPDATE land_queue
             SET state = ?, rebased_head = ?, patch_id = ?, reason = ?,
                 failing_checks = ?, failure_card = ?, batch_id = ?, updated_at = ?
             WHERE id = ?
               AND state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked')",
        )
        .bind(req.state.as_str())
        .bind(&rebased_head)
        .bind(&patch_id)
        .bind(&reason)
        .bind(&failing_checks_json)
        .bind(&failure_card_json)
        .bind(&batch_id)
        .bind(&stamp)
        .bind(req.id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn classify_land_queue_head_guard_miss(
        &self,
        conn: &mut SqliteConnection,
        entry_id: i64,
    ) -> Result<LandQueueHeadGuardOutcome> {
        let existing = sqlx::query(
            "SELECT state, queued_head, rebased_head
             FROM land_queue WHERE id = ?",
        )
        .bind(entry_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some(row) = existing else {
            return Ok(LandQueueHeadGuardOutcome::NotActive);
        };
        let cur_state: String = row.get("state");
        if !order_up_core::land_queue::LandQueueState::parse(&cur_state)
            .is_some_and(|s| s.is_active())
        {
            return Ok(LandQueueHeadGuardOutcome::NotActive);
        }
        let queued_head: String = row.get("queued_head");
        let existing_rebased_head: Option<String> = row.get("rebased_head");
        let actual_effective_head = existing_rebased_head
            .as_deref()
            .unwrap_or(&queued_head)
            .to_owned();
        Ok(LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        })
    }

    /// Atomically transitions an active `land_queue` row ONLY when its current effective
    /// head (`COALESCE(rebased_head, queued_head)`) equals `expected_effective_head`.
    /// Distinguishes missing/terminal rows (`NotActive`) from live effective-head drift
    /// (`EffectiveHeadMismatch`) without mutating the row on mismatch.
    pub async fn update_land_queue_state_if_effective_head(
        &self,
        conn: &mut SqliteConnection,
        req: &UpdateLandQueueStateRequest,
        expected_effective_head: &str,
        now: OffsetDateTime,
    ) -> Result<LandQueueHeadGuardOutcome> {
        let stamp = format_utc_seconds(now);
        let existing = sqlx::query(
            "SELECT state, queued_head, rebased_head, patch_id, reason, failing_checks, failure_card, batch_id
             FROM land_queue WHERE id = ?",
        )
        .bind(req.id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some(row) = existing else {
            return Ok(LandQueueHeadGuardOutcome::NotActive);
        };
        let cur_state: String = row.get("state");
        if !order_up_core::land_queue::LandQueueState::parse(&cur_state)
            .is_some_and(|s| s.is_active())
        {
            return Ok(LandQueueHeadGuardOutcome::NotActive);
        }
        let queued_head: String = row.get("queued_head");
        let existing_rebased_head: Option<String> = row.get("rebased_head");
        let actual_effective_head = existing_rebased_head.as_deref().unwrap_or(&queued_head);
        if actual_effective_head != expected_effective_head {
            return Ok(LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head: actual_effective_head.to_owned(),
            });
        }
        let rebased_head: Option<String> = req.rebased_head.clone().or(existing_rebased_head);
        let existing_patch_id: Option<String> = row
            .get::<Option<String>, _>("patch_id")
            .filter(|s| !s.is_empty());
        let patch_id: Option<String> =
            existing_patch_id.or_else(|| req.patch_id.clone().filter(|s| !s.is_empty()));
        let reason: String = req.reason.clone().unwrap_or_else(|| row.get("reason"));
        let failing_checks_json: String = match &req.failing_checks {
            Some(list) => serde_json::to_string(list).unwrap_or_else(|_| "[]".into()),
            None => row.get("failing_checks"),
        };
        let batch_id: Option<String> = match &req.batch_id {
            Some(v) => v.clone(),
            None => row.get("batch_id"),
        };
        let failure_card_json: Option<String> = match &req.failure_card {
            Some(card) => serde_json::to_string(card).ok(),
            None => row.get("failure_card"),
        };
        let res = sqlx::query(
            "UPDATE land_queue
             SET state = ?, rebased_head = ?, patch_id = ?, reason = ?,
                 failing_checks = ?, failure_card = ?, batch_id = ?, updated_at = ?
             WHERE id = ?
               AND state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked')
               AND COALESCE(rebased_head, queued_head) = ?",
        )
        .bind(req.state.as_str())
        .bind(&rebased_head)
        .bind(&patch_id)
        .bind(&reason)
        .bind(&failing_checks_json)
        .bind(&failure_card_json)
        .bind(&batch_id)
        .bind(&stamp)
        .bind(req.id)
        .bind(expected_effective_head)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            return Ok(LandQueueHeadGuardOutcome::Updated);
        }
        self.classify_land_queue_head_guard_miss(conn, req.id).await
    }

    /// Atomically writes `settings[key] = value` ONLY when `land_queue[entry_id]` is
    /// still active and `COALESCE(rebased_head, queued_head) = expected_effective_head`.
    pub async fn set_setting_if_land_queue_effective_head(
        &self,
        conn: &mut SqliteConnection,
        entry_id: i64,
        expected_effective_head: &str,
        key: &str,
        value: &Value,
    ) -> Result<LandQueueHeadGuardOutcome> {
        let raw = serde_json::to_string(value)
            .map_err(|e| OrderUpError::InvalidData(format!("encode setting `{key}`: {e}")))?;
        let res = sqlx::query(
            "INSERT OR REPLACE INTO settings (key, value)
             SELECT ?, ?
             WHERE EXISTS (
                 SELECT 1
                 FROM land_queue
                 WHERE id = ?
                   AND state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked')
                   AND COALESCE(rebased_head, queued_head) = ?
             )",
        )
        .bind(key)
        .bind(raw)
        .bind(entry_id)
        .bind(expected_effective_head)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            return Ok(LandQueueHeadGuardOutcome::Updated);
        }
        self.classify_land_queue_head_guard_miss(conn, entry_id)
            .await
    }

    pub async fn cancel_land_pr(
        &self,
        conn: &mut SqliteConnection,
        repository: &str,
        pr_number: u64,
        reason: &str,
        now: OffsetDateTime,
    ) -> Result<Option<order_up_core::land_queue::LandQueueEntry>> {
        let row = sqlx::query(
            "SELECT id, repository, target_id, pr_number, pr_url, branch, base_branch,
                    queued_head, rebased_head, patch_id, run_id, state, reason,
                    failing_checks, failure_card, batch_id, queued_by, queued_at, updated_at,
                    depends_on_pr, stack_base
             FROM land_queue
             WHERE lower(repository) = lower(?) AND pr_number = ?
               AND state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked')
             ORDER BY id DESC LIMIT 1",
        )
        .bind(repository)
        .bind(pr_number as i64)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let mut entry = land_queue_from_row(&row);
        let stamp = format_utc_seconds(now);
        sqlx::query(
            "UPDATE land_queue SET state = 'cancelled', reason = ?, updated_at = ? WHERE id = ?",
        )
        .bind(reason)
        .bind(&stamp)
        .bind(entry.id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        let _ = self
            .invalidate_speculative_lanes_for_entry(
                conn,
                entry.id,
                "Cancelled from land queue.",
                now,
            )
            .await;
        entry.state = order_up_core::land_queue::LandQueueState::Cancelled;
        entry.reason = reason.to_owned();
        entry.updated_at = stamp;
        Ok(Some(entry))
    }

    pub async fn get_land_queue_entry(
        &self,
        pool: &sqlx::SqlitePool,
        id: i64,
    ) -> Result<Option<order_up_core::land_queue::LandQueueEntry>> {
        let row = sqlx::query(
            "SELECT id, repository, target_id, pr_number, pr_url, branch, base_branch,
                    queued_head, rebased_head, patch_id, run_id, state, reason,
                    failing_checks, failure_card, batch_id, queued_by, queued_at, updated_at,
                    depends_on_pr, stack_base
             FROM land_queue
             WHERE id = ?",
        )
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.as_ref().map(land_queue_from_row))
    }

    pub async fn active_land_queue(
        &self,
        pool: &sqlx::SqlitePool,
    ) -> Result<Vec<order_up_core::land_queue::LandQueueEntry>> {
        let rows = sqlx::query(
            "SELECT id, repository, target_id, pr_number, pr_url, branch, base_branch,
                    queued_head, rebased_head, patch_id, run_id, state, reason,
                    failing_checks, failure_card, batch_id, queued_by, queued_at, updated_at,
                    depends_on_pr, stack_base
             FROM land_queue
             WHERE state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked')
             ORDER BY id ASC",
        )
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(land_queue_from_row).collect())
    }

    /// Most recent entry (any state) for a PR; used to evaluate stack parents.
    pub async fn latest_land_entry_for_pr(
        &self,
        pool: &sqlx::SqlitePool,
        repository: &str,
        pr_number: u64,
    ) -> Result<Option<order_up_core::land_queue::LandQueueEntry>> {
        let row = sqlx::query(
            "SELECT id, repository, target_id, pr_number, pr_url, branch, base_branch,
                    queued_head, rebased_head, patch_id, run_id, state, reason,
                    failing_checks, batch_id, queued_by, queued_at, updated_at,
                    depends_on_pr, stack_base
             FROM land_queue
             WHERE lower(repository) = lower(?) AND pr_number = ?
             ORDER BY id DESC LIMIT 1",
        )
        .bind(repository)
        .bind(pr_number as i64)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.as_ref().map(land_queue_from_row))
    }

    /// Resume a `blocked` stack child: retarget bookkeeping to the default branch and
    /// return it to `queued` with the parent head it was stacked on.
    #[allow(clippy::too_many_arguments)]
    pub async fn resume_blocked_land_entry(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
        base_branch: &str,
        queued_head: &str,
        stack_base: Option<&str>,
        reason: &str,
        now: OffsetDateTime,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE land_queue
             SET state = 'queued', base_branch = ?, queued_head = ?, stack_base = ?,
                 rebased_head = NULL, reason = ?, updated_at = ?
             WHERE id = ? AND state = 'blocked'",
        )
        .bind(base_branch)
        .bind(queued_head)
        .bind(stack_base)
        .bind(reason)
        .bind(format_utc_seconds(now))
        .bind(id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn recent_dequeued_land_queue(
        &self,
        pool: &sqlx::SqlitePool,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::LandQueueEntry>> {
        let rows = sqlx::query(
            "SELECT id, repository, target_id, pr_number, pr_url, branch, base_branch,
                    queued_head, rebased_head, patch_id, run_id, state, reason,
                    failing_checks, failure_card, batch_id, queued_by, queued_at, updated_at,
                    depends_on_pr, stack_base
             FROM land_queue
             WHERE state = 'dequeued'
             ORDER BY id DESC
             LIMIT ?",
        )
        .bind(limit.clamp(1, 100))
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(land_queue_from_row).collect())
    }

    /// Compare-and-set revival of a `dequeued` row back to `queued` for authorized
    /// recovery, atomically enforcing and incrementing the durable recovery counter
    /// in the same SQLite transaction so a crash cannot separate them.
    ///
    /// Returns:
    /// - `Ok(Some(new_count))` when the row was revived and the counter incremented,
    /// - `Ok(None)` when the CAS did not match (no longer newest, not dequeued,
    ///   heads moved, or another entry is active),
    /// - `Err(OrderUpError::InvalidInput(_))` when `max_recoveries` was already reached.
    #[allow(clippy::too_many_arguments)]
    pub async fn requeue_dequeued_land_entry(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
        queued_head: &str,
        rebased_head: &str,
        reason: &str,
        max_recoveries: u32,
        now: OffsetDateTime,
    ) -> Result<Option<u32>> {
        let Some((repo, number, run_id)) = sqlx::query_as::<_, (String, i64, Option<String>)>(
            "SELECT repository,pr_number,run_id FROM land_queue WHERE id=? AND state='dequeued'",
        )
        .bind(id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
        else {
            return Ok(None);
        };
        if Self::landing_blocked_by_close(conn, &repo, number, run_id.as_deref()).await? {
            return Ok(None);
        }
        let requests_key = format!("land_merge_recovery_requests:{id}");
        let raw_used: Option<String> =
            sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
                .bind(&requests_key)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        let used: u32 = raw_used
            .as_deref()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .and_then(|v| v.as_u64())
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);
        if used >= max_recoveries {
            return Err(OrderUpError::InvalidInput(format!(
                "Recovery limit reached ({used} of {max_recoveries}). A person must inspect the PR and queue it again."
            )));
        }
        let stamp = format_utc_seconds(now);
        let res = sqlx::query(
            "UPDATE land_queue
             SET state = 'queued', reason = ?, failing_checks = '[]', failure_card = NULL,
                 batch_id = NULL, updated_at = ?
             WHERE id = ? AND state = 'dequeued' AND queued_head = ? AND rebased_head = ?
               AND id = (SELECT MAX(l.id) FROM land_queue l
                         WHERE lower(l.repository) = lower(land_queue.repository)
                           AND l.pr_number = land_queue.pr_number)
               AND NOT EXISTS (SELECT 1 FROM land_queue o
                               WHERE lower(o.repository) = lower(land_queue.repository)
                                 AND o.pr_number = land_queue.pr_number AND o.id != land_queue.id
                                 AND o.state IN ('queued', 'rebasing', 'verifying',
                                                 'waiting_checks', 'merging', 'blocked'))",
        )
        .bind(reason)
        .bind(&stamp)
        .bind(id)
        .bind(queued_head)
        .bind(rebased_head)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Ok(None);
        }
        let next_count = used + 1;
        self.set_setting(conn, &requests_key, &json!(next_count))
            .await?;
        Ok(Some(next_count))
    }

    /// Transitions a `dequeued` land-queue row to `merged` or `cancelled` once GitHub confirms
    /// the PR was merged or closed outside the queue.
    pub async fn reconcile_dequeued_land_entry(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
        new_state: order_up_core::land_queue::LandQueueState,
        rebased_head: Option<&str>,
        reason: &str,
        now: OffsetDateTime,
    ) -> Result<bool> {
        use order_up_core::land_queue::LandQueueState;
        if !matches!(
            new_state,
            LandQueueState::Merged | LandQueueState::Cancelled
        ) {
            return Ok(false);
        }
        let stamp = format_utc_seconds(now);
        let res = sqlx::query(
            "UPDATE land_queue
             SET state = ?,
                 rebased_head = COALESCE(?, rebased_head),
                 reason = ?,
                 updated_at = ?
             WHERE id = ?
               AND state = 'dequeued'",
        )
        .bind(new_state.as_str())
        .bind(rebased_head)
        .bind(reason)
        .bind(&stamp)
        .bind(id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn record_speculative_lane(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordSpeculativeLaneRequest,
        now: OffsetDateTime,
    ) -> Result<Option<i64>> {
        let cur_state: Option<String> =
            sqlx::query_scalar("SELECT state FROM land_queue WHERE id = ?")
                .bind(req.entry_id)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        if cur_state.as_deref() != Some("verifying") {
            return Ok(None);
        }
        let stamp = format_utc_seconds(now);
        let preds_json =
            serde_json::to_string(&req.predecessor_entry_ids).unwrap_or_else(|_| "[]".into());
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO land_speculative_lanes
             (train_id, entry_id, repository, pr_number, lane_index, base_sha, queued_head,
              speculative_head, speculative_tree, policy_hash, predecessor_entry_ids, state,
              detail, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'verifying', ?, ?, ?)
             RETURNING id",
        )
        .bind(&req.train_id)
        .bind(req.entry_id)
        .bind(&req.repository)
        .bind(req.pr_number as i64)
        .bind(req.lane_index as i64)
        .bind(&req.base_sha)
        .bind(&req.queued_head)
        .bind(&req.speculative_head)
        .bind(&req.speculative_tree)
        .bind(&req.policy_hash)
        .bind(&preds_json)
        .bind(&req.detail)
        .bind(&stamp)
        .bind(&stamp)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(Some(id))
    }

    pub async fn update_speculative_lane_state(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
        state: order_up_core::land_queue::SpeculativeLaneState,
        detail: &str,
        now: OffsetDateTime,
    ) -> Result<bool> {
        use order_up_core::land_queue::SpeculativeLaneState;
        let stamp = format_utc_seconds(now);
        let res = match state {
            SpeculativeLaneState::Invalidated => {
                // Allow transitioning `failed` -> `invalidated` too when an upstream lane
                // failed after a downstream lane already logged a failure out of order.
                sqlx::query(
                    "UPDATE land_speculative_lanes
                     SET state = ?, detail = ?, updated_at = ?
                     WHERE id = ? AND state IN ('verifying', 'passed', 'failed')",
                )
                .bind(state.as_str())
                .bind(detail)
                .bind(&stamp)
                .bind(id)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?
            }
            SpeculativeLaneState::Passed | SpeculativeLaneState::Promoted => {
                // Never mark a speculative lane `passed`/`promoted` if its parent `land_queue`
                // entry was concurrently cancelled or settled.
                sqlx::query(
                    "UPDATE land_speculative_lanes
                     SET state = ?, detail = ?, updated_at = ?
                     WHERE id = ?
                       AND state IN ('verifying', 'passed')
                       AND EXISTS(
                           SELECT 1 FROM land_queue
                           WHERE land_queue.id = land_speculative_lanes.entry_id
                             AND land_queue.state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging')
                       )",
                )
                .bind(state.as_str())
                .bind(detail)
                .bind(&stamp)
                .bind(id)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?
            }
            _ => sqlx::query(
                "UPDATE land_speculative_lanes
                 SET state = ?, detail = ?, updated_at = ?
                 WHERE id = ? AND state IN ('verifying', 'passed')",
            )
            .bind(state.as_str())
            .bind(detail)
            .bind(&stamp)
            .bind(id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?,
        };
        Ok(res.rows_affected() > 0)
    }

    pub async fn invalidate_speculative_lanes_for_entry(
        &self,
        conn: &mut SqliteConnection,
        entry_id: i64,
        detail: &str,
        now: OffsetDateTime,
    ) -> Result<u64> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'land_speculative_lanes')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(0);
        }
        let stamp = format_utc_seconds(now);
        let res = sqlx::query(
            "UPDATE land_speculative_lanes
             SET state = 'invalidated', detail = ?, updated_at = ?
             WHERE entry_id = ? AND state IN ('verifying', 'passed')",
        )
        .bind(detail)
        .bind(&stamp)
        .bind(entry_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn invalidate_interrupted_speculative_lanes(
        &self,
        conn: &mut SqliteConnection,
        detail: &str,
        now: OffsetDateTime,
    ) -> Result<u64> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'land_speculative_lanes')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(0);
        }
        let stamp = format_utc_seconds(now);
        let res = sqlx::query(
            "UPDATE land_speculative_lanes
             SET state = 'invalidated', detail = ?, updated_at = ?
             WHERE state = 'verifying'",
        )
        .bind(detail)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn invalidate_interrupted_speculative_lanes_for_repo(
        &self,
        conn: &mut SqliteConnection,
        repository: &str,
        detail: &str,
        now: OffsetDateTime,
    ) -> Result<u64> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'land_speculative_lanes')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(0);
        }
        let stamp = format_utc_seconds(now);
        let res = sqlx::query(
            "UPDATE land_speculative_lanes
             SET state = 'invalidated', detail = ?, updated_at = ?
             WHERE state = 'verifying' AND lower(repository) = lower(?)",
        )
        .bind(detail)
        .bind(&stamp)
        .bind(repository)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn latest_passed_speculative_lane(
        &self,
        pool: &sqlx::SqlitePool,
        entry_id: i64,
    ) -> Result<Option<order_up_core::land_queue::SpeculativeLaneRecord>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'land_speculative_lanes')",
        )
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT id, train_id, entry_id, repository, pr_number, lane_index, base_sha,
                    queued_head, speculative_head, speculative_tree, policy_hash,
                    predecessor_entry_ids, state, detail, created_at, updated_at
             FROM land_speculative_lanes
             WHERE entry_id = ? AND state = 'passed'
             ORDER BY id DESC
             LIMIT 1",
        )
        .bind(entry_id)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        Ok(row.as_ref().map(speculative_lane_from_row))
    }

    /// Persists one trusted verification receipt into `verification_receipts`
    /// (`0011_compatible_verification_receipts`; returns `Ok(None)` on pre-0011 DBs).
    pub async fn record_verification_receipt(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordVerificationReceiptRequest,
        now: OffsetDateTime,
    ) -> Result<Option<i64>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'verification_receipts')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(None);
        }
        let target_id = req.target_id.trim();
        let repository = req.repository.trim();
        let base_sha = req.base_sha.trim();
        let commit_sha = req.commit_sha.trim();
        let tree_sha = req.tree_sha.trim();
        let policy_hash = req.policy_hash.trim();
        let profile_hash = req.profile_hash.trim();
        if target_id.is_empty()
            || repository.is_empty()
            || base_sha.is_empty()
            || commit_sha.is_empty()
            || tree_sha.is_empty()
            || policy_hash.is_empty()
            || profile_hash.is_empty()
        {
            return Err(OrderUpError::InvalidInput(
                "verification receipt requires non-empty target_id, repository, base_sha, commit_sha, tree_sha, policy_hash, and profile_hash".to_owned(),
            ));
        }
        let stamp = format_utc_seconds(now);
        let changed_paths_json =
            serde_json::to_string(&req.changed_paths).unwrap_or_else(|_| "[]".into());
        let passed_stages_json =
            serde_json::to_string(&req.passed_stages).unwrap_or_else(|_| "[]".into());
        let scope_json = if req.scope_json.trim().is_empty() {
            "{}".to_owned()
        } else {
            req.scope_json.clone()
        };
        let patch_id = req
            .patch_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let run_id = req
            .run_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let pr_number = req.pr_number.map(|n| n as i64);
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO verification_receipts
             (target_id, repository, base_sha, commit_sha, tree_sha, policy_hash, profile_hash,
              tier, source, patch_id, changed_paths_json, passed_stages_json, scope_json,
              run_id, pr_number, verified_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             RETURNING id",
        )
        .bind(target_id)
        .bind(repository)
        .bind(base_sha)
        .bind(commit_sha)
        .bind(tree_sha)
        .bind(policy_hash)
        .bind(profile_hash)
        .bind(req.tier.as_str())
        .bind(req.source.as_str())
        .bind(patch_id)
        .bind(&changed_paths_json)
        .bind(&passed_stages_json)
        .bind(&scope_json)
        .bind(run_id)
        .bind(pr_number)
        .bind(&stamp)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(Some(id))
    }

    /// Returns the strongest/most-recent matching verification receipt for the exact
    /// `(target_id, base_sha, tree_sha, policy_hash, profile_hash)` tuple.
    pub async fn latest_verification_receipt(
        &self,
        pool: &sqlx::SqlitePool,
        target_id: &str,
        base_sha: &str,
        tree_sha: &str,
        policy_hash: &str,
        profile_hash: &str,
    ) -> Result<Option<order_up_core::land_queue::VerificationReceipt>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'verification_receipts')",
        )
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT id, target_id, repository, base_sha, commit_sha, tree_sha, policy_hash,
                    profile_hash, tier, source, patch_id, changed_paths_json, passed_stages_json,
                    scope_json, run_id, pr_number, verified_at
             FROM verification_receipts
             WHERE target_id = ?
               AND base_sha = ?
               AND tree_sha = ?
               AND policy_hash = ?
               AND profile_hash = ?
             ORDER BY CASE tier WHEN 'full' THEN 2 ELSE 1 END DESC, id DESC
             LIMIT 1",
        )
        .bind(target_id)
        .bind(base_sha)
        .bind(tree_sha)
        .bind(policy_hash)
        .bind(profile_hash)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        row.as_ref().map(verification_receipt_from_row).transpose()
    }

    /// Persists one batch of per-phase verification durations and skipped-phase rows into
    /// `verification_phase_telemetry` (`0014_compatible_phase_telemetry`; returns `Ok(0)` on
    /// pre-0014 databases).
    ///
    /// Caps each batch to [`MAX_PHASE_TELEMETRY_BATCH`] entries and prunes rows older than
    /// [`PHASE_TELEMETRY_RETENTION_DAYS`] or beyond [`MAX_PHASE_TELEMETRY_ROWS`] so summary
    /// and Prometheus metrics queries stay bounded.
    pub async fn record_phase_telemetry(
        &self,
        conn: &mut SqliteConnection,
        entries: &[RecordPhaseTelemetryRequest],
        now: OffsetDateTime,
    ) -> Result<u64> {
        if entries.is_empty() {
            return Ok(0);
        }
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'verification_phase_telemetry')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(0);
        }
        let stamp = format_utc_seconds(now);
        let mut inserted = 0u64;
        for entry in entries.iter().take(MAX_PHASE_TELEMETRY_BATCH) {
            let target_id = entry.target_id.trim();
            let repository = entry.repository.trim();
            let tier = entry.tier.trim();
            let stage_key = entry.stage_key.trim();
            let phase_name = entry.phase_name.trim();
            if target_id.is_empty()
                || repository.is_empty()
                || tier.is_empty()
                || stage_key.is_empty()
                || phase_name.is_empty()
            {
                return Err(OrderUpError::InvalidInput(
                    "phase telemetry requires non-empty target_id, repository, tier, stage_key, and phase_name".to_owned(),
                ));
            }
            let skip_reason = entry
                .skip_reason
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.chars().take(256).collect::<String>());
            let run_id = entry
                .run_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let head_sha = entry
                .head_sha
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let pr_number = entry.pr_number.map(|n| n as i64);
            let duration_ms = entry.duration_ms.min(i64::MAX as u64) as i64;
            sqlx::query(
                "INSERT INTO verification_phase_telemetry
                 (target_id, repository, source, tier, stage_key, phase_name, outcome,
                  duration_ms, skip_reason, run_id, pr_number, head_sha, recorded_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(target_id)
            .bind(repository)
            .bind(entry.source.as_str())
            .bind(tier)
            .bind(stage_key)
            .bind(phase_name)
            .bind(entry.outcome.as_str())
            .bind(duration_ms)
            .bind(skip_reason)
            .bind(run_id)
            .bind(pr_number)
            .bind(head_sha)
            .bind(&stamp)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
            inserted += 1;
        }
        Self::prune_phase_telemetry_with_limits(
            conn,
            now,
            PHASE_TELEMETRY_RETENTION_DAYS,
            MAX_PHASE_TELEMETRY_ROWS,
        )
        .await?;
        Ok(inserted)
    }

    /// Prunes rows in `verification_phase_telemetry` older than `retention_days` or
    /// exceeding the newest `max_rows` rows.
    pub async fn prune_phase_telemetry_with_limits(
        conn: &mut SqliteConnection,
        now: OffsetDateTime,
        retention_days: i64,
        max_rows: i64,
    ) -> Result<u64> {
        let mut deleted = 0u64;
        if retention_days > 0 {
            let cutoff = format_utc_seconds(now - time::Duration::days(retention_days));
            let res = sqlx::query("DELETE FROM verification_phase_telemetry WHERE recorded_at < ?")
                .bind(&cutoff)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
            deleted = deleted.saturating_add(res.rows_affected());
        }
        if max_rows > 0 {
            let res = sqlx::query(
                "DELETE FROM verification_phase_telemetry
                 WHERE id <= (
                     SELECT id FROM verification_phase_telemetry
                     ORDER BY id DESC
                     LIMIT 1 OFFSET ?
                 )",
            )
            .bind(max_rows)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
            deleted = deleted.saturating_add(res.rows_affected());
        }
        Ok(deleted)
    }

    /// Persists one structured work lesson into `work_lessons` (idempotent when a
    /// deterministic `id` is supplied; no-op on pre-0007 databases).
    pub async fn record_work_lesson(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordWorkLessonRequest,
        now: OffsetDateTime,
    ) -> Result<String> {
        let target_id = req.target_id.trim();
        if target_id.is_empty() {
            return Err(OrderUpError::InvalidInput(
                "work lesson target_id must not be empty".to_owned(),
            ));
        }
        let source_kind = order_up_core::lessons::LessonSourceKind::parse(&req.source_kind)
            .ok_or_else(|| {
                OrderUpError::InvalidInput(format!(
                    "invalid work lesson source_kind `{}`",
                    req.source_kind
                ))
            })?;
        let explicitness = order_up_core::lessons::LessonExplicitness::parse(&req.explicitness)
            .ok_or_else(|| {
                OrderUpError::InvalidInput(format!(
                    "invalid work lesson explicitness `{}`",
                    req.explicitness
                ))
            })?;
        let scope = order_up_core::lessons::LessonScope::parse(&req.scope).ok_or_else(|| {
            OrderUpError::InvalidInput(format!("invalid work lesson scope `{}`", req.scope))
        })?;
        let summary = req.summary.trim();
        if summary.is_empty() {
            return Err(OrderUpError::InvalidInput(
                "work lesson summary must not be empty".to_owned(),
            ));
        }
        let rule_ref = match req
            .rule_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(r) if r.chars().count() > 200 => {
                return Err(OrderUpError::InvalidInput(
                    "work lesson rule_ref must be at most 200 characters".to_owned(),
                ));
            }
            other => other,
        };
        let file_path = req
            .file_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let id = req
            .id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let created_at = req
            .created_at
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format_utc_seconds(now));

        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'work_lessons')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(id);
        }

        sqlx::query(
            "INSERT OR IGNORE INTO work_lessons
             (id, target_id, run_id, attempt, issue_ref, pr_url, source_kind,
              explicitness, scope, rule_ref, repeat_violation,
              deterministic_check_candidate, summary, file_path, area, created_at, consolidated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)",
        )
        .bind(&id)
        .bind(target_id)
        .bind(
            req.run_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        )
        .bind(req.attempt)
        .bind(
            req.issue_ref
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        )
        .bind(
            req.pr_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        )
        .bind(source_kind.as_str())
        .bind(explicitness.as_str())
        .bind(scope.as_str())
        .bind(rule_ref)
        .bind(i64::from(req.repeat_violation))
        .bind(i64::from(req.deterministic_check_candidate))
        .bind(summary)
        .bind(file_path)
        .bind(req.area.as_deref())
        .bind(&created_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        Ok(id)
    }

    /// Persists a batch of work lessons inside the caller's active transaction.
    pub async fn record_work_lessons(
        &self,
        conn: &mut SqliteConnection,
        reqs: &[RecordWorkLessonRequest],
        now: OffsetDateTime,
    ) -> Result<Vec<String>> {
        let mut ids = Vec::with_capacity(reqs.len());
        for req in reqs {
            ids.push(self.record_work_lesson(conn, req, now).await?);
        }
        Ok(ids)
    }

    /// Marks the given work-lesson IDs as consolidated idempotently (`WHERE consolidated_at IS NULL`).
    /// Returns the number of rows newly stamped (0 on empty input or pre-0007 databases).
    pub async fn mark_work_lessons_consolidated(
        &self,
        conn: &mut SqliteConnection,
        lesson_ids: &[String],
        consolidated_at: Option<&str>,
        now: OffsetDateTime,
    ) -> Result<u64> {
        let mut unique_ids = Vec::with_capacity(lesson_ids.len());
        let mut seen = HashSet::with_capacity(lesson_ids.len());
        for raw in lesson_ids {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && seen.insert(trimmed) {
                unique_ids.push(trimmed);
            }
        }
        if unique_ids.is_empty() {
            return Ok(0);
        }
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'work_lessons')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(0);
        }
        let stamp = consolidated_at
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format_utc_seconds(now));

        let mut updated = 0u64;
        for id in unique_ids {
            let res = sqlx::query(
                "UPDATE work_lessons
                 SET consolidated_at = ?
                 WHERE id = ? AND consolidated_at IS NULL",
            )
            .bind(&stamp)
            .bind(id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
            updated = updated.saturating_add(res.rows_affected());
        }
        Ok(updated)
    }

    /// Reads `runs.task_spec` inside the caller's active transaction and stamps any
    /// `skill-consolidate` `lesson_ids` as consolidated atomically with the merge.
    pub async fn mark_run_consolidated_lessons_on_merge(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        consolidated_at: Option<&str>,
        now: OffsetDateTime,
    ) -> Result<u64> {
        let task_spec: Option<String> =
            sqlx::query_scalar("SELECT task_spec FROM runs WHERE id = ?")
                .bind(run_id)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?
                .flatten();
        let lesson_ids = order_up_core::lessons::skill_consolidate_lesson_ids(task_spec.as_deref());
        if lesson_ids.is_empty() {
            return Ok(0);
        }
        self.mark_work_lessons_consolidated(conn, &lesson_ids, consolidated_at, now)
            .await
    }

    /// Reads structured work lessons through the controller store's read pool.
    pub async fn list_work_lessons(
        &self,
        pool: &sqlx::SqlitePool,
        target_id: Option<&str>,
        unconsolidated_only: bool,
        limit: i64,
    ) -> Result<Vec<WorkLesson>> {
        let mut conn = pool.acquire().await.map_err(db_err)?;
        self.read
            .list_work_lessons(&mut conn, target_id, unconsolidated_only, limit)
            .await
    }

    /// Summarizes structured work lessons through the controller store's read pool.
    pub async fn summarize_work_lessons(
        &self,
        pool: &sqlx::SqlitePool,
        target_id: Option<&str>,
        unconsolidated_only: bool,
    ) -> Result<WorkLessonSummary> {
        let mut conn = pool.acquire().await.map_err(db_err)?;
        self.read
            .summarize_work_lessons(&mut conn, target_id, unconsolidated_only)
            .await
    }

    /// Persists one per-session token usage & churn telemetry row into `session_usage`
    /// (idempotent upsert by `id`; no-op on pre-0012 databases).
    pub async fn record_session_usage(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordSessionUsageRequest,
        now: OffsetDateTime,
    ) -> Result<String> {
        let target_id = req.target_id.trim();
        if target_id.is_empty() {
            return Err(OrderUpError::InvalidInput(
                "session usage target_id must not be empty".to_owned(),
            ));
        }
        let run_id = req.run_id.trim();
        if run_id.is_empty() {
            return Err(OrderUpError::InvalidInput(
                "session usage run_id must not be empty".to_owned(),
            ));
        }
        if !matches!(
            req.role.as_str(),
            "implement" | "review" | "second-review" | "tie-breaker" | "advisor" | "recon"
        ) {
            return Err(OrderUpError::InvalidInput(format!(
                "invalid session usage role `{}`",
                req.role
            )));
        }
        let provider = req.provider.trim();
        let model = req.model.trim();
        if provider.is_empty() || model.is_empty() {
            return Err(OrderUpError::InvalidInput(
                "session usage provider and model must not be empty".to_owned(),
            ));
        }
        let rating = match req
            .efficiency_rating
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(r) => Some(
                order_up_core::usage::EfficiencyRating::parse(r)
                    .ok_or_else(|| {
                        OrderUpError::InvalidInput(format!(
                            "invalid session usage efficiency_rating `{r}`"
                        ))
                    })?
                    .as_str(),
            ),
            None => None,
        };
        let cost_usd = if req.cost_usd.is_finite() && req.cost_usd >= 0.0 {
            req.cost_usd
        } else {
            0.0
        };
        let total_tokens = if req.total_tokens > 0 {
            req.total_tokens
        } else {
            req.input_tokens
                .saturating_add(req.output_tokens)
                .saturating_add(req.cached_tokens)
                .saturating_add(req.cache_write_tokens)
        };
        let id = req
            .id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("{run_id}:{}:{}:{}", req.attempt, req.role, Uuid::new_v4()));
        let created_at = req
            .created_at
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format_utc_seconds(now));

        let (has_table, has_turn_usage): (bool, bool) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'session_usage'),
                    EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'job_turn_usage')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(id);
        }

        // The original primary review observation is immutable. Check on the
        // sole writer, not only in the recovering reader. Other roles (notably
        // incremental coding telemetry) still update their own observations.
        if req.id.is_some() {
            if let Some(old) = self
                .read
                .session_usage_by_id(conn, &id)
                .await?
                .filter(|row| row.role == "review" || req.role == "review")
            {
                if old.run_id != run_id
                    || old.attempt != req.attempt
                    || old.target_id != target_id
                    || old.role != req.role
                    || old.provider != provider
                    || old.model != model
                    || old.input_tokens != req.input_tokens
                    || old.output_tokens != req.output_tokens
                    || old.cached_tokens != req.cached_tokens
                    || old.cache_write_tokens != req.cache_write_tokens
                    || old.total_tokens != total_tokens
                    || old.cost_usd != cost_usd
                {
                    return Err(OrderUpError::Conflict(
                        "Conflicting review session usage".into(),
                    ));
                }
                return Ok(id);
            }
        }

        sqlx::query(
            "INSERT OR REPLACE INTO session_usage
             (id, target_id, run_id, attempt, role, provider, model,
              input_tokens, output_tokens, cached_tokens, cache_write_tokens, total_tokens,
              cost_usd, duration_secs, tool_calls, tool_errors, repeated_file_reads,
              files_changed, insertions, deletions, efficiency_rating, efficiency_suggestions, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&id)
        .bind(target_id)
        .bind(run_id)
        .bind(req.attempt)
        .bind(&req.role)
        .bind(provider)
        .bind(model)
        .bind(req.input_tokens.min(i64::MAX as u64) as i64)
        .bind(req.output_tokens.min(i64::MAX as u64) as i64)
        .bind(req.cached_tokens.min(i64::MAX as u64) as i64)
        .bind(req.cache_write_tokens.min(i64::MAX as u64) as i64)
        .bind(total_tokens.min(i64::MAX as u64) as i64)
        .bind(cost_usd)
        .bind(req.duration_secs.map(|s| s.min(i64::MAX as u64) as i64))
        .bind(req.tool_calls.min(i64::MAX as u64) as i64)
        .bind(req.tool_errors.min(i64::MAX as u64) as i64)
        .bind(req.repeated_file_reads.min(i64::MAX as u64) as i64)
        .bind(req.files_changed.min(i64::MAX as u64) as i64)
        .bind(req.insertions.min(i64::MAX as u64) as i64)
        .bind(req.deletions.min(i64::MAX as u64) as i64)
        .bind(rating)
        .bind(req.efficiency_suggestions.min(i64::MAX as u64) as i64)
        .bind(&created_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        if has_turn_usage {
            crate::controller_events::job_usage::refresh(conn, &id).await?;
        }
        Ok(id)
    }

    /// Reads recorded session usage rows for one run+attempt through the read pool.
    pub async fn run_session_usage(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
        attempt: i64,
    ) -> Result<Vec<order_up_core::usage::SessionUsageRecord>> {
        let mut conn = pool.acquire().await.map_err(db_err)?;
        self.read
            .list_session_usage(&mut conn, Some(run_id), Some(attempt), None, 50)
            .await
    }

    /// Counts non-passing quick/full verification rounds for `run_id` across attempts.
    pub async fn count_failed_verification_rounds(
        &self,
        pool: &sqlx::SqlitePool,
        run_id: &str,
    ) -> Result<u64> {
        let mut conn = pool.acquire().await.map_err(db_err)?;
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM rounds
             WHERE run_id = ? AND kind IN ('quick', 'full') AND outcome IS NOT NULL AND outcome != 'pass'",
        )
        .bind(run_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(count.max(0) as u64)
    }
}

pub(crate) fn speculative_lane_from_row(
    r: &sqlx::sqlite::SqliteRow,
) -> order_up_core::land_queue::SpeculativeLaneRecord {
    let preds_raw: String = r.get("predecessor_entry_ids");
    let predecessor_entry_ids: Vec<i64> = serde_json::from_str(&preds_raw).unwrap_or_default();
    let state_raw: String = r.get("state");
    let pr_number: i64 = r.get("pr_number");
    let lane_index: i64 = r.get("lane_index");
    order_up_core::land_queue::SpeculativeLaneRecord {
        id: r.get("id"),
        train_id: r.get("train_id"),
        entry_id: r.get("entry_id"),
        repository: r.get("repository"),
        pr_number: pr_number.max(0) as u64,
        lane_index: lane_index.max(0) as usize,
        base_sha: r.get("base_sha"),
        queued_head: r.get("queued_head"),
        speculative_head: r.get("speculative_head"),
        speculative_tree: r.get("speculative_tree"),
        policy_hash: r.get("policy_hash"),
        predecessor_entry_ids,
        state: order_up_core::land_queue::SpeculativeLaneState::parse(&state_raw)
            .unwrap_or(order_up_core::land_queue::SpeculativeLaneState::Invalidated),
        detail: r.get("detail"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    }
}

pub(crate) fn verification_receipt_from_row(
    r: &sqlx::sqlite::SqliteRow,
) -> Result<order_up_core::land_queue::VerificationReceipt> {
    let tier_raw: String = r.get("tier");
    let tier = order_up_core::land_queue::VerificationTier::parse(&tier_raw).ok_or_else(|| {
        OrderUpError::InvalidData(format!("unknown verification_receipts.tier `{tier_raw}`"))
    })?;
    let source_raw: String = r.get("source");
    let source = order_up_core::land_queue::VerificationReceiptSource::parse(&source_raw)
        .ok_or_else(|| {
            OrderUpError::InvalidData(format!(
                "unknown verification_receipts.source `{source_raw}`"
            ))
        })?;
    let paths_raw: String = r.get("changed_paths_json");
    let changed_paths: Vec<String> = serde_json::from_str(&paths_raw).unwrap_or_default();
    let stages_raw: String = r.get("passed_stages_json");
    let passed_stages: Vec<String> = serde_json::from_str(&stages_raw).unwrap_or_default();
    let pr_number: Option<i64> = r.get("pr_number");
    let scope_json: String = r.get("scope_json");
    let (carry_from_base_sha, carry_from_tree_sha) =
        order_up_core::land_queue::parse_carry_metadata_from_scope_json(&scope_json);
    Ok(order_up_core::land_queue::VerificationReceipt {
        id: r.get("id"),
        target_id: r.get("target_id"),
        repository: r.get("repository"),
        base_sha: r.get("base_sha"),
        commit_sha: r.get("commit_sha"),
        tree_sha: r.get("tree_sha"),
        policy_hash: r.get("policy_hash"),
        profile_hash: r.get("profile_hash"),
        tier,
        source,
        patch_id: r.get("patch_id"),
        changed_paths,
        passed_stages,
        scope_json,
        run_id: r.get("run_id"),
        pr_number: pr_number.and_then(|n| (n > 0).then_some(n as u64)),
        verified_at: r.get("verified_at"),
        carry_from_base_sha,
        carry_from_tree_sha,
    })
}

fn change_identity_from_row(
    r: &sqlx::sqlite::SqliteRow,
) -> order_up_core::land_queue::ChangeIdentityRecord {
    let paths_raw: String = r.get("changed_paths");
    let changed_paths: Vec<String> = serde_json::from_str(&paths_raw).unwrap_or_default();
    let review_passed: i64 = r.get("review_passed");
    order_up_core::land_queue::ChangeIdentityRecord {
        run_id: r.get("run_id"),
        attempt: r.get("attempt"),
        head: r.get("head"),
        base: r.get("base"),
        patch_id: r.get("patch_id"),
        changed_paths,
        review_passed: review_passed != 0,
        review_detail: r.get("review_detail"),
        recorded_at: r.get("recorded_at"),
    }
}

pub(crate) fn land_queue_from_row(
    r: &sqlx::sqlite::SqliteRow,
) -> order_up_core::land_queue::LandQueueEntry {
    let state_raw: String = r.get("state");
    let failing_raw: String = r.get("failing_checks");
    let failing_checks: Vec<String> = serde_json::from_str(&failing_raw).unwrap_or_default();
    let pr_number: i64 = r.get("pr_number");
    order_up_core::land_queue::LandQueueEntry {
        id: r.get("id"),
        repository: r.get("repository"),
        target_id: r.get("target_id"),
        pr_number: pr_number.max(0) as u64,
        pr_url: r.get("pr_url"),
        branch: r.get("branch"),
        base_branch: r.get("base_branch"),
        queued_head: r.get("queued_head"),
        rebased_head: r.get("rebased_head"),
        patch_id: r.get("patch_id"),
        run_id: r.get("run_id"),
        state: order_up_core::land_queue::LandQueueState::parse(&state_raw)
            .unwrap_or(order_up_core::land_queue::LandQueueState::Dequeued),
        reason: r.get("reason"),
        failing_checks,
        failure_card: r
            .try_get::<Option<String>, _>("failure_card")
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok()),
        batch_id: r.get("batch_id"),
        queued_by: r.get("queued_by"),
        queued_at: r.get("queued_at"),
        updated_at: r.get("updated_at"),
        depends_on_pr: r
            .get::<Option<i64>, _>("depends_on_pr")
            .map(|n| n.max(0) as u64),
        stack_base: r.get("stack_base"),
    }
}

/// Canonical verifier identity.
pub fn verifier_identity(run: &RunRow) -> String {
    let mut map = serde_json::Map::new();
    map.insert("base".into(), json!(run.base));
    map.insert("fingerprint".into(), json!(run.fingerprint));
    map.insert("head".into(), json!(run.head));
    map.insert("profile_hash".into(), json!(run.profile_hash));
    map.insert("stage_hash".into(), json!(run.stage_hash));
    map.insert("stage_id".into(), json!(run.stage_id));
    map.insert("target_id".into(), json!(run.target_id));
    map.insert("tree".into(), json!(run.tree));
    serde_json::to_string(&Value::Object(map)).unwrap_or_else(|_| "{}".to_owned())
}

pub(crate) fn try_run_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<RunRow> {
    Ok(RunRow {
        id: r.try_get("id").map_err(db_err)?,
        issue_id: r.try_get("issue_id").map_err(db_err)?,
        identifier: r.try_get("identifier").map_err(db_err)?,
        title: r.try_get("title").map_err(db_err)?,
        instructions: r.try_get("instructions").map_err(db_err)?,
        fingerprint: r.try_get("fingerprint").map_err(db_err)?,
        stage: r.try_get("stage").map_err(db_err)?,
        attempt: r.try_get("attempt").map_err(db_err)?,
        created: r.try_get("created").map_err(db_err)?,
        updated: r.try_get("updated").map_err(db_err)?,
        head: r.try_get("head").map_err(db_err)?,
        tree: r.try_get("tree").map_err(db_err)?,
        agent_id: r.try_get("agent_id").map_err(db_err)?,
        summary: r.try_get("summary").map_err(db_err)?,
        pr_url: r.try_get("pr_url").map_err(db_err)?,
        cancel: r.try_get("cancel").map_err(db_err)?,
        base: r.try_get("base").map_err(db_err)?,
        target_id: r.try_get("target_id").map_err(db_err)?,
        profile_hash: r.try_get("profile_hash").map_err(db_err)?,
        stage_id: r.try_get("stage_id").map_err(db_err)?,
        stage_hash: r.try_get("stage_hash").map_err(db_err)?,
        stage_spec: r.try_get("stage_spec").map_err(db_err)?,
        task_spec: r.try_get("task_spec").map_err(db_err)?,
        feedback_parent: r.try_get("feedback_parent").map_err(db_err)?,
        published_head: r.try_get("published_head").map_err(db_err)?,
        published_branch: r.try_get("published_branch").map_err(db_err)?,
        order_id: r.try_get("order_id").map_err(db_err)?,
    })
}

use order_up_core::model::RetryCounts;

pub(crate) async fn retry_counts(
    conn: impl sqlx::SqliteExecutor<'_>,
    run_id: &str,
) -> Result<RetryCounts> {
    let (setup, revisions) = sqlx::query_as(
        "SELECT COUNT(*) FILTER (WHERE kind = 'setup_retry'),
                COUNT(*) FILTER (WHERE kind = 'review_revision')
         FROM rounds WHERE run_id = ?",
    )
    .bind(run_id)
    .fetch_one(conn)
    .await
    .map_err(db_err)?;
    Ok(RetryCounts { setup, revisions })
}

pub(crate) async fn retry_budgets(
    conn: impl sqlx::SqliteExecutor<'_>,
    limits: order_up_core::config::Limits,
) -> Result<order_up_core::model::RetryBudgets> {
    let rows = sqlx::query_as::<_, (String, i64, i64)>(
        "SELECT run_id, COUNT(*) FILTER (WHERE kind = 'setup_retry'),
                COUNT(*) FILTER (WHERE kind = 'review_revision')
         FROM rounds WHERE kind IN ('setup_retry','review_revision') GROUP BY run_id",
    )
    .fetch_all(conn)
    .await
    .map_err(db_err)?;
    Ok(order_up_core::model::RetryBudgets {
        limits,
        counts: rows
            .into_iter()
            .map(|(id, setup, revisions)| (id, RetryCounts { setup, revisions }))
            .collect(),
    })
}

pub(crate) async fn has_coder_activity(
    conn: &mut SqliteConnection,
    id: &str,
    attempt: i64,
) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM attempt_events
        WHERE run_id=? AND attempt=? AND (kind IN ('tool_call','tool_result')
        OR (source='buzz_thread' AND kind IN ('note','checkpoint'))))",
    )
    .bind(id)
    .bind(attempt)
    .fetch_one(conn)
    .await
    .map_err(db_err)
}

impl ControllerStore {
    pub(crate) async fn insert_with_provenance(
        &self,
        conn: &mut SqliteConnection,
        req: &InsertRunRequest,
        repository: &str,
        forge_authority: Option<&str>,
        now: OffsetDateTime,
    ) -> std::result::Result<InsertRunOutcome, crate::OrderWriteError> {
        let target_id = req.target_id.clone();
        let outcome = self.insert_run(conn, req, now).await?;
        crate::scorers::record_run_repository_sql(
            conn,
            &outcome.run_id,
            &target_id,
            repository,
            forge_authority,
            now,
        )
        .await?;
        Ok(outcome)
    }
}

#[test]
fn revision_identity_treats_blank_task_specs_as_absent() {
    for task in [None, Some(""), Some("  \n\t")] {
        assert!(revision_identity(task).unwrap().is_none());
    }
    assert!(revision_identity(Some(" { ")).is_err());
}

#[cfg(test)]
mod pr_observation_tests {
    use super::{read_pr_observation_page, write_pr_observation_page};
    use sqlx::{Connection, SqliteConnection};

    async fn run(conn: &mut SqliteConnection, sql: &'static str) {
        sqlx::raw_sql(sql).execute(conn).await.unwrap();
    }

    async fn observations(conn: &mut SqliteConnection) -> Vec<(String, i64, String)> {
        sqlx::query_as(
            "SELECT run_id, parser_version, state FROM run_pr_observations ORDER BY run_id",
        )
        .fetch_all(conn)
        .await
        .unwrap()
    }

    fn rows(expected: &[(&str, i64, &str)]) -> Vec<(String, i64, String)> {
        expected
            .iter()
            .map(|(id, version, state)| ((*id).to_owned(), *version, (*state).to_owned()))
            .collect()
    }

    #[tokio::test]
    async fn a_page_write_skips_runs_that_changed_after_the_read() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        crate::MIGRATOR.run(&mut conn).await.unwrap();
        run(
            &mut conn,
            "WITH seed(n, id, url) AS (VALUES
                (1, 'first', NULL), (2, 'deleted', NULL), (3, 'renamed', NULL),
                (4, 'nullable', NULL), (5, 'type', 'x'), (6, 'suffix', 'x'||char(0)||'a'),
                (7, 'newer', NULL), (8, 'web', char(11)||'https://A'||char(160)||
                    'B/Org/Repo/pulls/18446744073709551616'),
                (9, 'stale-deleted', 'x'), (10, 'stale-changed', 'x'))
             INSERT INTO runs (rowid,id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,pr_url)
             SELECT n, id, n, 'T-'||n, 'title', '', id, 'merged', 'c', 'u', url FROM seed;
             INSERT INTO run_pr_observations (run_id, parser_version, state)
                VALUES ('stale-deleted', 1, 'blank'), ('stale-changed', 1, 'blank');",
        )
        .await;
        let page = read_pr_observation_page(&mut conn, None)
            .await
            .unwrap()
            .unwrap();
        run(
            &mut conn,
            "DELETE FROM runs WHERE id IN ('deleted', 'stale-deleted');
             UPDATE runs SET id = 'changed' WHERE id = 'renamed';
             UPDATE runs SET pr_url = '' WHERE id = 'nullable';
             UPDATE runs SET pr_url = CAST(pr_url AS BLOB) WHERE id = 'type';
             UPDATE runs SET pr_url = 'x'||char(0)||'b' WHERE id = 'suffix';
             UPDATE runs SET pr_url = NULL WHERE id = 'stale-changed';
             INSERT INTO run_pr_observations (run_id, parser_version, state)
                VALUES ('newer', 2, 'blank');",
        )
        .await;
        let page = write_pr_observation_page(&mut conn, page).await.unwrap();
        assert_eq!((page.scanned, page.repaired, page.next), (10, 2, None));
        // The changed run keeps its old row until the next sweep reads it.
        assert_eq!(
            observations(&mut conn).await,
            rows(&[
                ("first", 1, "blank"),
                ("newer", 2, "blank"),
                ("stale-changed", 1, "blank"),
                ("web", 1, "parsed"),
            ])
        );
        let digits: String = sqlx::query_scalar(
            "SELECT number_digits FROM run_pr_observations
             WHERE run_id = 'web' AND observed_authority = 'a'||char(160)||'b'",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(digits, "18446744073709551616");

        // 'stale-changed' is already blank, which now matches its NULL URL.
        let next = read_pr_observation_page(&mut conn, None)
            .await
            .unwrap()
            .unwrap();
        let next = write_pr_observation_page(&mut conn, next).await.unwrap();
        assert_eq!((next.scanned, next.repaired), (8, 4));
    }
}
