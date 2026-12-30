//! Controller-side Workstream Expediter loop (`shadow` and `active` modes) and
//! auto-rotating Paseo `"Order Up Expediter"` thread manager.
//!
//! Zero-LLM spine when healthy:
//! - Classifies every open/active workstream run into [`ThreadDriveState`] from
//!   local SQLite state (runs, Land Queue, pending questions, cached PR CI &
//!   owner review observations, auto-revise cap ledger, `execution_hold`).
//! - Persists counts, tracked workstreams, and cooldown-deduplicated proposals
//!   atomically into `settings["workstream_expediter"]` via a validated
//!   non-`Clone` sole-writer token before any active dispatch (preventing
//!   duplicate dispatches across concurrent sweeps or controller restarts).
//! - In [`ExpediterMode::Active`], executes strictly allowlisted actions with
//!   dispatch-time authority rechecks (failing closed whenever authority,
//!   ownership, hold state, review/check freshness, or agent state is missing,
//!   stale, or ambiguous):
//!   - `NudgeOrInspect`: nudges a confirmed-idle, run-owned controller worker
//!     with zero pending permissions and zero active callbacks (`waitingOn == 0`).
//!   - `EnqueueReviseForCi`: queues a bounded `pr-revise` run on a controller-owned
//!     (`order-up/*`) open PR with live failing CI through the atomic
//!     `admit_auto_revise_run` sole-writer transaction.
//!   - `NudgeOwnerOrAutoLand`: enrolls a controller-owned, non-draft, up-to-date
//!     (`CLEAN` / `MERGEABLE`), zero-unresolved-thread PR with exact-head
//!     verification + independent review PASS into the normal protected Land Queue
//!     via `auto_enroll_open_pr`; otherwise defers to an owner nudge.
//!   - `EmitActionBrief`: surfaces owner Action Briefs in the dedicated Expediter
//!     thread.
//! - Manages one dedicated Paseo `"Order Up Expediter"` thread labeled
//!   `order-up.role=workstream-expediter`:
//!   - Verifies exact inspected agent identity, `order-up.role=workstream-expediter`,
//!     and absence of worker-owned labels before messaging or rotating.
//!   - Requires confirmed `idle` status with no pending permissions or active
//!     callbacks; defers on unknown/busy statuses and non-404 inspection errors.
//!   - On rotation, opens a fresh SQLite-seeded thread and retains the prior
//!     dedicated thread without automatic archival until Paseo supports atomic
//!     server-side conditional idle archival.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::Result;
use order_up_adapters::error::AdapterError;
use order_up_adapters::git::GitOps;
use order_up_adapters::github::{GitHub, PullRequestState};
use order_up_adapters::paseo::{
    AgentInspection, Paseo, LABEL_HEAD, LABEL_REVIEW, LABEL_ROLE, LABEL_RUN, LABEL_SESSION,
    LABEL_WATCHER_RUN,
};
use order_up_core::config::ProjectRegistry;
use order_up_core::expediter::{
    ci_check_identity, ci_revise_batch_key, classify_run_drive_state,
    evaluate_expediter_sweep_at_nanos, grace_elapsed_failing_check_records_at_nanos,
    parse_json_no_duplicate_keys, sanitize_display_text, ExpediterActionKind,
    ExpediterActionOutcome, ExpediterActionRecord, ExpediterConfig, ExpediterMode,
    ExpediterProposal, ExpediterState, ExpediterThreadState, ObservedFailingCiCheck, RunDriveInput,
    ThreadDriveState, ThreadRotationReason, EXPEDITER_PASEO_ROLE,
};
use order_up_core::git_queue::MergeMode;
use order_up_core::lessons::PR_REVISE_TASK;
use order_up_core::pr_advance::{AutoReviseLedger, PR_AUTO_REVISE_SETTING_KEY};
use order_up_db::{
    AdmitAutoReviseRunInput, AdmitAutoReviseRunRequest, AutoReviseAdmitOutcome,
    ExpediterSweepOutcome, InsertRunRequest, OrderUpWriteDb, RecordExpediterActionsInput,
    RecordExpediterActionsRequest, RecordExpediterSweepInput, RecordExpediterSweepRequest,
    RecordExpediterThreadInput, RecordExpediterThreadRequest, ACTIVE_STAGES,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::builder_watcher::{select_watcher_actor, watcher_cwd, BuilderWatcherConfig};
use crate::config::ControllerConfig;
use crate::controller::{synthetic_trackerless_issue_id, trackerless_fingerprint};
use crate::pr_advance::ExecutionHoldState;
use crate::pr_revise::{
    check_revisable_pr, conflicting_revision_owner, normalize_pr_url, parse_pr_in_repository,
};

const EXPEDITER_THREAD_TITLE: &str = "Order Up Expediter";

/// Active coder stage eligible for a non-destructive `NudgeOrInspect` check-in
/// when a controller-owned coder worker is confirmed idle past `stall_threshold_secs`.
/// Review (`reviewing`) and verifier (`checking`) stages are intentionally excluded
/// so non-interactive independent reviewers and verifiers are never nudged.
const NUDGEABLE_WORKING_STAGES: &[&str] = &["coding"];

/// Canonical and legacy worker/session labels that disqualify an agent from
/// ever being treated as the dedicated Expediter thread, even if it also
/// carries `order-up.role=workstream-expediter`.
const WORKER_OWNED_LABELS: &[&str] = &[
    LABEL_RUN,
    "kitchen.run",
    LABEL_WATCHER_RUN,
    LABEL_SESSION,
    "kitchen.session",
    LABEL_REVIEW,
    "kitchen.review",
    LABEL_HEAD,
    "kitchen.head",
    "kitchen.role",
    "order-up.workstream",
    "order-up.attempt",
    "kitchen_run",
    "kitchen_watcher_run",
    "order_up_run",
    "order_up_session",
];

/// Outcome of one controller Workstream Expediter pass.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ExpediterPassReport {
    pub proposals_recorded: usize,
    pub actions_executed: usize,
    pub actions_deferred: usize,
    pub thread_posted: bool,
    pub thread_rotated: bool,
}

pub(crate) fn effective_expediter_config(config: &ControllerConfig) -> ExpediterConfig {
    config.expediter.clone().unwrap_or_default()
}

fn is_owned_expediter_agent(insp: &AgentInspection, expected_id: Uuid) -> bool {
    if insp.id.trim() != expected_id.to_string() {
        return false;
    }
    if insp.is_order_up_worker() {
        return false;
    }
    if insp.labels.get(LABEL_ROLE).map(String::as_str) != Some(EXPEDITER_PASEO_ROLE) {
        return false;
    }
    if WORKER_OWNED_LABELS
        .iter()
        .any(|k| insp.labels.contains_key(*k))
    {
        return false;
    }
    true
}

fn is_owned_run_worker(insp: &AgentInspection, expected_id: Uuid, expected_run_id: &str) -> bool {
    if insp.id.trim() != expected_id.to_string() {
        return false;
    }
    if insp.labels.contains_key(LABEL_WATCHER_RUN)
        || insp.labels.contains_key("kitchen_watcher_run")
        || insp.labels.contains_key(LABEL_REVIEW)
        || insp.labels.contains_key("kitchen.review")
    {
        return false;
    }
    // Validate canonical and legacy role labels together: require explicit coder
    // identity (`implement`) and reject any non-coder (`builder-watcher`,
    // `workstream-expediter`, `review`, `second-review`, etc.), missing, or
    // conflicting role labels.
    let mut role_matched = false;
    for role_key in [LABEL_ROLE, "kitchen.role"] {
        if let Some(role) = insp.labels.get(role_key) {
            if role.as_str() != "implement" {
                return false;
            }
            role_matched = true;
        }
    }
    if !role_matched {
        return false;
    }
    let mut run_matched = false;
    for key in [LABEL_RUN, "kitchen.run", "order_up_run", "kitchen_run"] {
        if let Some(val) = insp.labels.get(key) {
            if val.as_str() != expected_run_id {
                return false;
            }
            run_matched = true;
        }
    }
    run_matched
}

pub use brief_delivery::{DeliveredBriefBatch, PendingBriefBatch};

/// Linear typestate boundary for `EmitActionBrief` delivery:
/// - [`PendingBriefBatch`] is non-`Clone` / non-`Copy` with private fields and
///   owns the exact prepared briefs for a single sweep.
/// - [`DeliveredBriefBatch`] can ONLY be minted inside this module by
///   `deliver_digest` or `deliver_handoff` after rendering THAT exact batch and
///   receiving `Ok(...)` from Paseo.
/// - [`DeliveredBriefBatch::into_executed_records`] consumes `self` once, so a
///   delivery proof can never be reused or applied to unrelated briefs.
mod brief_delivery {
    use order_up_adapters::error::AdapterError;
    use order_up_adapters::paseo::{LaunchExpediterThreadRequest, Paseo};
    use order_up_core::expediter::{
        build_thread_digest_with_briefs, build_thread_handoff_with_briefs, sanitize_display_text,
        sanitize_pr_url, ActionBriefDigestItem, ExpediterActionKind, ExpediterActionOutcome,
        ExpediterActionRecord, ExpediterProposal, ExpediterState, RunDriveInput,
        ThreadRotationReason,
    };
    use uuid::Uuid;

    struct PendingActionBrief {
        fingerprint: String,
        run_id: String,
        identifier: String,
        target_id: String,
        pr_url: Option<String>,
        detail: String,
        executed_at: i64,
        observed: RunDriveInput,
    }

    impl PendingActionBrief {
        fn as_digest_item(&self) -> ActionBriefDigestItem<'_> {
            ActionBriefDigestItem {
                identifier: self.identifier.as_str(),
                target_id: self.target_id.as_str(),
                pr_url: self.pr_url.as_deref(),
                detail: self.detail.as_str(),
            }
        }
    }

    /// Linear (non-`Clone`, non-`Copy`) batch of owner Action Briefs awaiting
    /// confirmed Paseo delivery before any `Executed` record can exist.
    pub struct PendingBriefBatch {
        briefs: Vec<PendingActionBrief>,
    }

    impl PendingBriefBatch {
        pub(super) fn new() -> Self {
            Self { briefs: Vec::new() }
        }

        pub(super) fn is_empty(&self) -> bool {
            self.briefs.is_empty()
        }

        #[allow(clippy::too_many_arguments)]
        pub(super) fn push(
            &mut self,
            fingerprint: String,
            run_id: String,
            identifier: &str,
            target_id: &str,
            pr_url: Option<&str>,
            detail: &str,
            executed_at: i64,
            observed: RunDriveInput,
        ) {
            self.briefs.push(PendingActionBrief {
                fingerprint,
                run_id,
                identifier: sanitize_display_text(identifier),
                target_id: sanitize_display_text(target_id),
                pr_url: pr_url.map(sanitize_pr_url),
                detail: sanitize_display_text(detail),
                executed_at,
                observed,
            });
        }

        /// Revalidate every pending brief immediately before Paseo delivery,
        /// keeping only entries whose live evidence still satisfies `check` and
        /// converting stale/changed entries into `Deferred` audit records.
        pub(super) fn revalidate_with<F>(
            self,
            mut check: F,
        ) -> (PendingBriefBatch, Vec<ExpediterActionRecord>)
        where
            F: FnMut(&str, &str, &RunDriveInput) -> std::result::Result<String, String>,
        {
            let mut surviving = Vec::with_capacity(self.briefs.len());
            let mut deferred = Vec::new();
            for mut brief in self.briefs {
                match check(&brief.run_id, &brief.identifier, &brief.observed) {
                    Ok(fresh_detail) => {
                        brief.detail = sanitize_display_text(&fresh_detail);
                        surviving.push(brief);
                    }
                    Err(defer_reason) => {
                        deferred.push(build_action_record(
                            brief.fingerprint,
                            brief.run_id,
                            brief.identifier,
                            brief.target_id,
                            brief.pr_url,
                            ExpediterActionOutcome::Deferred,
                            defer_reason,
                            brief.executed_at,
                        ));
                    }
                }
            }
            (Self { briefs: surviving }, deferred)
        }

        fn digest_items(&self) -> Vec<ActionBriefDigestItem<'_>> {
            self.briefs
                .iter()
                .map(PendingActionBrief::as_digest_item)
                .collect()
        }

        pub(super) fn into_deferred(self, reason: &'static str) -> Vec<ExpediterActionRecord> {
            self.briefs
                .into_iter()
                .map(|brief| {
                    build_action_record(
                        brief.fingerprint,
                        brief.run_id,
                        brief.identifier,
                        brief.target_id,
                        brief.pr_url,
                        ExpediterActionOutcome::Deferred,
                        reason.to_owned(),
                        brief.executed_at,
                    )
                })
                .collect()
        }

        pub(super) fn into_failed(self, reason: &'static str) -> Vec<ExpediterActionRecord> {
            self.briefs
                .into_iter()
                .map(|brief| {
                    build_action_record(
                        brief.fingerprint,
                        brief.run_id,
                        brief.identifier,
                        brief.target_id,
                        brief.pr_url,
                        ExpediterActionOutcome::Failed,
                        reason.to_owned(),
                        brief.executed_at,
                    )
                })
                .collect()
        }
    }

    /// Single-use certified delivery proof binding the exact rendered batch of
    /// owner Action Briefs to a confirmed Paseo send or thread launch.
    ///
    /// Proof cannot be forged, cloned, or reused:
    ///
    /// ```compile_fail
    /// use order_up_controller::expediter::DeliveredBriefBatch;
    /// fn reuse_proof(proof: DeliveredBriefBatch) {
    ///     let _first = proof.into_executed_records();
    ///     let _second = proof.into_executed_records();
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use order_up_controller::expediter::DeliveredBriefBatch;
    /// fn clone_proof(proof: DeliveredBriefBatch) {
    ///     let _copy = proof.clone();
    /// }
    /// ```
    pub struct DeliveredBriefBatch {
        briefs: Vec<PendingActionBrief>,
    }

    impl DeliveredBriefBatch {
        /// Consumes this single-use delivery proof once and materializes the
        /// `Executed` audit records for the exact certified batch.
        pub fn into_executed_records(self) -> Vec<ExpediterActionRecord> {
            self.briefs
                .into_iter()
                .map(|brief| {
                    build_action_record(
                        brief.fingerprint,
                        brief.run_id,
                        brief.identifier,
                        brief.target_id,
                        brief.pr_url,
                        ExpediterActionOutcome::Executed,
                        brief.detail,
                        brief.executed_at,
                    )
                })
                .collect()
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_action_record(
        fingerprint: String,
        run_id: String,
        identifier: String,
        target_id: String,
        pr_url: Option<String>,
        outcome: ExpediterActionOutcome,
        detail: String,
        executed_at: i64,
    ) -> ExpediterActionRecord {
        let mut rec = ExpediterActionRecord {
            fingerprint,
            run_id,
            identifier,
            target_id,
            pr_url,
            action: ExpediterActionKind::EmitActionBrief,
            outcome,
            detail,
            executed_at,
        };
        rec.sanitize_display_fields();
        rec
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn deliver_digest(
        paseo: &dyn Paseo,
        agent_uuid: Uuid,
        state: &ExpediterState,
        new_proposals: &[ExpediterProposal],
        action_records: &[ExpediterActionRecord],
        batch: PendingBriefBatch,
        now_unix: i64,
    ) -> std::result::Result<DeliveredBriefBatch, (AdapterError, PendingBriefBatch)> {
        let digest = {
            let items = batch.digest_items();
            build_thread_digest_with_briefs(state, new_proposals, action_records, &items, now_unix)
        };
        match paseo.send_agent(agent_uuid, &digest).await {
            Ok(()) => Ok(DeliveredBriefBatch {
                briefs: batch.briefs,
            }),
            Err(err) => Err((err, batch)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn deliver_handoff(
        paseo: &dyn Paseo,
        provider: String,
        model: String,
        mode: String,
        cwd: std::path::PathBuf,
        title: String,
        state: &ExpediterState,
        rotation_reason: Option<ThreadRotationReason>,
        new_proposals: &[ExpediterProposal],
        action_records: &[ExpediterActionRecord],
        batch: PendingBriefBatch,
        now_unix: i64,
    ) -> std::result::Result<(Uuid, DeliveredBriefBatch), (AdapterError, PendingBriefBatch)> {
        let prompt = {
            let items = batch.digest_items();
            build_thread_handoff_with_briefs(
                state,
                rotation_reason,
                new_proposals,
                action_records,
                &items,
                now_unix,
            )
        };
        match paseo
            .launch_expediter_thread(&LaunchExpediterThreadRequest {
                provider,
                model,
                mode,
                cwd,
                title,
                prompt,
            })
            .await
        {
            Ok(new_agent_id) => Ok((
                new_agent_id,
                DeliveredBriefBatch {
                    briefs: batch.briefs,
                },
            )),
            Err(err) => Err((err, batch)),
        }
    }
}

fn is_confirmed_idle(insp: &AgentInspection) -> bool {
    !insp.archived
        && !insp.pending_permissions
        && insp.effective_status().trim().eq_ignore_ascii_case("idle")
}

/// Maps any non-idle agent inspection state to a bounded, allowlisted public
/// classification so raw Paseo status strings (which may carry arbitrary
/// diagnostics or filesystem paths) are never persisted or rendered.
fn public_worker_busy_reason(insp: &AgentInspection) -> &'static str {
    if insp.archived {
        return "archived";
    }
    if insp.pending_permissions {
        return "pending_permissions";
    }
    let status = insp.effective_status().trim();
    if status.eq_ignore_ascii_case("running") {
        "running"
    } else if status.eq_ignore_ascii_case("initializing") {
        "initializing"
    } else if status.eq_ignore_ascii_case("waiting_on") {
        "waiting_on"
    } else if status.eq_ignore_ascii_case("permission") {
        "permission"
    } else if status.eq_ignore_ascii_case("closed") {
        "closed"
    } else if status.eq_ignore_ascii_case("error") {
        "error"
    } else {
        "non_idle_or_unknown"
    }
}

fn is_explicit_gone(insp: &AgentInspection) -> bool {
    insp.archived
        || (!insp.pending_permissions && insp.status.trim().eq_ignore_ascii_case("closed"))
}

fn deterministic_ci_revise_uuid(batch_key: &str) -> Uuid {
    let digest =
        Sha256::digest(format!("order-up:expediter-ci-revise-uuid:{batch_key}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// Strictly decode `settings["execution_hold"]` from raw SQLite JSON text,
/// rejecting duplicate keys (such as `{"enabled":true,"enabled":false}`) and
/// invalid schemas fail-closed to [`ExecutionHoldState::Unreadable`].
async fn read_execution_hold(db: &OrderUpWriteDb) -> ExecutionHoldState {
    match db.read_handle().setting_raw_text("execution_hold").await {
        Ok(None) => ExecutionHoldState::Clear,
        Ok(Some(raw_text)) => match parse_json_no_duplicate_keys(&raw_text).and_then(|v| {
            serde_json::from_value::<order_up_core::settings::ExecutionHoldSetting>(v).map_err(
                |_| order_up_core::OrderUpError::InvalidData("invalid execution_hold".to_owned()),
            )
        }) {
            Ok(hold) if hold.enabled => ExecutionHoldState::Active,
            Ok(_) => ExecutionHoldState::Clear,
            Err(_) => ExecutionHoldState::Unreadable,
        },
        Err(_) => ExecutionHoldState::Unreadable,
    }
}

/// Runs one deterministic Workstream Expediter sweep (`shadow` or `active`),
/// executes allowlisted actions in `active` mode with fail-closed dispatch-time
/// authority checks, and updates/rotates the dedicated Paseo `"Order Up Expediter"`
/// thread when new activity fired or rotation is due.
pub(crate) async fn run_expediter_sweep(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    github: &dyn GitHub,
    git: &GitOps,
    config: &ControllerConfig,
    now: OffsetDateTime,
) -> Result<ExpediterPassReport> {
    let cfg = effective_expediter_config(config);
    if cfg.mode == ExpediterMode::Off {
        return Ok(ExpediterPassReport::default());
    }
    cfg.validate()?;

    let now_unix = now.unix_timestamp();
    if now_unix <= 0 {
        return Ok(ExpediterPassReport::default());
    }

    let registry = config.load_registry();
    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&registry, &config.owner)
        .await?;

    // Strictly decode raw JSON text (rejecting duplicate keys recursively); fail
    // closed on corrupt stored state rather than resetting cooldowns.
    let prev_state = match ExpediterState::try_parse_str(
        inputs.existing_state_raw_text.as_deref(),
        Some(&cfg),
    ) {
        Ok(state) => state,
        Err(_) => {
            tracing::warn!(
                diagnostic = order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE,
                "order-up expediter: skipping sweep fail-closed"
            );
            return Ok(ExpediterPassReport::default());
        }
    };

    let plan = evaluate_expediter_sweep_at_nanos(
        &inputs.run_inputs,
        &prev_state.cooldowns,
        &cfg,
        inputs.hold_active,
        now.unix_timestamp_nanos(),
    );

    let sweep_req = RecordExpediterSweepRequest::try_new(RecordExpediterSweepInput {
        config: cfg.clone(),
        plan,
        terminal_runs_count: inputs.terminal_runs_count,
        now_unix,
    })?;

    // Commit cooldowns and sweep state atomically BEFORE any active dispatch so
    // concurrent sweeps or restarts never re-dispatch the same fingerprint.
    let recorded = match db.record_expediter_sweep(sweep_req).await? {
        ExpediterSweepOutcome::Recorded(rec) => rec,
        ExpediterSweepOutcome::LedgerUnreadable(_) => {
            tracing::warn!(
                diagnostic = order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE,
                "order-up expediter: skipping write-tx sweep fail-closed"
            );
            return Ok(ExpediterPassReport::default());
        }
    };

    let mut report = ExpediterPassReport {
        proposals_recorded: recorded.new_proposals.len(),
        actions_executed: 0,
        actions_deferred: 0,
        thread_posted: false,
        thread_rotated: false,
    };

    let latest_state = recorded.state;
    let mut action_records = Vec::new();
    let mut pending_briefs = PendingBriefBatch::new();

    if cfg.mode == ExpediterMode::Active
        && !recorded.hold_active
        && !recorded.new_proposals.is_empty()
    {
        let inputs_by_run: BTreeMap<&str, &RunDriveInput> = inputs
            .run_inputs
            .iter()
            .map(|r| (r.run_id.as_str(), r))
            .collect();
        let (non_brief_records, eligible_briefs) = execute_active_proposals(
            db,
            paseo,
            github,
            git,
            config,
            &registry,
            &cfg,
            &recorded.new_proposals,
            &inputs_by_run,
            now,
        )
        .await;
        action_records = non_brief_records;
        pending_briefs = eligible_briefs;
    }

    // Gate Paseo synchronization on the sole-writer transaction's authoritative
    // `hold_active` decision AND re-verify raw-text `execution_hold` + fresh
    // brief evidence immediately before every Paseo send/launch inside
    // `sync_expediter_paseo_thread`.
    let (delivery_outcome, pre_delivery_deferred) =
        if cfg.paseo_thread_enabled && !recorded.hold_active {
            sync_expediter_paseo_thread(
                db,
                paseo,
                config,
                &registry,
                &cfg,
                &latest_state,
                &recorded.new_proposals,
                &action_records,
                pending_briefs,
                now,
                &mut report,
            )
            .await
        } else {
            (ThreadSyncOutcome::NotDelivered(pending_briefs), Vec::new())
        };
    action_records.extend(pre_delivery_deferred);

    // Consume the exact certified batch ONCE strictly from confirmed Paseo
    // delivery, independent of any post-delivery thread-metadata write failure.
    let brief_records = match delivery_outcome {
        ThreadSyncOutcome::Delivered(delivered) => delivered.into_executed_records(),
        ThreadSyncOutcome::NotDelivered(batch) => batch.into_deferred(
            "Deferred: Expediter Paseo thread was busy, unowned, or held; Action Brief not delivered.",
        ),
        ThreadSyncOutcome::DeliveryFailed(batch) => batch.into_failed(
            "Failed to deliver owner Action Brief to Expediter thread due to Paseo adapter error.",
        ),
    };
    action_records.extend(brief_records);

    if cfg.mode == ExpediterMode::Active && !action_records.is_empty() {
        for rec in &action_records {
            match rec.outcome {
                ExpediterActionOutcome::Executed => report.actions_executed += 1,
                ExpediterActionOutcome::Deferred => report.actions_deferred += 1,
                ExpediterActionOutcome::Failed => {}
            }
        }
        match RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
            config: cfg.clone(),
            actions: action_records,
        }) {
            Ok(req) => {
                if let Err(err) = db.record_expediter_actions(req).await {
                    let sanitized = sanitize_display_text(&err.to_string());
                    tracing::warn!(
                        error = %sanitized,
                        "order-up expediter: failed to persist active action audit records"
                    );
                }
            }
            Err(err) => {
                let sanitized = sanitize_display_text(&err.to_string());
                tracing::warn!(
                    error = %sanitized,
                    "order-up expediter: invalid active action audit batch"
                );
            }
        }
    }

    Ok(report)
}

#[allow(clippy::too_many_arguments)]
async fn execute_active_proposals(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    github: &dyn GitHub,
    git: &GitOps,
    config: &ControllerConfig,
    registry: &ProjectRegistry,
    cfg: &ExpediterConfig,
    proposals: &[ExpediterProposal],
    inputs_by_run: &BTreeMap<&str, &RunDriveInput>,
    now: OffsetDateTime,
) -> (Vec<ExpediterActionRecord>, PendingBriefBatch) {
    let now_unix = now.unix_timestamp();
    let mut records = Vec::with_capacity(proposals.len());
    let mut pending_briefs = PendingBriefBatch::new();
    for proposal in proposals {
        if read_execution_hold(db).await != ExecutionHoldState::Clear {
            let mut rec = ExpediterActionRecord {
                fingerprint: proposal.fingerprint.clone(),
                run_id: proposal.run_id.clone(),
                identifier: proposal.identifier.clone(),
                target_id: proposal.target_id.clone(),
                pr_url: proposal.pr_url.clone(),
                action: proposal.action,
                outcome: ExpediterActionOutcome::Deferred,
                detail: "Deferred: execution_hold is active or unreadable at dispatch.".to_owned(),
                executed_at: now_unix,
            };
            rec.sanitize_display_fields();
            records.push(rec);
            continue;
        }
        if proposal.action == ExpediterActionKind::EmitActionBrief {
            let sweep_input = inputs_by_run.get(proposal.run_id.as_str()).copied();
            match prepare_active_action_brief(
                db,
                registry,
                &config.owner,
                cfg,
                proposal,
                sweep_input,
                now,
            )
            .await
            {
                Ok((detail, observed_input)) => {
                    pending_briefs.push(
                        proposal.fingerprint.clone(),
                        proposal.run_id.clone(),
                        &proposal.identifier,
                        &proposal.target_id,
                        proposal.pr_url.as_deref(),
                        &detail,
                        now_unix,
                        observed_input,
                    );
                }
                Err(defer_reason) => {
                    let mut rec = ExpediterActionRecord {
                        fingerprint: proposal.fingerprint.clone(),
                        run_id: proposal.run_id.clone(),
                        identifier: proposal.identifier.clone(),
                        target_id: proposal.target_id.clone(),
                        pr_url: proposal.pr_url.clone(),
                        action: proposal.action,
                        outcome: ExpediterActionOutcome::Deferred,
                        detail: defer_reason,
                        executed_at: now_unix,
                    };
                    rec.sanitize_display_fields();
                    records.push(rec);
                }
            }
            continue;
        }
        let (outcome, detail) = dispatch_single_active_proposal(
            db,
            paseo,
            github,
            git,
            config,
            registry,
            cfg,
            proposal,
            inputs_by_run.get(proposal.run_id.as_str()).copied(),
            now,
        )
        .await;
        let mut rec = ExpediterActionRecord {
            fingerprint: proposal.fingerprint.clone(),
            run_id: proposal.run_id.clone(),
            identifier: proposal.identifier.clone(),
            target_id: proposal.target_id.clone(),
            pr_url: proposal.pr_url.clone(),
            action: proposal.action,
            outcome,
            detail,
            executed_at: now_unix,
        };
        rec.sanitize_display_fields();
        records.push(rec);
    }
    (records, pending_briefs)
}

/// Re-evaluates current owner-blocking evidence for `EmitActionBrief` using the
/// exact same [`classify_run_drive_state`] classifier rules at dispatch and
/// pre-delivery time, bound to a single fresh `collect_expediter_inputs`
/// snapshot's `attempt`, `stage`, exact pending-question identity/timestamp, and
/// strict nanosecond `updated_nanos` vs `cfg.needs_owner_brief_secs`.
///
/// Returns `Ok(reason)` when the fresh snapshot still classifies as `NeedsOwner`
/// on the same attempt/question with elapsed `needs_owner_brief_secs`; otherwise
/// `Err(defer_reason)`.
fn validate_action_brief_evidence(
    cfg: &ExpediterConfig,
    fresh_input: &RunDriveInput,
    sweep_input: Option<&RunDriveInput>,
    now: OffsetDateTime,
) -> std::result::Result<String, String> {
    let Some(observed) = sweep_input else {
        return Err("Deferred: Action Brief lacks observed sweep evidence at dispatch.".to_owned());
    };
    if fresh_input.cancel {
        return Err("Deferred: run is cancelled at dispatch.".to_owned());
    }
    if fresh_input.attempt != observed.attempt {
        return Err("Deferred: run attempt changed since sweep; Action Brief stale.".to_owned());
    }
    if fresh_input.stage != observed.stage {
        return Err("Deferred: run stage moved since sweep; Action Brief stale.".to_owned());
    }
    if fresh_input.has_pending_question != observed.has_pending_question {
        return Err(
            "Deferred: run pending-question state changed since sweep; Action Brief stale."
                .to_owned(),
        );
    }
    if observed.updated_invalid || fresh_input.updated_invalid {
        return Err("Deferred: run has invalid updated timestamp; Action Brief stale.".to_owned());
    }
    let Some(fresh_updated_nanos) = fresh_input.updated_nanos else {
        return Err(
            "Deferred: run lacks validated updated timestamp; Action Brief stale.".to_owned(),
        );
    };
    let effective_since_nanos = if observed.has_pending_question {
        if observed.pending_question_ambiguous || fresh_input.pending_question_ambiguous {
            return Err(
                "Deferred: pending-question evidence is ambiguous; Action Brief stale.".to_owned(),
            );
        }
        let (Some(obs_qid), Some(fresh_qid)) = (
            observed.pending_question_id.as_deref(),
            fresh_input.pending_question_id.as_deref(),
        ) else {
            return Err(
                "Deferred: pending-question identity unavailable; Action Brief stale.".to_owned(),
            );
        };
        if obs_qid != fresh_qid {
            return Err(
                "Deferred: pending question was replaced since sweep; Action Brief stale."
                    .to_owned(),
            );
        }
        let (Some(obs_q_ts), Some(fresh_q_ts)) = (
            observed.pending_question_created_nanos,
            fresh_input.pending_question_created_nanos,
        ) else {
            return Err(
                "Deferred: pending-question creation timestamp unavailable; Action Brief stale."
                    .to_owned(),
            );
        };
        if obs_q_ts != fresh_q_ts {
            return Err(
                "Deferred: pending-question timestamp changed since sweep; Action Brief stale."
                    .to_owned(),
            );
        }
        fresh_updated_nanos.max(fresh_q_ts)
    } else {
        fresh_updated_nanos
    };
    let elapsed_nanos = now
        .unix_timestamp_nanos()
        .saturating_sub(effective_since_nanos);
    let threshold_nanos = i128::from(cfg.needs_owner_brief_secs) * 1_000_000_000;
    if elapsed_nanos < threshold_nanos {
        return Err(
            "Deferred: owner-blocking evidence is recent; needs_owner_brief_secs not elapsed at dispatch."
                .to_owned(),
        );
    }
    let (observed_state, observed_reason) = classify_run_drive_state(observed, false);
    let (drive_state, reason) = classify_run_drive_state(fresh_input, false);
    if observed_state != ThreadDriveState::NeedsOwner || drive_state != ThreadDriveState::NeedsOwner
    {
        return Err(format!(
            "Deferred: run no longer requires owner action at dispatch (now `{}`: {reason}).",
            drive_state.as_str()
        ));
    }
    if reason != observed_reason {
        return Err(
            "Deferred: owner-blocking reason changed since sweep; Action Brief stale.".to_owned(),
        );
    }
    Ok(reason)
}

async fn prepare_active_action_brief(
    db: &OrderUpWriteDb,
    registry: &ProjectRegistry,
    configured_owner: &str,
    cfg: &ExpediterConfig,
    proposal: &ExpediterProposal,
    sweep_input: Option<&RunDriveInput>,
    now: OffsetDateTime,
) -> std::result::Result<(String, RunDriveInput), String> {
    if !cfg.paseo_thread_enabled {
        return Err(
            "Deferred: Expediter Paseo thread is disabled; Action Brief not delivered.".to_owned(),
        );
    }
    let Some(observed) = sweep_input else {
        return Err("Deferred: Action Brief lacks observed sweep evidence at dispatch.".to_owned());
    };
    let fresh = db
        .read_handle()
        .collect_expediter_inputs(registry, configured_owner)
        .await
        .map_err(|_| {
            "Deferred: unable to re-evaluate current owner-blocking evidence at dispatch."
                .to_owned()
        })?;
    if fresh.hold_active {
        return Err("Deferred: execution_hold is active or unreadable at dispatch.".to_owned());
    }
    let Some(fresh_input) = fresh
        .run_inputs
        .iter()
        .find(|inp| inp.run_id == proposal.run_id)
    else {
        return Err(
            "Deferred: run is terminal, cancelled, or no longer exists at dispatch.".to_owned(),
        );
    };
    let reason = validate_action_brief_evidence(cfg, fresh_input, Some(observed), now)?;
    Ok((
        sanitize_display_text(&format!(
            "Owner action needed ({}): {reason}",
            proposal.identifier
        )),
        observed.clone(),
    ))
}

struct RevalidatedBriefDelivery {
    surviving: PendingBriefBatch,
    deferred: Vec<ExpediterActionRecord>,
    fresh_inputs: Option<order_up_db::ExpediterSweepInputs>,
}

async fn revalidate_pending_briefs_for_delivery(
    db: &OrderUpWriteDb,
    registry: &ProjectRegistry,
    configured_owner: &str,
    cfg: &ExpediterConfig,
    pending_briefs: PendingBriefBatch,
    now: OffsetDateTime,
) -> RevalidatedBriefDelivery {
    if pending_briefs.is_empty() {
        return RevalidatedBriefDelivery {
            surviving: pending_briefs,
            deferred: Vec::new(),
            fresh_inputs: None,
        };
    }
    let fresh = match db
        .read_handle()
        .collect_expediter_inputs(registry, configured_owner)
        .await
    {
        Ok(fresh) => fresh,
        Err(_) => {
            return RevalidatedBriefDelivery {
                surviving: PendingBriefBatch::new(),
                deferred: pending_briefs.into_deferred(
                    "Deferred: unable to revalidate Action Brief evidence immediately before Paseo delivery.",
                ),
                fresh_inputs: None,
            };
        }
    };
    if fresh.hold_active {
        return RevalidatedBriefDelivery {
            surviving: PendingBriefBatch::new(),
            deferred: pending_briefs.into_deferred(
                "Deferred: execution_hold is active or unreadable immediately before Paseo delivery.",
            ),
            fresh_inputs: Some(fresh),
        };
    }
    let fresh_by_run: BTreeMap<&str, &RunDriveInput> = fresh
        .run_inputs
        .iter()
        .map(|inp| (inp.run_id.as_str(), inp))
        .collect();
    let (surviving, deferred) = pending_briefs.revalidate_with(|run_id, identifier, observed| {
        let Some(fresh_input) = fresh_by_run.get(run_id).copied() else {
            return Err(
                "Deferred: run is terminal, cancelled, or no longer exists immediately before Paseo delivery."
                    .to_owned(),
            );
        };
        let reason = validate_action_brief_evidence(cfg, fresh_input, Some(observed), now)?;
        Ok(format!("Owner action needed ({identifier}): {reason}"))
    });
    RevalidatedBriefDelivery {
        surviving,
        deferred,
        fresh_inputs: Some(fresh),
    }
}

/// Rebuild the rendered `ExpediterState` snapshot (`drive_counts` and
/// `tracked_runs`) from the fresh pre-delivery collection and suppress stale
/// `NeedsOwner` reasons for runs whose Action Briefs were just deferred (either
/// at dispatch time in `prepare_active_action_brief` or at pre-delivery
/// revalidation), so neither digest nor handoff prompts can leak
/// answered/replaced questions via `state.tracked_runs[].reason`.
fn refresh_render_state_for_delivery(
    base_state: &ExpediterState,
    fresh: Option<&order_up_db::ExpediterSweepInputs>,
    deferred: &[&ExpediterActionRecord],
) -> ExpediterState {
    if deferred.is_empty() && fresh.is_none() {
        return base_state.clone();
    }
    let deferred_run_ids: std::collections::BTreeSet<&str> =
        deferred.iter().map(|r| r.run_id.as_str()).collect();
    let mut render_state = base_state.clone();
    if let Some(fresh) = fresh {
        let mut counts = order_up_core::expediter::DriveStateCounts::default();
        let mut ordered: Vec<&RunDriveInput> = fresh.run_inputs.iter().collect();
        ordered.sort_by(|a, b| a.run_id.cmp(&b.run_id));
        let mut tracked_runs = Vec::with_capacity(ordered.len());
        for input in ordered {
            let (drive_state, mut reason) = classify_run_drive_state(input, fresh.hold_active);
            if deferred_run_ids.contains(input.run_id.as_str())
                && drive_state == ThreadDriveState::NeedsOwner
            {
                reason = "pending fresh evidence re-evaluation".to_owned();
            }
            match drive_state {
                ThreadDriveState::Driving => counts.driving = counts.driving.saturating_add(1),
                ThreadDriveState::WaitingExternal => {
                    counts.waiting_external = counts.waiting_external.saturating_add(1);
                }
                ThreadDriveState::NeedsOwner => {
                    counts.needs_owner = counts.needs_owner.saturating_add(1);
                }
                ThreadDriveState::Parked => counts.parked = counts.parked.saturating_add(1),
                ThreadDriveState::Done => counts.done = counts.done.saturating_add(1),
            }
            if drive_state != ThreadDriveState::Done
                && tracked_runs.len() < order_up_core::expediter::MAX_TRACKED_RUNS
            {
                let mut tracked = order_up_core::expediter::TrackedRunDrive {
                    run_id: input.run_id.clone(),
                    identifier: input.identifier.clone(),
                    target_id: input.target_id.clone(),
                    stage: input.stage.clone(),
                    drive_state,
                    reason,
                    updated_at: input.updated_unix,
                    pr_url: input.pr_url.clone(),
                };
                tracked.sanitize_display_fields();
                tracked_runs.push(tracked);
            }
        }
        counts.done = counts.done.saturating_add(fresh.terminal_runs_count);
        render_state.drive_counts = counts;
        render_state.tracked_runs = tracked_runs;
    } else if !deferred_run_ids.is_empty() {
        for tracked in &mut render_state.tracked_runs {
            if deferred_run_ids.contains(tracked.run_id.as_str())
                && tracked.drive_state == ThreadDriveState::NeedsOwner
            {
                tracked.reason = "pending fresh evidence re-evaluation".to_owned();
            }
        }
    }
    render_state
}

struct DeliveryRenderPlan {
    surviving_briefs: PendingBriefBatch,
    pre_delivery_deferred: Vec<ExpediterActionRecord>,
    effective_proposals: Vec<ExpediterProposal>,
    render_action_records: Vec<ExpediterActionRecord>,
    render_state: ExpediterState,
}

#[allow(clippy::too_many_arguments)]
async fn prepare_delivery_render_plan(
    db: &OrderUpWriteDb,
    registry: &ProjectRegistry,
    configured_owner: &str,
    cfg: &ExpediterConfig,
    state: &ExpediterState,
    new_proposals: &[ExpediterProposal],
    action_records: &[ExpediterActionRecord],
    pending_briefs: PendingBriefBatch,
    now: OffsetDateTime,
) -> DeliveryRenderPlan {
    let reval = revalidate_pending_briefs_for_delivery(
        db,
        registry,
        configured_owner,
        cfg,
        pending_briefs,
        now,
    )
    .await;
    let is_deferred_brief = |rec: &ExpediterActionRecord| {
        rec.action == ExpediterActionKind::EmitActionBrief
            && rec.outcome == ExpediterActionOutcome::Deferred
    };
    let dispatch_deferred_briefs: Vec<&ExpediterActionRecord> = action_records
        .iter()
        .filter(|rec| is_deferred_brief(rec))
        .collect();
    let render_action_records: Vec<ExpediterActionRecord> = action_records
        .iter()
        .filter(|rec| !is_deferred_brief(rec))
        .cloned()
        .collect();
    let mut all_deferred_briefs: Vec<&ExpediterActionRecord> =
        Vec::with_capacity(dispatch_deferred_briefs.len() + reval.deferred.len());
    all_deferred_briefs.extend(dispatch_deferred_briefs.iter().copied());
    all_deferred_briefs.extend(reval.deferred.iter());
    let deferred_fps: std::collections::BTreeSet<&str> = all_deferred_briefs
        .iter()
        .map(|r| r.fingerprint.as_str())
        .collect();
    let effective_proposals: Vec<ExpediterProposal> = new_proposals
        .iter()
        .filter(|p| !deferred_fps.contains(p.fingerprint.as_str()))
        .cloned()
        .collect();
    let fresh_inputs = if reval.fresh_inputs.is_some() || dispatch_deferred_briefs.is_empty() {
        reval.fresh_inputs
    } else {
        db.read_handle()
            .collect_expediter_inputs(registry, configured_owner)
            .await
            .ok()
    };
    let render_state =
        refresh_render_state_for_delivery(state, fresh_inputs.as_ref(), &all_deferred_briefs);
    DeliveryRenderPlan {
        surviving_briefs: reval.surviving,
        pre_delivery_deferred: reval.deferred,
        effective_proposals,
        render_action_records,
        render_state,
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_single_active_proposal(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    github: &dyn GitHub,
    git: &GitOps,
    config: &ControllerConfig,
    registry: &ProjectRegistry,
    cfg: &ExpediterConfig,
    proposal: &ExpediterProposal,
    sweep_input: Option<&RunDriveInput>,
    now: OffsetDateTime,
) -> (ExpediterActionOutcome, String) {
    let run = match db.read_handle().run_by_id(&proposal.run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: run no longer exists at dispatch.".to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: unable to re-read run authority at dispatch.".to_owned(),
            );
        }
    };
    if run.is_cancelled() {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: run is cancelled.".to_owned(),
        );
    }

    match proposal.action {
        ExpediterActionKind::EmitActionBrief => (
            ExpediterActionOutcome::Deferred,
            "Deferred: Action Brief handled via Paseo delivery path.".to_owned(),
        ),
        ExpediterActionKind::NudgeOrInspect => {
            dispatch_active_nudge(db, paseo, cfg, &run, proposal, sweep_input, now).await
        }
        ExpediterActionKind::EnqueueReviseForCi => {
            dispatch_active_ci_revise(
                db,
                github,
                registry,
                &config.owner,
                cfg,
                &run,
                proposal,
                sweep_input,
                now,
            )
            .await
        }
        ExpediterActionKind::NudgeOwnerOrAutoLand => {
            dispatch_active_auto_land(
                db,
                github,
                git,
                config,
                registry,
                cfg,
                &run,
                proposal,
                sweep_input,
                now,
            )
            .await
        }
    }
}

fn validate_nudge_stall_evidence(
    cfg: &ExpediterConfig,
    run: &order_up_core::model::RunRow,
    sweep_input: Option<&order_up_core::expediter::RunDriveInput>,
    now: OffsetDateTime,
) -> std::result::Result<(), &'static str> {
    let Some(inp) = sweep_input else {
        return Err("Deferred: missing sweep stall evidence for worker nudge.");
    };
    let observed_agent = inp
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let current_agent = run
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if run.stage != inp.stage || run.attempt != inp.attempt || current_agent != observed_agent {
        return Err("Deferred: run stage, attempt, or worker changed since stall observation.");
    }
    let Some(current_updated) = order_up_core::parse_strict_rfc3339_utc(&run.updated) else {
        return Err("Deferred: run updated timestamp is unreadable at dispatch.");
    };
    let threshold_nanos = i128::from(cfg.stall_threshold_secs) * 1_000_000_000;
    if now
        .unix_timestamp_nanos()
        .saturating_sub(current_updated.unix_timestamp_nanos())
        < threshold_nanos
    {
        return Err("Deferred: run is no longer stalled past threshold at dispatch.");
    }
    Ok(())
}

async fn dispatch_active_nudge(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    cfg: &ExpediterConfig,
    run: &order_up_core::model::RunRow,
    proposal: &ExpediterProposal,
    sweep_input: Option<&order_up_core::expediter::RunDriveInput>,
    now: OffsetDateTime,
) -> (ExpediterActionOutcome, String) {
    if !NUDGEABLE_WORKING_STAGES.contains(&run.stage.as_str()) {
        return (
            ExpediterActionOutcome::Deferred,
            format!(
                "Deferred: run stage `{}` is no longer an active worker stage.",
                run.stage
            ),
        );
    }
    // Revalidate stall evidence against the current run before inspecting or
    // nudging: bind the proposal to the exact observed stage, attempt, and
    // worker agent, and confirm the current `run.updated` still exceeds the
    // configured stall threshold so a restarted attempt's fresh idle worker
    // never receives an old attempt's nudge.
    if let Err(reason) = validate_nudge_stall_evidence(cfg, run, sweep_input, now) {
        return (ExpediterActionOutcome::Deferred, reason.to_owned());
    }
    match db
        .read_handle()
        .has_pending_question_for_run(&run.id, run.attempt)
        .await
    {
        Ok(true) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: run has a pending owner decision/question.".to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: could not verify pending-question state.".to_owned(),
            );
        }
        Ok(false) => {}
    }
    let Some(agent_uuid) = run
        .agent_id
        .as_deref()
        .and_then(|raw| Uuid::parse_str(raw.trim()).ok())
    else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: run has no valid worker agent UUID to inspect or nudge.".to_owned(),
        );
    };

    let insp = match paseo.inspect_expediter_agent(agent_uuid).await {
        Ok(insp) => insp,
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: worker inspection failed or returned ambiguous evidence.".to_owned(),
            );
        }
    };
    if !is_owned_run_worker(&insp, agent_uuid, &run.id) {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: inspected agent does not match this controller run's worker labels."
                .to_owned(),
        );
    }
    match db.read_handle().paseo_binding_for_run(&run.id).await {
        Ok(Some(binding)) => {
            if let Some(expected_ws) = binding.background_workspace_id.as_deref() {
                if insp.workspace_id.as_deref() != Some(expected_ws) {
                    return (
                        ExpediterActionOutcome::Deferred,
                        "Deferred: inspected agent workspace does not match this run's controller background workspace."
                            .to_owned(),
                    );
                }
            }
        }
        Ok(None) => {}
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: unable to verify run Paseo workspace binding at dispatch.".to_owned(),
            );
        }
    }
    if !is_confirmed_idle(&insp) {
        return (
            ExpediterActionOutcome::Deferred,
            format!(
                "Deferred: worker is not confirmed idle (state={}).",
                public_worker_busy_reason(&insp)
            ),
        );
    }

    // Re-read the run and revalidate cancellation, active worker stage,
    // attempt/worker/stall-threshold evidence, pending questions, and
    // execution_hold immediately before the Paseo mutation so changes during
    // asynchronous worker inspection never send a stale nudge.
    let fresh_run = match db.read_handle().run_by_id(&run.id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: run no longer exists before worker nudge.".to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: unable to re-read run authority before worker nudge.".to_owned(),
            );
        }
    };
    if fresh_run.is_cancelled() {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: run was cancelled during worker inspection.".to_owned(),
        );
    }
    if !NUDGEABLE_WORKING_STAGES.contains(&fresh_run.stage.as_str()) {
        return (
            ExpediterActionOutcome::Deferred,
            format!(
                "Deferred: run stage `{}` is no longer an active worker stage before nudge.",
                fresh_run.stage
            ),
        );
    }
    if let Err(reason) = validate_nudge_stall_evidence(cfg, &fresh_run, sweep_input, now) {
        return (ExpediterActionOutcome::Deferred, reason.to_owned());
    }
    match db
        .read_handle()
        .has_pending_question_for_run(&fresh_run.id, fresh_run.attempt)
        .await
    {
        Ok(true) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: run acquired a pending owner decision/question during worker inspection."
                    .to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: could not verify pending-question state before worker nudge.".to_owned(),
            );
        }
        Ok(false) => {}
    }
    if read_execution_hold(db).await != ExecutionHoldState::Clear {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: execution_hold became active or unreadable before worker nudge.".to_owned(),
        );
    }

    let nudge_prompt = format!(
        "[Order Up Expediter check-in] Run {} ({}) has been silent in `{}` with no stage movement. \
         Please report current status, finish any remaining work, or ask a concise blocking question if you need owner input.",
        proposal.identifier, run.id, run.stage
    );
    match paseo.send_agent(agent_uuid, &nudge_prompt).await {
        Ok(()) => (
            ExpediterActionOutcome::Executed,
            format!(
                "Sent bounded check-in nudge to idle worker {} for {}.",
                &agent_uuid.to_string()[..8],
                proposal.identifier
            ),
        ),
        Err(err) => {
            let sanitized = sanitize_display_text(&err.to_string());
            tracing::warn!(
                run_id = %run.id,
                agent_id = %agent_uuid,
                error = %sanitized,
                "order-up expediter: failed to send worker nudge"
            );
            (
                ExpediterActionOutcome::Failed,
                format!(
                    "Failed to deliver check-in nudge to worker {} for {} due to Paseo adapter error.",
                    &agent_uuid.to_string()[..8],
                    proposal.identifier
                ),
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_active_ci_revise(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    registry: &ProjectRegistry,
    configured_owner: &str,
    cfg: &ExpediterConfig,
    run: &order_up_core::model::RunRow,
    proposal: &ExpediterProposal,
    sweep_input: Option<&RunDriveInput>,
    now: OffsetDateTime,
) -> (ExpediterActionOutcome, String) {
    let now_unix = now.unix_timestamp();
    let now_nanos = now.unix_timestamp_nanos();
    if !crate::Controller::direct_queue_allowed() {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: direct queuing is disabled on this dedicated controller.".to_owned(),
        );
    }
    if run.stage != "pr_open" {
        return (
            ExpediterActionOutcome::Deferred,
            format!("Deferred: run stage is `{}`, not `pr_open`.", run.stage),
        );
    }
    match db
        .read_handle()
        .has_pending_question_for_run(&run.id, run.attempt)
        .await
    {
        Ok(true) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: run has a pending owner decision/question.".to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: unable to confirm absence of pending questions.".to_owned(),
            );
        }
        Ok(false) => {}
    }
    let Some(profile) = registry.targets.get(&run.target_id) else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: target profile not found in registry.".to_owned(),
        );
    };
    if !profile.pr_advance.auto_revise_on_owner_changes {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: target has `pr_advance.auto_revise_on_owner_changes = false`.".to_owned(),
        );
    }
    let Some(pr_url) = run.pr_url.as_deref() else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: run has no PR URL.".to_owned(),
        );
    };
    let Some(pr_ref) = parse_pr_in_repository(pr_url, &profile.repository) else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: PR URL does not match target repository.".to_owned(),
        );
    };
    // Prefer `published_head` over `head` to match `collect_expediter_inputs` and
    // `pr_watch` after clean rebases where `published_head` tracks the pushed PR commit.
    let Some(tracked_head) = run
        .published_head
        .as_deref()
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .or_else(|| run.head.as_deref().map(str::trim).filter(|h| !h.is_empty()))
        .filter(|h| h.len() == 40 && h.bytes().all(|b| b.is_ascii_hexdigit()))
    else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: run does not have a valid 40-hex tracked head.".to_owned(),
        );
    };
    let observed_failed_records: Vec<ObservedFailingCiCheck> = match sweep_input {
        Some(inp)
            if inp.has_verified_ci_observation
                && inp.has_verified_owner_feedback
                && !inp.ci_observation_invalid
                && !inp.owner_feedback_invalid
                && !inp.has_owner_changes_requested
                && !inp.has_unhandled_owner_changes
                && inp.attempt == run.attempt
                && inp.pr_url.as_deref().map(normalize_pr_url)
                    == Some(normalize_pr_url(pr_url))
                && inp.tracked_head.as_deref() == Some(tracked_head) =>
        {
            grace_elapsed_failing_check_records_at_nanos(inp, cfg, now_nanos)
        }
        _ => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: CI or owner-feedback observations are missing, stale, invalid, or awaiting owner changes."
                    .to_owned(),
            );
        }
    };
    if observed_failed_records.is_empty() {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: no grace-elapsed failing CI check names available.".to_owned(),
        );
    }

    // Fail closed if auto-revise ledger is unreadable/malformed (strict raw text
    // decoding rejects duplicate JSON keys recursively).
    match db
        .read_handle()
        .setting_raw_text(PR_AUTO_REVISE_SETTING_KEY)
        .await
    {
        Ok(raw_text) => {
            if AutoReviseLedger::try_parse_str(raw_text.as_deref()).is_err() {
                return (
                    ExpediterActionOutcome::Deferred,
                    "Deferred: pr_auto_revise_state ledger is malformed.".to_owned(),
                );
            }
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: unable to read pr_auto_revise_state ledger.".to_owned(),
            );
        }
    }

    let info = match github
        .inspect_pr_for_landing(&profile.repository, pr_ref.number())
        .await
    {
        Ok(info) => info,
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: failed to re-inspect live PR on GitHub.".to_owned(),
            );
        }
    };
    if let Err(reason) =
        check_revisable_pr(&info, &profile.repository, &profile.branch, pr_ref.number())
    {
        return (
            ExpediterActionOutcome::Deferred,
            format!("Deferred: {reason}"),
        );
    }
    if parse_pr_in_repository(&info.url, &profile.repository)
        .is_none_or(|url_ref| url_ref.number() != pr_ref.number())
    {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: live PR URL does not match requested PR identity.".to_owned(),
        );
    }
    if info.is_draft {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: PR is in draft state.".to_owned(),
        );
    }
    if info.checks.incomplete || info.review_decision_invalid {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: live PR landing inspection returned incomplete, malformed, or partial-error evidence."
                .to_owned(),
        );
    }
    if !matches!(
        info.review_decision.as_deref(),
        None | Some("APPROVED" | "REVIEW_REQUIRED")
    ) {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: PR has CHANGES_REQUESTED or unrecognized review decision.".to_owned(),
        );
    }
    if run
        .published_branch
        .as_deref()
        .is_some_and(|b| b != info.head_ref_name)
    {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: PR head branch does not match run published branch.".to_owned(),
        );
    }
    if info.head_ref_oid != tracked_head {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: PR head moved since CI observation.".to_owned(),
        );
    }
    if let Err(reason) = verify_live_owner_reviews_clean(
        github,
        &profile.repository,
        pr_ref.number(),
        tracked_head,
        configured_owner,
    )
    .await
    {
        return (ExpediterActionOutcome::Deferred, reason);
    }
    // Revalidate against the live REQUIRED GitHub Actions check set on this
    // exact tracked commit (matching `pr_watch`'s `required_ci_checks` source,
    // excluding optional checks and `StatusContext` entries) and hash exact
    // original raw check bytes without trimming so names like `"build"` and
    // `"build "` never collide. Legacy observations without `name_hash` stay
    // readable for display/classification (`WaitingExternal` / shadow), but
    // defer Active CI revision until `pr_watch` refreshes them with `name_hash`.
    let required_report = match github
        .required_ci_checks(&profile.repository, pr_ref.number(), tracked_head)
        .await
    {
        Ok(report) => report,
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: failed to re-inspect live required CI checks on GitHub.".to_owned(),
            );
        }
    };
    let grace_nanos = i128::from(cfg.pr_ci_grace_secs) * 1_000_000_000;
    let Some(live_required_failures) =
        crate::pr_watch::active_required_failing_checks(&required_report)
    else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: live required CI report contains timestamp-ambiguous check evidence."
                .to_owned(),
        );
    };
    let mut all_live_active_hashes: BTreeSet<String> = BTreeSet::new();
    let mut live_grace_elapsed_by_hash: BTreeMap<String, String> = BTreeMap::new();
    for check in live_required_failures {
        if check.name.trim().is_empty() {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: live required CI failure lacks a usable check name.".to_owned(),
            );
        }
        let hash = ci_check_identity(&check.name);
        all_live_active_hashes.insert(hash.clone());
        // Validate the latest live failure's own completion timestamp
        // against `cfg.pr_ci_grace_secs` with full subsecond precision so a
        // fresh same-name rerun failure never passes early due to truncation.
        let Some(live_completed_nanos) = check
            .completed_at
            .as_deref()
            .and_then(order_up_core::parse_strict_rfc3339_utc)
            .map(OffsetDateTime::unix_timestamp_nanos)
        else {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: live required CI report contains timestamp-ambiguous check evidence."
                    .to_owned(),
            );
        };
        if now_nanos.saturating_sub(live_completed_nanos) >= grace_nanos {
            live_grace_elapsed_by_hash.insert(hash, sanitize_display_text(check.name.trim()));
        }
    }
    let mut observed_by_hash: BTreeMap<String, String> = BTreeMap::new();
    for obs in observed_failed_records {
        let Some(lookup_hash) = obs.identity_hash else {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: observed failing CI checks lack lossless identity hashes; awaiting PR watch refresh."
                    .to_owned(),
            );
        };
        let display = sanitize_display_text(obs.display_name.trim());
        let display = if display.is_empty() {
            live_grace_elapsed_by_hash
                .get(&lookup_hash)
                .cloned()
                .unwrap_or_else(|| "unnamed-check".to_owned())
        } else {
            display
        };
        observed_by_hash.entry(lookup_hash).or_insert(display);
    }
    // Require exact identity-set equality between the grace-elapsed observed
    // check set, ALL currently failing live required checks, and the live
    // grace-elapsed required check set (deferring on any partial overlap or
    // newly failing/recovered check mismatch).
    if observed_by_hash.is_empty()
        || !observed_by_hash.keys().eq(all_live_active_hashes.iter())
        || !observed_by_hash
            .keys()
            .eq(live_grace_elapsed_by_hash.keys())
    {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: live failing required CI check set does not exactly match the grace-elapsed observed check set."
                .to_owned(),
        );
    }
    let matched_identity_keys: Vec<String> = observed_by_hash.keys().cloned().collect();
    let failed_checks: Vec<String> = observed_by_hash.into_values().collect();

    let active_runs = match db.runs_in_stages(ACTIVE_STAGES).await {
        Ok(runs) => runs,
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: could not verify conflicting active runs.".to_owned(),
            );
        }
    };
    if conflicting_revision_owner(
        &active_runs,
        Some(&run.id),
        &run.target_id,
        &info.url,
        &info.head_ref_name,
    )
    .is_some()
    {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: another active revision already owns this PR/branch.".to_owned(),
        );
    }
    match db
        .read_handle()
        .list_land_queue(
            Some(&profile.repository),
            Some(pr_ref.number()),
            None,
            true,
            1,
        )
        .await
    {
        Ok(entries) if !entries.is_empty() => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: PR is already active or blocked in the Land Queue.".to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: could not verify Land Queue state.".to_owned(),
            );
        }
        Ok(_) => {}
    }

    let canonical_pr_url = pr_ref.canonical_url();
    let normalized_for_key = normalize_pr_url(&canonical_pr_url);
    let batch_key = ci_revise_batch_key(&normalized_for_key, tracked_head, &matched_identity_keys);
    let run_uuid = deterministic_ci_revise_uuid(&batch_key);
    let short_head = &tracked_head[..12];
    let checks_summary = failed_checks
        .iter()
        .take(5)
        .map(|c| order_up_core::land_queue::scrub_secrets(c))
        .collect::<Vec<_>>()
        .join(", ");
    let title = format!(
        "Fix failing CI on PR #{}: {checks_summary}",
        pr_ref.number()
    );
    let instructions = format!(
        "Expediter active CI recovery for PR #{} ({canonical_pr_url}) on head `{short_head}`.\n\
         Failing checks: {checks_summary}.\n\
         Investigate the root cause of these failing checks on branch `{}`, apply a minimal targeted fix, \
         re-run local verification, and push fast-forward commits to the existing PR branch without force-pushing.",
        pr_ref.number(),
        info.head_ref_name
    );
    let task_spec = json!({
        "inputs": {
            "kind": PR_REVISE_TASK,
            "pr_number": pr_ref.number(),
            "pr_url": canonical_pr_url,
            "head_branch": info.head_ref_name,
            "queued_head": info.head_ref_oid,
            "auto_revise_batch_key": batch_key,
            "source_run_id": run.id,
            "expediter_ci_checks": failed_checks,
        }
    })
    .to_string();

    let issue_id = synthetic_trackerless_issue_id(run_uuid);
    let fingerprint = trackerless_fingerprint(&run.target_id, &title, &instructions);
    let run_req = InsertRunRequest {
        run_id: Some(run_uuid.to_string()),
        issue_id,
        identifier: run.identifier.clone(),
        title,
        instructions,
        fingerprint,
        target_id: run.target_id.clone(),
        profile_hash: profile.digest(),
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: Some(task_spec),
        feedback_parent: Some(run.id.clone()),
        attach_kind: Some("refit".to_owned()),
        initial_stage: "queued".to_owned(),
        initial_summary: format!(
            "Expediter auto-queued CI revision for PR #{} ({short_head}).",
            pr_ref.number()
        ),
    };
    let admit_req = match AdmitAutoReviseRunRequest::try_new(AdmitAutoReviseRunInput {
        run_req,
        parent_run_id: run.id.clone(),
        expected_parent_attempt: Some(run.attempt),
        target_id: run.target_id.clone(),
        pr_number: pr_ref.number(),
        normalized_pr_url: canonical_pr_url,
        head_branch: info.head_ref_name,
        tracked_head: tracked_head.to_owned(),
        batch_key,
        review_count: 0,
        max_auto_revisions_per_pr: profile.pr_advance.max_auto_revisions_per_pr,
        auto_revise_cooldown_secs: profile.pr_advance.auto_revise_cooldown_secs,
        repository: profile.repository.clone(),
        forge_authority: profile.trusted_forge_authority(),
        now_unix,
        expediter_ci_guard: Some(order_up_db::ExpediterCiAdmitGuard {
            expected_owner: configured_owner.to_owned(),
            expected_failed_identities: matched_identity_keys,
            ci_grace_secs: cfg.pr_ci_grace_secs,
            now_nanos: Some(now_nanos),
        }),
    }) {
        Ok(req) => req,
        Err(err) => {
            let sanitized = sanitize_display_text(&err.to_string());
            tracing::warn!(
                run_id = %run.id,
                pr_number = pr_ref.number(),
                error = %sanitized,
                "order-up expediter: invalid CI auto-revise request"
            );
            return (
                ExpediterActionOutcome::Deferred,
                format!(
                    "Deferred: CI auto-revise request for PR #{} failed policy validation.",
                    pr_ref.number()
                ),
            );
        }
    };

    match db.admit_auto_revise_run(admit_req).await {
        Ok(AutoReviseAdmitOutcome::Queued(q)) if q.newly_inserted => (
            ExpediterActionOutcome::Executed,
            format!(
                "Enqueued bounded CI `pr-revise` run {} for PR #{} ({short_head}).",
                q.run_id,
                pr_ref.number()
            ),
        ),
        Ok(AutoReviseAdmitOutcome::Queued(_)) => (
            ExpediterActionOutcome::Deferred,
            format!(
                "Deferred: CI revision for PR #{} was already enqueued.",
                pr_ref.number()
            ),
        ),
        Ok(AutoReviseAdmitOutcome::AlreadyHandled) => (
            ExpediterActionOutcome::Deferred,
            format!(
                "Deferred: CI failure batch on PR #{} was already handled.",
                pr_ref.number()
            ),
        ),
        Ok(AutoReviseAdmitOutcome::CapReached(cap)) => (
            ExpediterActionOutcome::Deferred,
            format!(
                "Deferred: PR #{} reached auto-revise cap ({}/{}).",
                pr_ref.number(),
                cap.queued,
                cap.cap
            ),
        ),
        Ok(AutoReviseAdmitOutcome::Cooldown(cd)) => (
            ExpediterActionOutcome::Deferred,
            format!(
                "Deferred: PR #{} in auto-revise cooldown ({}s remaining).",
                pr_ref.number(),
                cd.remaining_secs
            ),
        ),
        Ok(AutoReviseAdmitOutcome::ConflictingRun(conflict)) => (
            ExpediterActionOutcome::Deferred,
            format!(
                "Deferred: conflicting active run {} in `{}`.",
                conflict.run_id, conflict.stage
            ),
        ),
        Ok(AutoReviseAdmitOutcome::LandQueueActive(lq_state)) => (
            ExpediterActionOutcome::Deferred,
            format!("Deferred: PR is actively owned by Land Queue (state `{lq_state}`)."),
        ),
        Ok(AutoReviseAdmitOutcome::ParentStale) => (
            ExpediterActionOutcome::Deferred,
            "Deferred: parent run is no longer eligible inside admission tx.".to_owned(),
        ),
        Ok(AutoReviseAdmitOutcome::HoldActive | AutoReviseAdmitOutcome::HoldUnreadable(_)) => (
            ExpediterActionOutcome::Deferred,
            "Deferred: execution_hold became active or unreadable inside admission tx.".to_owned(),
        ),
        Ok(AutoReviseAdmitOutcome::LedgerUnreadable(_)) => (
            ExpediterActionOutcome::Deferred,
            "Deferred: auto-revise ledger unreadable inside admission tx.".to_owned(),
        ),
        Err(err) => {
            let sanitized = sanitize_display_text(&err.to_string());
            tracing::warn!(
                run_id = %run.id,
                pr_number = pr_ref.number(),
                error = %sanitized,
                "order-up expediter: failed to admit CI revision"
            );
            (
                ExpediterActionOutcome::Failed,
                format!(
                    "Failed to admit CI revision for {} due to database write error.",
                    proposal.identifier
                ),
            )
        }
    }
}

fn validate_auto_land_sweep_evidence(
    cfg: &ExpediterConfig,
    run: &order_up_core::model::RunRow,
    sweep_input: Option<&RunDriveInput>,
    now: OffsetDateTime,
) -> std::result::Result<(), &'static str> {
    if run.stage != "pr_open" {
        return Err("Deferred: run stage is no longer `pr_open`.");
    }
    let Some(inp) = sweep_input else {
        return Err("Deferred: missing sweep evidence for automatic Land Queue enrollment.");
    };
    if inp.ci_observation_invalid
        || inp.owner_feedback_invalid
        || inp.has_owner_changes_requested
        || inp.has_unhandled_owner_changes
        || !inp.failing_ci_checks.is_empty()
    {
        return Err(
            "Deferred: CI or owner-feedback observations are invalid, failing, or awaiting owner changes.",
        );
    }
    if !inp.has_verified_ci_observation || !inp.has_verified_owner_feedback {
        return Err(
            "Deferred: exact-head CI or owner-feedback observations are absent or stale; awaiting PR watch refresh.",
        );
    }
    if inp.stage != "pr_open" || inp.attempt != run.attempt {
        return Err("Deferred: run stage or attempt changed since sweep observation.");
    }
    let Some(cur_pr_url) = run
        .pr_url
        .as_deref()
        .map(normalize_pr_url)
        .filter(|u| !u.is_empty())
    else {
        return Err("Deferred: run has no PR URL.");
    };
    if inp.pr_url.as_deref().map(normalize_pr_url).as_deref() != Some(cur_pr_url.as_str()) {
        return Err("Deferred: run PR URL changed since sweep observation.");
    }
    let current_tracked_head = run
        .published_head
        .as_deref()
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .or_else(|| run.head.as_deref().map(str::trim).filter(|h| !h.is_empty()))
        .filter(|h| h.len() == 40 && h.bytes().all(|b| b.is_ascii_hexdigit()));
    let current_head = run
        .head
        .as_deref()
        .map(str::trim)
        .filter(|h| h.len() == 40 && h.bytes().all(|b| b.is_ascii_hexdigit()));
    let (Some(tracked), Some(head), Some(obs_head)) = (
        current_tracked_head,
        current_head,
        inp.tracked_head
            .as_deref()
            .map(str::trim)
            .filter(|h| !h.is_empty()),
    ) else {
        return Err("Deferred: run tracked head is missing or invalid.");
    };
    if !tracked.eq_ignore_ascii_case(head) || !tracked.eq_ignore_ascii_case(obs_head) {
        return Err("Deferred: run tracked head changed since sweep observation.");
    }
    let Some(current_updated) = order_up_core::parse_strict_rfc3339_utc(&run.updated) else {
        return Err("Deferred: run updated timestamp is unreadable at dispatch.");
    };
    let stale_nanos = i128::from(cfg.pr_review_stale_secs) * 1_000_000_000;
    if now
        .unix_timestamp_nanos()
        .saturating_sub(current_updated.unix_timestamp_nanos())
        < stale_nanos
    {
        return Err("Deferred: open PR is no longer past stale-review threshold at dispatch.");
    }
    Ok(())
}

/// Re-verifies live owner reviews on GitHub right before Active CI revision or
/// Active auto-land admission so a transient REST timeout or newly submitted
/// `CHANGES_REQUESTED` review (including when aggregate `reviewDecision` is
/// `null`) can never be bypassed by an older cached `pr_owner_feedback` row.
async fn verify_live_owner_reviews_clean(
    github: &dyn GitHub,
    repository: &str,
    pr_number: u64,
    tracked_head: &str,
    configured_owner: &str,
) -> std::result::Result<(), String> {
    let owner = configured_owner.trim();
    if owner.is_empty() {
        return Err(
            "Deferred: configured owner is empty; cannot verify live owner reviews.".to_owned(),
        );
    }
    let feedback = github
        .owner_reviews(repository, pr_number, tracked_head, owner)
        .await
        .map_err(|_| "Deferred: failed to verify live owner reviews on GitHub.".to_owned())?;
    if feedback.invalid_review_states {
        return Err(
            "Deferred: live owner reviews returned invalid review state evidence.".to_owned(),
        );
    }
    let mut cr_ids = Vec::new();
    for review in &feedback.reviews {
        match review.state.as_str() {
            "CHANGES_REQUESTED" => {
                if review.id == 0 {
                    return Err(
                        "Deferred: live owner reviews returned invalid review identifier."
                            .to_owned(),
                    );
                }
                cr_ids.push(review.id);
            }
            "APPROVED" | "COMMENTED" | "DISMISSED" => {}
            _ => {
                return Err(
                    "Deferred: live owner reviews returned unrecognized review state.".to_owned(),
                );
            }
        }
    }
    // Any unsuperseded `CHANGES_REQUESTED` review on this head blocks Active
    // dispatch independently of `auto_revise_ledger.handled_batches`.
    if !cr_ids.is_empty() {
        return Err(
            "Deferred: live owner reviews include unsuperseded CHANGES_REQUESTED.".to_owned(),
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_active_auto_land(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    git: &GitOps,
    config: &ControllerConfig,
    registry: &ProjectRegistry,
    cfg: &ExpediterConfig,
    run: &order_up_core::model::RunRow,
    proposal: &ExpediterProposal,
    sweep_input: Option<&RunDriveInput>,
    now: OffsetDateTime,
) -> (ExpediterActionOutcome, String) {
    if let Err(reason) = validate_auto_land_sweep_evidence(cfg, run, sweep_input, now) {
        return (ExpediterActionOutcome::Deferred, reason.to_owned());
    }
    match db
        .read_handle()
        .has_pending_question_for_run(&run.id, run.attempt)
        .await
    {
        Ok(true) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: run has a pending owner decision/question.".to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: unable to verify pending-question state.".to_owned(),
            );
        }
        Ok(false) => {}
    }
    let Some(profile) = registry.targets.get(&run.target_id) else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: target profile not found in registry.".to_owned(),
        );
    };
    if profile.uses_git_queue() || profile.merge.mode != MergeMode::Review {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred (nudge only): target merge policy does not authorize automatic Land Queue enrollment."
                .to_owned(),
        );
    }
    match db.buzz_review(&run.id).await {
        Ok(Some(_)) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: run has an active named/held review policy.".to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: unable to verify named review state.".to_owned(),
            );
        }
        Ok(None) => {}
    }
    let Some(pr_url) = run.pr_url.as_deref() else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: run has no PR URL.".to_owned(),
        );
    };
    let Some(pr_ref) = parse_pr_in_repository(pr_url, &profile.repository) else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: PR URL does not match target repository.".to_owned(),
        );
    };
    let Some(tracked_head) = run
        .head
        .as_deref()
        .map(str::trim)
        .filter(|h| h.len() == 40 && h.bytes().all(|b| b.is_ascii_hexdigit()))
    else {
        return (
            ExpediterActionOutcome::Deferred,
            "Deferred: run does not have a valid 40-hex tracked head.".to_owned(),
        );
    };

    let active_runs = match db.runs_in_stages(ACTIVE_STAGES).await {
        Ok(runs) => runs,
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: could not verify conflicting active runs.".to_owned(),
            );
        }
    };
    match db.has_auto_merge_routed_marker(&run.id, tracked_head).await {
        Ok(true) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred (nudge only): reviewed head was already routed to human merge."
                    .to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: could not verify human-merge routing state.".to_owned(),
            );
        }
        Ok(false) => {}
    }
    match db
        .read_handle()
        .list_land_queue(
            Some(&profile.repository),
            Some(pr_ref.number()),
            None,
            false,
            500,
        )
        .await
    {
        Ok(entries) if entries.iter().any(|e| e.state.is_active()) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: PR is already active or blocked in the Land Queue.".to_owned(),
            );
        }
        Ok(entries)
            if entries.iter().any(|e| {
                e.run_id.as_deref() == Some(run.id.as_str())
                    && (e.queued_head.eq_ignore_ascii_case(tracked_head)
                        || e.rebased_head
                            .as_deref()
                            .is_some_and(|h| h.eq_ignore_ascii_case(tracked_head)))
            }) =>
        {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred (nudge only): reviewed head was already queued or settled in the Land Queue."
                    .to_owned(),
            );
        }
        Err(_) => {
            return (
                ExpediterActionOutcome::Deferred,
                "Deferred: could not verify Land Queue state.".to_owned(),
            );
        }
        Ok(_) => {}
    }

    // Perform ONE live GitHub inspection inside `auto_enroll_expediter_pr`,
    // apply ALL authority guards directly to that exact `LandingPrInfo` (no
    // two-inspection TOCTOU drift), verify exact-head proof & `AutoMergeBounds`,
    // and enforce `execution_hold` atomically inside the Land Queue write tx.
    let pr_number = pr_ref.number();
    if let Err(reason) = verify_live_owner_reviews_clean(
        github,
        &profile.repository,
        pr_number,
        tracked_head,
        &config.owner,
    )
    .await
    {
        return (ExpediterActionOutcome::Deferred, reason);
    }
    match crate::controller::auto_enroll_expediter_pr(
        config,
        db,
        github,
        git,
        run,
        profile,
        tracked_head,
        |info| {
            check_revisable_pr(info, &profile.repository, &profile.branch, pr_number)
                .map_err(|reason| format!("Deferred (external/non-controller PR): {reason}"))?;
            if parse_pr_in_repository(&info.url, &profile.repository)
                .is_none_or(|url_ref| url_ref.number() != pr_number)
            {
                return Err(
                    "Deferred: live PR URL does not match requested PR identity.".to_owned(),
                );
            }
            if info.state != PullRequestState::Open || info.is_draft {
                return Err("Deferred: PR is closed or still draft.".to_owned());
            }
            if run
                .published_branch
                .as_deref()
                .is_some_and(|b| b != info.head_ref_name)
            {
                return Err(
                    "Deferred: PR head branch does not match run published branch.".to_owned(),
                );
            }
            if info.head_ref_oid != tracked_head {
                return Err("Deferred: PR head changed after verified/reviewed head.".to_owned());
            }
            if info.checks.incomplete
                || info.checks.rollup_absent
                || !info.checks.failed.is_empty()
                || info.checks.pending > 0
            {
                return Err(format!(
                    "Deferred: PR checks incomplete, absent, or not cleanly passing (incomplete={}, rollup_absent={}, failing={}, pending={}).",
                    info.checks.incomplete,
                    info.checks.rollup_absent,
                    info.checks.failed.len(),
                    info.checks.pending
                ));
            }
            if info.unresolved_review_threads != Some(0) {
                return Err("Deferred: PR has unresolved or unverified review threads.".to_owned());
            }
            if info.review_decision_invalid
                || !matches!(
                    info.review_decision.as_deref(),
                    None | Some("APPROVED" | "REVIEW_REQUIRED")
                )
            {
                return Err(
                    "Deferred: PR review decision is missing, malformed, CHANGES_REQUESTED, or unverified."
                        .to_owned(),
                );
            }
            if !info.mergeable.eq_ignore_ascii_case("MERGEABLE")
                || !info.merge_state_status.eq_ignore_ascii_case("CLEAN")
            {
                return Err(format!(
                    "Deferred: PR merge state is not clean/up-to-date (mergeable={}, state={}).",
                    info.mergeable, info.merge_state_status
                ));
            }
            if info.all_commits_signed == Some(false) {
                return Err("Deferred: PR contains unsigned commits.".to_owned());
            }
            if conflicting_revision_owner(
                &active_runs,
                Some(&run.id),
                &run.target_id,
                &info.url,
                &info.head_ref_name,
            )
            .is_some()
            {
                return Err("Deferred: active revision run owns this PR/branch.".to_owned());
            }
            Ok(())
        },
    )
    .await
    {
        Ok(crate::controller::ExpediterAutoEnrollOutcome::Enrolled(enrolled)) => (
            ExpediterActionOutcome::Executed,
            format!(
                "Enrolled PR #{pr_number} ({}) into protected Land Queue (entry #{}).",
                proposal.identifier, enrolled.entry_id
            ),
        ),
        Ok(crate::controller::ExpediterAutoEnrollOutcome::Deferred(deferred)) => {
            (ExpediterActionOutcome::Deferred, deferred.reason)
        }
        Err(err) => {
            let sanitized = sanitize_display_text(&err.to_string());
            tracing::warn!(
                run_id = %run.id,
                pr_number,
                error = %sanitized,
                "order-up expediter: exact-head proof or live PR inspection failed"
            );
            (
                ExpediterActionOutcome::Deferred,
                format!(
                    "Deferred (nudge only): exact-head proof or live PR inspection failed for PR #{pr_number}."
                ),
            )
        }
    }
}

/// Confirmed Paseo delivery status for [`sync_expediter_paseo_thread`], modeled
/// independently of subsequent SQLite thread-metadata persistence so an
/// already-delivered Paseo message is never misclassified as `Failed`.
enum ThreadSyncOutcome {
    NotDelivered(PendingBriefBatch),
    Delivered(DeliveredBriefBatch),
    DeliveryFailed(PendingBriefBatch),
}

#[allow(clippy::too_many_arguments)]
async fn sync_expediter_paseo_thread(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
    registry: &ProjectRegistry,
    cfg: &ExpediterConfig,
    state: &ExpediterState,
    new_proposals: &[ExpediterProposal],
    action_records: &[ExpediterActionRecord],
    pending_briefs: PendingBriefBatch,
    now: OffsetDateTime,
    report: &mut ExpediterPassReport,
) -> (ThreadSyncOutcome, Vec<ExpediterActionRecord>) {
    let now_unix = now.unix_timestamp();
    let existing = state.thread.as_ref();
    let rotation_due = existing.and_then(|th| th.needs_rotation(cfg, now_unix));

    // Zero Paseo calls / zero LLM tokens when nothing new fired and no rotation is due.
    if new_proposals.is_empty()
        && action_records.is_empty()
        && pending_briefs.is_empty()
        && rotation_due.is_none()
    {
        return (ThreadSyncOutcome::NotDelivered(pending_briefs), Vec::new());
    }

    if read_execution_hold(db).await != ExecutionHoldState::Clear {
        return (ThreadSyncOutcome::NotDelivered(pending_briefs), Vec::new());
    }

    struct ThreadPostPlan {
        agent_uuid: Uuid,
        thread: ExpediterThreadState,
    }

    struct ThreadRotatePlan {
        retained_old: Option<Uuid>,
        prior_rotations: u32,
        reason: Option<ThreadRotationReason>,
    }

    enum ThreadAction {
        Defer,
        PostToLive(Box<ThreadPostPlan>),
        Rotate(ThreadRotatePlan),
    }

    let action = match existing {
        None => ThreadAction::Rotate(ThreadRotatePlan {
            retained_old: None,
            prior_rotations: 0,
            reason: None,
        }),
        Some(th) => match Uuid::parse_str(&th.agent_id) {
            Err(_) => {
                tracing::warn!(
                    "order-up expediter: stored thread agent_id is not a valid UUID; deferring fail-closed"
                );
                ThreadAction::Defer
            }
            Ok(agent_uuid) => match paseo.inspect_expediter_agent(agent_uuid).await {
                Ok(insp) => {
                    if !is_owned_expediter_agent(&insp, agent_uuid) {
                        tracing::warn!(
                            stored_id = %agent_uuid,
                            "order-up expediter: stored thread does not match owned Expediter role; refusing to message or rotate"
                        );
                        ThreadAction::Defer
                    } else if is_explicit_gone(&insp) {
                        ThreadAction::Rotate(ThreadRotatePlan {
                            retained_old: None,
                            prior_rotations: th.rotations,
                            reason: rotation_due,
                        })
                    } else if !is_confirmed_idle(&insp) {
                        let state = public_worker_busy_reason(&insp);
                        tracing::debug!(
                            agent_id = %agent_uuid,
                            state,
                            pending_permissions = insp.pending_permissions,
                            "order-up expediter: Expediter thread is not confirmed idle; deferring update/rotation"
                        );
                        ThreadAction::Defer
                    } else if let Some(reason) = rotation_due {
                        ThreadAction::Rotate(ThreadRotatePlan {
                            retained_old: Some(agent_uuid),
                            prior_rotations: th.rotations,
                            reason: Some(reason),
                        })
                    } else {
                        ThreadAction::PostToLive(Box::new(ThreadPostPlan {
                            agent_uuid,
                            thread: th.clone(),
                        }))
                    }
                }
                Err(AdapterError::Refused {
                    status: Some(404), ..
                }) => ThreadAction::Rotate(ThreadRotatePlan {
                    retained_old: None,
                    prior_rotations: th.rotations,
                    reason: rotation_due,
                }),
                Err(err) => {
                    let sanitized = sanitize_display_text(&err.to_string());
                    tracing::warn!(
                        agent_id = %agent_uuid,
                        error = %sanitized,
                        "order-up expediter: inspect_agent failed; deferring rotation/post fail-closed"
                    );
                    ThreadAction::Defer
                }
            },
        },
    };

    if read_execution_hold(db).await != ExecutionHoldState::Clear {
        return (ThreadSyncOutcome::NotDelivered(pending_briefs), Vec::new());
    }

    match action {
        ThreadAction::Defer => (ThreadSyncOutcome::NotDelivered(pending_briefs), Vec::new()),
        ThreadAction::PostToLive(mut post) => {
            if new_proposals.is_empty() && action_records.is_empty() && pending_briefs.is_empty() {
                return (ThreadSyncOutcome::NotDelivered(pending_briefs), Vec::new());
            }
            // Revalidate pending Action Briefs and refresh rendered state for both
            // pre-delivery and dispatch-time deferred briefs immediately before Paseo
            // digest delivery so stale questions cannot leak via Action Briefs,
            // `new_proposals`, or `tracked_runs`.
            let render_plan = prepare_delivery_render_plan(
                db,
                registry,
                &config.owner,
                cfg,
                state,
                new_proposals,
                action_records,
                pending_briefs,
                now,
            )
            .await;
            let pending_briefs = render_plan.surviving_briefs;
            let pre_delivery_deferred = render_plan.pre_delivery_deferred;
            if render_plan.effective_proposals.is_empty()
                && render_plan.render_action_records.is_empty()
                && pending_briefs.is_empty()
            {
                return (
                    ThreadSyncOutcome::NotDelivered(pending_briefs),
                    pre_delivery_deferred,
                );
            }
            if read_execution_hold(db).await != ExecutionHoldState::Clear {
                return (
                    ThreadSyncOutcome::NotDelivered(pending_briefs),
                    pre_delivery_deferred,
                );
            }
            let delivered = match brief_delivery::deliver_digest(
                paseo,
                post.agent_uuid,
                &render_plan.render_state,
                &render_plan.effective_proposals,
                &render_plan.render_action_records,
                pending_briefs,
                now_unix,
            )
            .await
            {
                Ok(delivered) => delivered,
                Err((err, batch)) => {
                    let sanitized = sanitize_display_text(&err.to_string());
                    tracing::warn!(
                        agent_id = %post.agent_uuid,
                        error = %sanitized,
                        "order-up expediter: failed to post digest to Expediter thread"
                    );
                    return (
                        ThreadSyncOutcome::DeliveryFailed(batch),
                        pre_delivery_deferred,
                    );
                }
            };
            // Paseo delivery is now confirmed; thread metadata persistence runs
            // best-effort and never downgrades confirmed delivery to Failed.
            report.thread_posted = true;
            post.thread.turn_count = post.thread.turn_count.saturating_add(1);
            post.thread.last_posted_at = now_unix;
            match RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                thread: post.thread,
            }) {
                Ok(req) => {
                    if let Err(err) = db.record_expediter_thread(req).await {
                        let sanitized = sanitize_display_text(&err.to_string());
                        tracing::warn!(
                            error = %sanitized,
                            "order-up expediter: delivered digest but failed to persist thread turn metadata"
                        );
                    }
                }
                Err(err) => {
                    let sanitized = sanitize_display_text(&err.to_string());
                    tracing::warn!(
                        error = %sanitized,
                        "order-up expediter: delivered digest but invalid thread metadata update"
                    );
                }
            }
            (
                ThreadSyncOutcome::Delivered(delivered),
                pre_delivery_deferred,
            )
        }
        ThreadAction::Rotate(plan) => {
            let (provider, model, mode, cwd) = match resolve_expediter_actor(db, paseo, config)
                .await
            {
                Ok(actor) => actor,
                Err(err) => {
                    let sanitized = sanitize_display_text(&err.to_string());
                    tracing::warn!(
                        error = %sanitized,
                        "order-up expediter: failed to resolve Expediter actor for thread launch"
                    );
                    return (
                        ThreadSyncOutcome::DeliveryFailed(pending_briefs),
                        Vec::new(),
                    );
                }
            };
            // Revalidate pending Action Briefs and refresh rendered state for both
            // pre-delivery and dispatch-time deferred briefs immediately before Paseo
            // handoff launch so stale questions cannot leak via Action Briefs,
            // `new_proposals`, or `tracked_runs`.
            let render_plan = prepare_delivery_render_plan(
                db,
                registry,
                &config.owner,
                cfg,
                state,
                new_proposals,
                action_records,
                pending_briefs,
                now,
            )
            .await;
            let pending_briefs = render_plan.surviving_briefs;
            let pre_delivery_deferred = render_plan.pre_delivery_deferred;
            if render_plan.effective_proposals.is_empty()
                && render_plan.render_action_records.is_empty()
                && pending_briefs.is_empty()
                && rotation_due.is_none()
            {
                return (
                    ThreadSyncOutcome::NotDelivered(pending_briefs),
                    pre_delivery_deferred,
                );
            }
            if read_execution_hold(db).await != ExecutionHoldState::Clear {
                return (
                    ThreadSyncOutcome::NotDelivered(pending_briefs),
                    pre_delivery_deferred,
                );
            }
            let (new_agent_id, delivered) = match brief_delivery::deliver_handoff(
                paseo,
                provider,
                model,
                mode,
                cwd,
                EXPEDITER_THREAD_TITLE.to_owned(),
                &render_plan.render_state,
                plan.reason,
                &render_plan.effective_proposals,
                &render_plan.render_action_records,
                pending_briefs,
                now_unix,
            )
            .await
            {
                Ok(res) => res,
                Err((err, batch)) => {
                    let sanitized = sanitize_display_text(&err.to_string());
                    tracing::warn!(
                        error = %sanitized,
                        "order-up expediter: failed to launch Expediter thread"
                    );
                    return (
                        ThreadSyncOutcome::DeliveryFailed(batch),
                        pre_delivery_deferred,
                    );
                }
            };
            // Retain the prior dedicated Expediter thread without automatic
            // archival until Paseo supports atomic server-side conditional idle
            // archival (a separate idle check and archive can cancel an owner
            // turn that starts between them).
            if let Some(old_id) = plan.retained_old {
                tracing::info!(
                    old_agent_id = %old_id,
                    new_agent_id = %new_agent_id,
                    "order-up expediter: rotated thread and retained prior dedicated thread without automatic archival"
                );
            }
            let rotated = existing.is_some();
            // Paseo launch delivery is now confirmed.
            report.thread_posted = true;
            report.thread_rotated = rotated;
            let thread = ExpediterThreadState {
                agent_id: new_agent_id.to_string(),
                created_at: now_unix,
                turn_count: 1,
                last_posted_at: now_unix,
                rotations: if rotated {
                    plan.prior_rotations.saturating_add(1)
                } else {
                    plan.prior_rotations
                },
                last_rotated_at: rotated.then_some(now_unix),
            };
            match RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                thread,
            }) {
                Ok(req) => {
                    if let Err(err) = db.record_expediter_thread(req).await {
                        let sanitized = sanitize_display_text(&err.to_string());
                        tracing::warn!(
                            error = %sanitized,
                            "order-up expediter: launched thread but failed to persist thread pointer"
                        );
                    }
                }
                Err(err) => {
                    let sanitized = sanitize_display_text(&err.to_string());
                    tracing::warn!(
                        error = %sanitized,
                        "order-up expediter: launched thread but invalid thread pointer metadata"
                    );
                }
            }
            (
                ThreadSyncOutcome::Delivered(delivered),
                pre_delivery_deferred,
            )
        }
    }
}

async fn resolve_expediter_actor(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
) -> Result<(String, String, String, std::path::PathBuf)> {
    let policy = config.load_agent_policy();
    let stored_agents = db.setting_value("agents").await.ok().flatten();
    let prefs = policy.effective_preferences(stored_agents.as_ref());
    let live_providers = paseo.providers().await.unwrap_or_default();
    let watcher_cfg = BuilderWatcherConfig::default();
    let (provider, model, mode) = select_watcher_actor(
        &watcher_cfg,
        &policy,
        &prefs,
        &live_providers,
        &BTreeMap::new(),
    )?;
    let cwd = watcher_cwd(
        &config.state,
        &provider,
        Path::new(crate::advisor::DEFAULT_COOK_WORK_ROOT),
    )?;
    Ok((provider, model, mode, cwd))
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::expediter::RunDriveInput;

    #[test]
    fn validate_nudge_stall_evidence_rejects_restarted_attempt_swapped_worker_and_fresh_update() {
        let now = OffsetDateTime::now_utc();
        let now_unix = now.unix_timestamp();
        let cfg = ExpediterConfig {
            mode: ExpediterMode::Active,
            ..Default::default()
        };
        let old_agent = Uuid::new_v4();
        let new_agent = Uuid::new_v4();
        let stalled_at = now_unix - 3_000;
        let fresh_ts = order_up_core::format_utc_seconds(now - time::Duration::seconds(60));
        let stalled_ts = order_up_core::format_utc_seconds(now - time::Duration::seconds(3_000));

        let observed = RunDriveInput {
            run_id: "run-nudge-recheck".to_owned(),
            identifier: "DEMO-NUDGE".to_owned(),
            target_id: "demo".to_owned(),
            stage: "coding".to_owned(),
            attempt: 1,
            agent_id: Some(old_agent.to_string()),
            cancel: false,
            updated_unix: stalled_at,
            updated_nanos: None,
            updated_invalid: false,
            pr_url: None,
            tracked_head: None,
            has_pending_question: false,
            pending_question_id: None,
            pending_question_created_nanos: None,
            pending_question_ambiguous: false,
            in_active_land_queue: false,
            has_active_revise_run: false,
            failing_ci_checks: Vec::new(),
            failing_ci_check_times: BTreeMap::new(),
            failing_ci_check_records: Vec::new(),
            ci_failed_since_unix: None,
            ci_observation_invalid: false,
            has_verified_ci_observation: true,
            has_unhandled_owner_changes: false,
            has_owner_changes_requested: false,
            owner_feedback_invalid: false,
            has_verified_owner_feedback: true,
            auto_revise_enabled: false,
            auto_revise_cap_reached: false,
            auto_revise_budget_unreadable: false,
            auto_bounds_enabled: false,
        };
        let base_run = order_up_core::model::RunRow {
            id: "run-nudge-recheck".to_owned(),
            issue_id: 1,
            identifier: "DEMO-NUDGE".to_owned(),
            title: "Nudge test".to_owned(),
            instructions: String::new(),
            fingerprint: "fp".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            order_id: None,
            stage: "coding".to_owned(),
            attempt: 1,
            cancel: 0,
            summary: String::new(),
            pr_url: None,
            published_branch: None,
            published_head: None,
            head: None,
            base: None,
            tree: None,
            agent_id: Some(old_agent.to_string()),
            created: stalled_ts.clone(),
            updated: stalled_ts,
        };

        // Matching stage, attempt, worker, and elapsed stall -> allowed.
        assert!(validate_nudge_stall_evidence(&cfg, &base_run, Some(&observed), now).is_ok());

        // 1. Restarted on attempt 2 with a new idle worker -> MUST defer.
        let mut restarted = base_run.clone();
        restarted.attempt = 2;
        restarted.agent_id = Some(new_agent.to_string());
        assert!(validate_nudge_stall_evidence(&cfg, &restarted, Some(&observed), now).is_err());

        // 2. Same attempt and worker, but `updated` moved forward below stall threshold -> MUST defer.
        let mut refreshed = base_run.clone();
        refreshed.updated = fresh_ts;
        assert!(validate_nudge_stall_evidence(&cfg, &refreshed, Some(&observed), now).is_err());

        // 3. Padded or malformed `run.updated` MUST fail closed (never trimmed).
        for bad_updated in [
            format!(" {}", base_run.updated),
            format!("{}\n", base_run.updated),
            base_run.updated.replacen('T', "X", 1),
            "9999-12-31T23:59:59-01:00".to_owned(),
        ] {
            let mut bad_ts_run = base_run.clone();
            bad_ts_run.updated = bad_updated.clone();
            assert!(
                validate_nudge_stall_evidence(&cfg, &bad_ts_run, Some(&observed), now).is_err(),
                "nudge validator must reject malformed/padded run.updated {bad_updated:?}"
            );
        }

        // 4. Same attempt/stage/stalled timestamp, but worker agent swapped -> MUST defer.
        let mut swapped = base_run;
        swapped.agent_id = Some(new_agent.to_string());
        assert!(validate_nudge_stall_evidence(&cfg, &swapped, Some(&observed), now).is_err());
    }

    #[test]
    fn validate_auto_land_sweep_evidence_rejects_attempt_head_url_and_fresh_update_drift() {
        let now = OffsetDateTime::now_utc();
        let now_unix = now.unix_timestamp();
        let cfg = ExpediterConfig {
            mode: ExpediterMode::Active,
            ..Default::default()
        };
        let head = "a".repeat(40);
        let new_head = "b".repeat(40);
        let stale_ts = order_up_core::format_utc_seconds(now - time::Duration::hours(6));
        let fresh_ts = order_up_core::format_utc_seconds(now - time::Duration::minutes(10));
        let pr_url = "https://github.com/example/demo/pull/701".to_owned();

        let observed = RunDriveInput {
            run_id: "run-land-recheck".to_owned(),
            identifier: "DEMO-LAND".to_owned(),
            target_id: "demo".to_owned(),
            stage: "pr_open".to_owned(),
            attempt: 1,
            agent_id: None,
            cancel: false,
            updated_unix: now_unix - 6 * 3600,
            updated_nanos: None,
            updated_invalid: false,
            pr_url: Some(pr_url.clone()),
            tracked_head: Some(head.clone()),
            has_pending_question: false,
            pending_question_id: None,
            pending_question_created_nanos: None,
            pending_question_ambiguous: false,
            in_active_land_queue: false,
            has_active_revise_run: false,
            failing_ci_checks: Vec::new(),
            failing_ci_check_times: BTreeMap::new(),
            failing_ci_check_records: Vec::new(),
            ci_failed_since_unix: None,
            ci_observation_invalid: false,
            has_verified_ci_observation: true,
            has_unhandled_owner_changes: false,
            has_owner_changes_requested: false,
            owner_feedback_invalid: false,
            has_verified_owner_feedback: true,
            auto_revise_enabled: false,
            auto_revise_cap_reached: false,
            auto_revise_budget_unreadable: false,
            auto_bounds_enabled: false,
        };
        let base_run = order_up_core::model::RunRow {
            id: "run-land-recheck".to_owned(),
            issue_id: 2,
            identifier: "DEMO-LAND".to_owned(),
            title: "Land test".to_owned(),
            instructions: String::new(),
            fingerprint: "fp".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: "ph".to_owned(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            order_id: None,
            stage: "pr_open".to_owned(),
            attempt: 1,
            cancel: 0,
            summary: String::new(),
            pr_url: Some(pr_url),
            published_branch: Some("order-up/demo-701".to_owned()),
            published_head: Some(head.clone()),
            head: Some(head),
            base: None,
            tree: None,
            agent_id: None,
            created: stale_ts.clone(),
            updated: stale_ts,
        };

        assert!(validate_auto_land_sweep_evidence(&cfg, &base_run, Some(&observed), now).is_ok());

        let mut new_attempt = base_run.clone();
        new_attempt.attempt = 2;
        assert!(
            validate_auto_land_sweep_evidence(&cfg, &new_attempt, Some(&observed), now).is_err()
        );

        let mut moved_head = base_run.clone();
        moved_head.head = Some(new_head.clone());
        moved_head.published_head = Some(new_head);
        assert!(
            validate_auto_land_sweep_evidence(&cfg, &moved_head, Some(&observed), now).is_err()
        );

        let mut moved_url = base_run.clone();
        moved_url.pr_url = Some("https://github.com/example/demo/pull/702".to_owned());
        assert!(validate_auto_land_sweep_evidence(&cfg, &moved_url, Some(&observed), now).is_err());

        let mut refreshed = base_run.clone();
        refreshed.updated = fresh_ts;
        assert!(validate_auto_land_sweep_evidence(&cfg, &refreshed, Some(&observed), now).is_err());

        // Padded or malformed `run.updated` MUST fail closed (never trimmed).
        for bad_updated in [
            format!(" {}", base_run.updated),
            format!("{}\n", base_run.updated),
            base_run.updated.replacen('T', "X", 1),
            "9999-12-31T23:59:59-01:00".to_owned(),
        ] {
            let mut bad_ts_run = base_run.clone();
            bad_ts_run.updated = bad_updated.clone();
            assert!(
                validate_auto_land_sweep_evidence(&cfg, &bad_ts_run, Some(&observed), now).is_err(),
                "auto-land validator must reject malformed/padded run.updated {bad_updated:?}"
            );
        }

        let mut missing_ci_obs = observed.clone();
        missing_ci_obs.has_verified_ci_observation = false;
        assert!(
            validate_auto_land_sweep_evidence(&cfg, &base_run, Some(&missing_ci_obs), now).is_err()
        );

        let mut missing_fb_obs = observed;
        missing_fb_obs.has_verified_owner_feedback = false;
        assert!(
            validate_auto_land_sweep_evidence(&cfg, &base_run, Some(&missing_fb_obs), now).is_err()
        );
    }

    #[test]
    fn validate_action_brief_evidence_binds_attempt_and_strict_nanos_updated() {
        let cfg = ExpediterConfig {
            mode: ExpediterMode::Active,
            needs_owner_brief_secs: 300,
            ..Default::default()
        };
        let t_upd = order_up_core::parse_strict_rfc3339_utc("2026-12-30T12:00:00.900Z").unwrap();
        let t_early = order_up_core::parse_strict_rfc3339_utc("2026-12-30T12:05:00.100Z").unwrap();
        let t_exact = order_up_core::parse_strict_rfc3339_utc("2026-12-30T12:05:00.900Z").unwrap();

        let observed = RunDriveInput {
            run_id: "run-brief-recheck".to_owned(),
            identifier: "DEMO-BRIEF".to_owned(),
            target_id: "demo".to_owned(),
            stage: "needs_you".to_owned(),
            attempt: 1,
            agent_id: None,
            cancel: false,
            updated_unix: t_upd.unix_timestamp(),
            updated_nanos: Some(t_upd.unix_timestamp_nanos()),
            updated_invalid: false,
            pr_url: None,
            tracked_head: None,
            has_pending_question: false,
            pending_question_id: None,
            pending_question_created_nanos: None,
            pending_question_ambiguous: false,
            in_active_land_queue: false,
            has_active_revise_run: false,
            failing_ci_checks: Vec::new(),
            failing_ci_check_times: BTreeMap::new(),
            failing_ci_check_records: Vec::new(),
            ci_failed_since_unix: None,
            ci_observation_invalid: false,
            has_verified_ci_observation: true,
            has_unhandled_owner_changes: false,
            has_owner_changes_requested: false,
            owner_feedback_invalid: false,
            has_verified_owner_feedback: true,
            auto_revise_enabled: false,
            auto_revise_cap_reached: false,
            auto_revise_budget_unreadable: false,
            auto_bounds_enabled: false,
        };

        // 1. Exact 300.0s elapsed on matching attempt (stage-only `needs_you` blocker) ->
        // allowed and MUST NOT claim a pending worker reply.
        let stage_reason =
            validate_action_brief_evidence(&cfg, &observed, Some(&observed), t_exact)
                .expect("stage-only needs_you blocker should be allowed");
        assert!(
            stage_reason.contains("requires owner decision") && !stage_reason.contains("reply"),
            "stage-only needs_you brief must not claim pending worker reply: {stage_reason}"
        );

        // 1a. Same-attempt `fresh_input.updated_nanos` advancing resets age and MUST defer!
        let mut fresher = observed.clone();
        fresher.updated_unix = t_early.unix_timestamp();
        fresher.updated_nanos = Some(t_early.unix_timestamp_nanos());
        assert!(
            validate_action_brief_evidence(&cfg, &fresher, Some(&observed), t_exact).is_err(),
            "newer updated_nanos in fresh snapshot must reset age and defer"
        );

        // 1b. Same-attempt new pending question arriving between sweep and dispatch with
        // unchanged old `runs.updated` MUST defer!
        let mut with_new_q = observed.clone();
        with_new_q.has_pending_question = true;
        with_new_q.pending_question_id = Some("q-new".to_owned());
        with_new_q.pending_question_created_nanos = Some(t_exact.unix_timestamp_nanos());
        assert!(
            validate_action_brief_evidence(&cfg, &with_new_q, Some(&observed), t_exact).is_err(),
            "new pending question arriving after sweep must defer stale brief"
        );

        // 1c. Same-attempt pending question with old `runs.updated` (`-20m`) ages from the
        // later of `runs.updated` and `pending_question_created_nanos`; replaced or ambiguous
        // questions defer even with unchanged old `runs.updated`!
        let t_old_upd = order_up_core::parse_strict_rfc3339_utc("2026-12-30T11:40:00Z").unwrap();
        let mut q_obs = observed.clone();
        q_obs.stage = "coding".to_owned();
        q_obs.updated_unix = t_old_upd.unix_timestamp();
        q_obs.updated_nanos = Some(t_old_upd.unix_timestamp_nanos());
        q_obs.has_pending_question = true;
        q_obs.pending_question_id = Some("q-1".to_owned());
        q_obs.pending_question_created_nanos = Some(t_upd.unix_timestamp_nanos());
        assert!(
            validate_action_brief_evidence(&cfg, &q_obs, Some(&q_obs), t_early).is_err(),
            "pending question aged 299.2s with 20m-old runs.updated must defer"
        );
        let q_reason = validate_action_brief_evidence(&cfg, &q_obs, Some(&q_obs), t_exact)
            .expect("pending question aged 300.0s must be allowed");
        assert!(q_reason.contains("pending worker question"));
        let mut q_replaced = q_obs.clone();
        q_replaced.pending_question_id = Some("q-2".to_owned());
        assert!(
            validate_action_brief_evidence(&cfg, &q_replaced, Some(&q_obs), t_exact).is_err(),
            "replaced pending question on same attempt with unchanged old runs.updated must defer"
        );
        let mut q_ambig = q_obs.clone();
        q_ambig.pending_question_ambiguous = true;
        assert!(
            validate_action_brief_evidence(&cfg, &q_ambig, Some(&q_obs), t_exact).is_err(),
            "ambiguous pending question evidence must defer"
        );

        // 2. 299.2s elapsed (fresh update / new question) -> MUST defer!
        assert!(validate_action_brief_evidence(&cfg, &observed, Some(&observed), t_early).is_err());

        // 3. Restarted run on attempt 2 (still NeedsOwner) -> MUST defer!
        let mut restarted_fresh = observed.clone();
        restarted_fresh.attempt = 2;
        assert!(
            validate_action_brief_evidence(&cfg, &restarted_fresh, Some(&observed), t_exact)
                .is_err()
        );

        // 4. Missing sweep evidence -> MUST defer!
        assert!(validate_action_brief_evidence(&cfg, &observed, None, t_exact).is_err());

        // 5. Invalid or missing `updated_nanos` in fresh snapshot -> MUST defer!
        let mut bad_ts = observed.clone();
        bad_ts.updated_invalid = true;
        bad_ts.updated_nanos = None;
        assert!(validate_action_brief_evidence(&cfg, &bad_ts, Some(&observed), t_exact).is_err());

        // 6. Run no longer classifies as NeedsOwner -> MUST defer!
        let mut driving_fresh = observed.clone();
        driving_fresh.stage = "coding".to_owned();
        assert!(
            validate_action_brief_evidence(&cfg, &driving_fresh, Some(&observed), t_exact).is_err()
        );
    }
}
