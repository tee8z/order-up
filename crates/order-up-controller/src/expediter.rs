//! Controller-side Workstream Expediter loop (`shadow`, opt-in `active`, or `off`)
//! and persistent Paseo `"Order Up Expediter"` thread manager.
//!
//! Zero-LLM spine when healthy:
//! - Classifies every open/active workstream run into [`ThreadDriveState`] from
//!   local SQLite state (runs, Land Queue, pending questions, cached PR CI &
//!   owner review observations, auto-revise cap ledger, `execution_hold`).
//! - Persists counts, tracked workstreams, and cooldown-deduplicated candidates
//!   atomically into `settings["workstream_expediter"]` via a validated
//!   non-`Clone` sole-writer token.
//! - In [`ExpediterMode::Shadow`] (default): records shadow proposals and
//!   manages one dedicated Paseo `"Order Up Expediter"` thread labeled
//!   `order-up.role=workstream-expediter` without mutating runs or PRs.
//! - In [`ExpediterMode::Active`] (opt-in): optionally records a local stall
//!   inspection when no CI work is planned. Dispatches only the bounded
//!   `EnqueueReviseForCi` action through live PR/CI/owner revalidation and the
//!   shared atomic `pr_advance` sole writer, recording durable outcome audits in
//!   `settings["workstream_expediter"].recent_actions`. Never replays shadow
//!   proposal history, never auto-merges, and performs no Paseo sends/launches.
//! - In [`ExpediterMode::Off`]: immediate kill switch; performs zero sweeps or
//!   mutations.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::Result;
use order_up_adapters::github::{GitHub, LandingReviewDecision};
use order_up_adapters::paseo::{
    AgentInspection, ExpediterDelivery, LaunchExpediterThreadRequest, Paseo, LABEL_HEAD,
    LABEL_REVIEW, LABEL_ROLE, LABEL_RUN, LABEL_SESSION, LABEL_WATCHER_RUN,
};
use order_up_core::config::ProjectRegistry;
use order_up_core::expediter::{
    build_thread_digest, build_thread_handoff, ci_check_identity, ci_revise_batch_key,
    decode_owner_feedback, evaluate_expediter_sweep, is_unknown_write_outcome_summary,
    sanitize_pr_url, ExpediterActionKind, ExpediterActionOutcome, ExpediterActionRecord,
    ExpediterConfig, ExpediterMode, ExpediterProposal, ExpediterState,
    PendingActiveCiAuthorization, EXPEDITER_PASEO_ROLE,
};
use order_up_core::lessons::{ORDER_UP_BRANCH_PREFIX, PR_REVISE_TASK};
use order_up_core::pr_advance::AutoReviseLedger;
use order_up_core::settings::ExecutionHoldState;
use order_up_db::{
    AdmitAutoReviseRunRequest, AdmitCiReviseRunInput, AutoReviseAdmitOutcome,
    ExpectedExpediterLedger, ExpediterCiAdmitGuard, ExpediterDispatch, ExpediterSweepOutcome,
    ExpediterSweepRecorded, InsertRunRequest, OrderUpWriteDb, RecordExpediterActionsInput,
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
use crate::pr_revise::{check_revisable_pr, conflicting_revision_owner, parse_pr_in_repository};

const EXPEDITER_THREAD_TITLE: &str = "Order Up Expediter";
const MAX_CI_TITLE_CHARS: usize = 240;
const MAX_CI_INSTRUCTIONS_CHARS: usize = 8_000;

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
pub(crate) struct ExpediterPassReport {
    pub proposals_recorded: usize,
    pub actions_executed: usize,
    pub actions_deferred: usize,
    pub actions_failed: usize,
}

pub(crate) fn effective_expediter_config(config: &ControllerConfig) -> ExpediterConfig {
    config.expediter.clone().unwrap_or_default()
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

fn clip_chars(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    let mut out: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn is_owned_expediter_agent(insp: &AgentInspection, expected_id: Uuid) -> bool {
    if expected_id.is_nil() || insp.id != expected_id.to_string() {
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

/// Runs one deterministic Workstream Expediter sweep (`shadow`, opt-in `active`,
/// or `off` kill switch).
pub(crate) async fn run_expediter_sweep(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    github: &dyn GitHub,
    controller: &crate::controller::Controller,
    now: OffsetDateTime,
) -> Result<ExpediterPassReport> {
    let config = controller.config();
    let cfg = effective_expediter_config(config);
    if cfg.mode == ExpediterMode::Off {
        return Ok(ExpediterPassReport::default());
    }
    cfg.validate()?;

    let now_unix = now.unix_timestamp();
    if now_unix <= 0 {
        return Ok(ExpediterPassReport::default());
    }
    let now_nanos = now.unix_timestamp_nanos();

    let registry = config.load_registry();
    let pass_heads: BTreeMap<String, String> = controller
        .expediter_pass_heads()
        .await?
        .into_iter()
        .filter_map(|(run_id, head)| {
            let trimmed = head.trim();
            if order_up_core::expediter::validate_safe_identity("pass_heads.run_id", &run_id)
                .is_ok()
                && !trimmed.is_empty()
            {
                Some((run_id, trimmed.to_owned()))
            } else {
                None
            }
        })
        .collect();
    let mut inputs = db.read_handle().collect_expediter_inputs(&registry).await?;
    for input in &mut inputs.run_inputs {
        input.include_pass(pass_heads.get(&input.run_id));
    }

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

    let plan = evaluate_expediter_sweep(
        &inputs.run_inputs,
        &prev_state.cooldowns,
        &cfg,
        inputs.hold_active,
        now,
    );

    let sweep_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: prev_state.thread.clone(),
            config: cfg.clone(),
            plan,
            terminal_runs_count: inputs.terminal_runs_count,
            now_unix,
            target_policies: order_up_core::expediter::ExpediterTargetPolicy::map_from_registry(
                &registry,
            ),
            pass_heads,
        },
        now_nanos,
    )?;

    let sweep_req = if cfg.mode == ExpediterMode::Active
        && config.expediter_stall_inspections
        && !inputs.hold_active
    {
        db.read_handle()
            .prepare_stall_inspection(sweep_req, &inputs.run_inputs, &prev_state)
            .await?
    } else {
        sweep_req
    };

    // Commit sweep state and cooldowns atomically BEFORE any active dispatch so
    // concurrent sweeps or restarts never re-dispatch the same candidate.
    let recorded = match db.record_expediter_sweep(sweep_req).await? {
        ExpediterSweepOutcome::Recorded(rec) => rec,
        ExpediterSweepOutcome::ThreadChanged => {
            tracing::warn!("order-up expediter: thread changed during sweep, deferring");
            return Ok(ExpediterPassReport::default());
        }
        ExpediterSweepOutcome::LedgerUnreadable(_) => {
            tracing::warn!(
                diagnostic = order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE,
                "order-up expediter: skipping write-tx sweep fail-closed"
            );
            return Ok(ExpediterPassReport::default());
        }
    };

    match cfg.mode {
        ExpediterMode::Off => Ok(ExpediterPassReport::default()),
        ExpediterMode::Shadow => {
            // Use the sole-writer transaction's hold decision and cooldown-filtered proposals.
            if cfg.paseo_thread_enabled
                && !recorded.hold_active
                && !recorded.new_proposals.is_empty()
            {
                if let Err(err) =
                    sync_expediter_paseo_thread(db, paseo, config, &recorded, now_unix).await
                {
                    let sanitized = order_up_core::land_queue::scrub_secrets(&err.to_string());
                    tracing::warn!(
                        error = %sanitized,
                        "order-up expediter: failed to sync Paseo Expediter thread"
                    );
                }
            }
            Ok(ExpediterPassReport {
                proposals_recorded: recorded.new_proposals.len(),
                ..ExpediterPassReport::default()
            })
        }
        ExpediterMode::Active => {
            // The sweep transaction already audited local notes. Only dispatch CI actions
            // from the current sweep's freshly revalidated `new_proposals` that
            // carry an exact durable `PendingActiveCiAuthorization`.
            // Never replays `state.recent_proposals`, never auto-merges, and
            // performs zero Paseo thread launches/sends/archives.
            let mut report = ExpediterPassReport {
                actions_executed: recorded.stall_inspections,
                ..ExpediterPassReport::default()
            };
            if recorded.hold_active || recorded.new_proposals.is_empty() {
                return Ok(report);
            }
            let origin_sweep_seq = recorded.state.sweep_seq;
            let origin_sweep_at = recorded.state.last_sweep_at.unwrap_or(now_unix);
            let auth_by_fp: BTreeMap<&str, &PendingActiveCiAuthorization> = recorded
                .state
                .pending_active_proposals
                .iter()
                .map(|a| (a.fingerprint.as_str(), a))
                .collect();
            let action_records = execute_active_proposals(
                db,
                github,
                config,
                &registry,
                &cfg,
                origin_sweep_seq,
                origin_sweep_at,
                &recorded.new_proposals,
                &auth_by_fp,
                now,
            )
            .await;
            for rec in &action_records {
                match rec.outcome {
                    ExpediterActionOutcome::Executed => report.actions_executed += 1,
                    ExpediterActionOutcome::Deferred => report.actions_deferred += 1,
                    ExpediterActionOutcome::Failed => report.actions_failed += 1,
                }
            }
            if !action_records.is_empty() {
                match RecordExpediterActionsRequest::try_new(RecordExpediterActionsInput {
                    config: cfg.clone(),
                    expected_sweep_seq: origin_sweep_seq,
                    expected_last_sweep_at: origin_sweep_at,
                    actions: action_records,
                }) {
                    Ok(req) => {
                        if let Err(err) = db.record_expediter_actions(req).await {
                            let sanitized =
                                order_up_core::land_queue::scrub_secrets(&err.to_string());
                            tracing::warn!(
                                error = %sanitized,
                                "order-up expediter: failed to persist active action audit records"
                            );
                        }
                    }
                    Err(err) => {
                        let sanitized = order_up_core::land_queue::scrub_secrets(&err.to_string());
                        tracing::warn!(
                            error = %sanitized,
                            "order-up expediter: invalid active action audit batch"
                        );
                    }
                }
            }
            Ok(report)
        }
    }
}

async fn read_execution_hold(db: &OrderUpWriteDb) -> ExecutionHoldState {
    match db.read_handle().read_execution_hold_strict().await {
        Ok(state) => state,
        Err(_) => ExecutionHoldState::Unreadable,
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_active_proposals(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    config: &ControllerConfig,
    registry: &ProjectRegistry,
    cfg: &ExpediterConfig,
    origin_sweep_seq: u64,
    origin_sweep_at: i64,
    proposals: &[ExpediterProposal],
    auth_by_fp: &BTreeMap<&str, &PendingActiveCiAuthorization>,
    now: OffsetDateTime,
) -> Vec<ExpediterActionRecord> {
    let now_unix = now.unix_timestamp();
    let mut records = Vec::with_capacity(proposals.len());

    for proposal in proposals {
        let (outcome, spawned_run_id, detail) = match read_execution_hold(db).await {
            ExecutionHoldState::Clear => match proposal.action {
                ExpediterActionKind::EnqueueReviseForCi => {
                    match auth_by_fp.get(proposal.fingerprint.as_str()).copied() {
                        Some(auth) => {
                            dispatch_active_ci_revise(
                                db,
                                github,
                                registry,
                                &config.owner,
                                cfg,
                                origin_sweep_seq,
                                origin_sweep_at,
                                proposal,
                                auth,
                                now,
                            )
                            .await
                        }
                        None => (
                            ExpediterActionOutcome::Deferred,
                            None,
                            "Deferred: proposal lacks a verified current-sweep Active CI authorization."
                                .to_owned(),
                        ),
                    }
                }
                _ => (
                    ExpediterActionOutcome::Deferred,
                    None,
                    format!(
                        "Deferred: active execution for `{}` is not enabled.",
                        proposal.action.as_str()
                    ),
                ),
            },
            ExecutionHoldState::Active => (
                ExpediterActionOutcome::Deferred,
                None,
                "Deferred: execution_hold is active at dispatch.".to_owned(),
            ),
            ExecutionHoldState::Unreadable => (
                ExpediterActionOutcome::Deferred,
                None,
                "Deferred: execution_hold is unreadable at dispatch.".to_owned(),
            ),
        };
        let mut rec = ExpediterActionRecord {
            fingerprint: proposal.fingerprint.clone(),
            run_id: proposal.run_id.clone(),
            identifier: proposal.identifier.clone(),
            target_id: proposal.target_id.clone(),
            pr_url: proposal.pr_url.clone(),
            action: proposal.action,
            outcome,
            detail,
            spawned_run_id,
            recorded_at: now_unix,
        };
        rec.sanitize_display_fields();
        records.push(rec);
    }

    records
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_active_ci_revise(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    registry: &ProjectRegistry,
    configured_owner: &str,
    cfg: &ExpediterConfig,
    origin_sweep_seq: u64,
    origin_sweep_at: i64,
    proposal: &ExpediterProposal,
    auth: &PendingActiveCiAuthorization,
    now: OffsetDateTime,
) -> (ExpediterActionOutcome, Option<String>, String) {
    let now_unix = now.unix_timestamp();
    let now_nanos = now.unix_timestamp_nanos();
    let defer = |msg: String| (ExpediterActionOutcome::Deferred, None, msg);

    if origin_sweep_seq == 0
        || origin_sweep_at <= 0
        || auth.sweep_seq != origin_sweep_seq
        || auth.fingerprint != proposal.fingerprint
        || auth.run_id != proposal.run_id
        || auth.target_id != proposal.target_id
        || auth.ci_authorization.validate().is_err()
        || auth.ci_authorization.expected_fingerprint(&auth.run_id) != auth.fingerprint
    {
        return defer(
            "Deferred: accepted Active CI authorization failed integrity validation.".to_owned(),
        );
    }
    let accepted_ci = &auth.ci_authorization;

    if !crate::Controller::direct_queue_allowed() {
        return defer(
            "Deferred: direct queuing is disabled on this dedicated controller.".to_owned(),
        );
    }
    let owner = configured_owner.trim();
    if owner.is_empty() {
        return defer("Deferred: controller owner is not configured.".to_owned());
    }

    let run = match db.read_handle().run_by_id(&proposal.run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => return defer("Deferred: parent run no longer exists.".to_owned()),
        Err(_) => return defer("Deferred: failed to re-read parent run from SQLite.".to_owned()),
    };
    if run.is_cancelled() || run.stage != "pr_open" {
        return defer(format!(
            "Deferred: parent run is no longer open in `pr_open` (stage=`{}`).",
            run.stage
        ));
    }
    if run.attempt != accepted_ci.attempt {
        return defer(
            "Deferred: parent run attempt drifted from accepted Active CI authorization."
                .to_owned(),
        );
    }
    if run.target_id != proposal.target_id {
        return defer("Deferred: parent run target_id drifted.".to_owned());
    }
    if is_unknown_write_outcome_summary(&run.summary) {
        return defer("Deferred: parent run has an unknown write outcome.".to_owned());
    }

    let Some(profile) = registry.targets.get(&run.target_id) else {
        return defer("Deferred: target profile not found in registry.".to_owned());
    };
    if profile.pr_advance.validate().is_err() {
        return defer("Deferred: target `pr_advance` policy is invalid.".to_owned());
    }
    if !profile.pr_advance.auto_revise_on_owner_changes {
        return defer(
            "Deferred: target has `pr_advance.auto_revise_on_owner_changes = false`.".to_owned(),
        );
    }

    let Some(pr_url) = run.pr_url.as_deref() else {
        return defer("Deferred: parent run has no PR URL.".to_owned());
    };
    let Some(pr_ref) = parse_pr_in_repository(pr_url, &profile.repository) else {
        return defer("Deferred: PR URL does not match target repository.".to_owned());
    };
    let canonical_pr_url = pr_ref.canonical_url();
    if canonical_pr_url != accepted_ci.normalized_pr_url {
        return defer(
            "Deferred: parent PR URL drifted from accepted Active CI authorization.".to_owned(),
        );
    }

    // Strict tracked-head resolution: only NULL `published_head` may fall back
    // to `head` (matching `resolve_tracked_pr_head` in `order-up-db`).
    let tracked_head = match run.published_head.as_deref() {
        Some(ph) if order_up_core::is_valid_git_sha1(ph) => ph,
        Some(_) => {
            return defer(
                "Deferred: parent run has invalid non-40-hex `published_head`.".to_owned(),
            );
        }
        None => match run.head.as_deref() {
            Some(h) if order_up_core::is_valid_git_sha1(h) => h,
            _ => {
                return defer("Deferred: parent run lacks a valid 40-hex tracked head.".to_owned());
            }
        },
    };
    if tracked_head != accepted_ci.tracked_head {
        return defer(
            "Deferred: tracked PR head drifted from accepted Active CI authorization.".to_owned(),
        );
    }

    // Verify consistent DB snapshot (untainted, no pending branch update, no
    // pending/unreadable questions, valid auto-revise ledger, verified clean
    // owner feedback, and grace-elapsed failing CI with lossless `name_hash`es).
    let snap = match db
        .read_handle()
        .active_ci_pr_snapshot(&run.id, run.attempt)
        .await
    {
        Ok(s) => s,
        Err(_) => {
            return defer("Deferred: failed to read cached PR observation snapshot.".to_owned());
        }
    };
    if snap.pr_watch_tainted {
        return defer("Deferred: PR observations are tainted pending refresh.".to_owned());
    }
    if snap.pending_branch_update {
        return defer("Deferred: PR has a pending or unreadable branch update.".to_owned());
    }
    if snap.has_blocking_question {
        return defer(
            "Deferred: parent run has a pending or unreadable owner question.".to_owned(),
        );
    }
    if AutoReviseLedger::try_parse_str(snap.auto_revise_ledger_raw_text.as_deref()).is_err() {
        return defer("Deferred: `pr_auto_revise_state` ledger is malformed.".to_owned());
    }

    let Some((fb_head, fb_url, fb_owner, valid_fb)) = snap.owner_fb else {
        return defer(
            "Deferred: verified current-head owner review feedback is unavailable.".to_owned(),
        );
    };
    if fb_head != tracked_head
        || fb_url != canonical_pr_url
        || !fb_owner.trim().eq_ignore_ascii_case(owner)
        || valid_fb.observed_nanos > now_nanos
        || valid_fb
            .latest_submitted_nanos
            .is_some_and(|t| t > now_nanos)
    {
        return defer(
            "Deferred: cached owner review feedback is stale, mismatched, or future-dated."
                .to_owned(),
        );
    }
    if valid_fb.has_changes_requested {
        return defer(
            "Deferred: PR has pending owner `CHANGES_REQUESTED` review feedback.".to_owned(),
        );
    }

    let Some((ci_head, ci_url, valid_ci)) = snap.ci_obs else {
        return defer("Deferred: verified current-head CI observation is unavailable.".to_owned());
    };
    if ci_head != tracked_head
        || ci_url != canonical_pr_url
        || valid_ci.observed_nanos > now_nanos
        || valid_ci.active_failures.is_empty()
    {
        return defer(
            "Deferred: cached CI observation is stale, clean, or future-dated.".to_owned(),
        );
    }
    let grace_nanos = i128::from(cfg.pr_ci_grace_secs) * 1_000_000_000;
    let mut cached_hashes: BTreeSet<String> = BTreeSet::new();
    for failure in &valid_ci.active_failures {
        let Some(ref hash) = failure.name_hash else {
            return defer(
                "Deferred: cached CI observation lacks lossless check hashes; awaiting PR watch refresh."
                    .to_owned(),
            );
        };
        if failure.completed_nanos > now_nanos
            || now_nanos
                .checked_sub(failure.completed_nanos)
                .is_none_or(|elapsed| elapsed < grace_nanos)
        {
            return defer(
                "Deferred: cached failing CI check has not yet elapsed the grace window."
                    .to_owned(),
            );
        }
        cached_hashes.insert(hash.clone());
    }
    if cached_hashes.len() != accepted_ci.failing_identities.len()
        || !cached_hashes
            .iter()
            .eq(accepted_ci.failing_identities.iter())
    {
        return defer(
            "Deferred: cached failing CI check set drifted from accepted Active CI authorization."
                .to_owned(),
        );
    }

    let Some(published_branch) = run.published_branch.as_deref() else {
        return defer("Deferred: parent run lacks a controller-owned published branch.".to_owned());
    };
    if !published_branch.starts_with(ORDER_UP_BRANCH_PREFIX)
        || published_branch.len() <= ORDER_UP_BRANCH_PREFIX.len()
    {
        return defer(
            "Deferred: parent run published branch is not controller-owned (`order-up/*`)."
                .to_owned(),
        );
    }

    // Fast SQLite conflict check before live GitHub API calls (re-verified
    // atomically inside `admit_auto_revise_run` after live inspection).
    let active_runs = match db.runs_in_stages(ACTIVE_STAGES).await {
        Ok(runs) => runs,
        Err(_) => return defer("Deferred: could not verify conflicting active runs.".to_owned()),
    };
    if conflicting_revision_owner(
        &active_runs,
        Some(&run.id),
        &run.target_id,
        &canonical_pr_url,
        published_branch,
    )
    .is_some()
    {
        return defer("Deferred: another active revision already owns this PR/branch.".to_owned());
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
            return defer(
                "Deferred: PR is already active or blocked in the Land Queue.".to_owned(),
            );
        }
        Err(_) => return defer("Deferred: could not verify Land Queue state.".to_owned()),
        Ok(_) => {}
    }

    // Re-inspect live PR state, owner reviews, and required CI checks on GitHub.
    let info = match github
        .inspect_pr_for_landing(&profile.repository, pr_ref.number())
        .await
    {
        Ok(info) => info,
        Err(_) => return defer("Deferred: failed to inspect live PR on GitHub.".to_owned()),
    };
    if let Err(reason) =
        check_revisable_pr(&info, &profile.repository, &profile.branch, pr_ref.number())
    {
        return defer(format!("Deferred: {reason}"));
    }
    if parse_pr_in_repository(&info.url, &profile.repository)
        .is_none_or(|url_ref| url_ref.number() != pr_ref.number())
    {
        return defer("Deferred: live PR URL does not match requested PR identity.".to_owned());
    }
    if info.is_draft {
        return defer("Deferred: PR is still in draft state.".to_owned());
    }
    if !matches!(
        info.review_decision,
        LandingReviewDecision::NoneRequired
            | LandingReviewDecision::Approved
            | LandingReviewDecision::ReviewRequired
    ) {
        return defer(
            "Deferred: live PR has `CHANGES_REQUESTED` or invalid/ambiguous review decision."
                .to_owned(),
        );
    }
    if published_branch != info.head_ref_name.as_str() {
        return defer("Deferred: PR head branch does not match run published branch.".to_owned());
    }
    if info.head_ref_oid != tracked_head {
        return defer("Deferred: live PR head advanced past observed CI commit.".to_owned());
    }

    let live_owner_reviews = match github
        .owner_reviews(&profile.repository, pr_ref.number(), tracked_head, owner)
        .await
    {
        Ok(summary) => summary,
        Err(_) => {
            return defer("Deferred: failed to verify live owner reviews on GitHub.".to_owned());
        }
    };
    let Ok(obs_rfc3339) = now
        .to_offset(time::UtcOffset::UTC)
        .format(&time::format_description::well_known::Rfc3339)
    else {
        return defer("Deferred: failed to format UTC observation timestamp.".to_owned());
    };
    let Ok(live_reviews_json) = serde_json::to_string(&live_owner_reviews.reviews) else {
        return defer("Deferred: failed to encode live owner reviews for validation.".to_owned());
    };
    let Some(decoded_live_fb) = decode_owner_feedback(&obs_rfc3339, &live_reviews_json) else {
        return defer("Deferred: live GitHub owner reviews failed strict validation.".to_owned());
    };
    if decoded_live_fb
        .latest_submitted_nanos
        .is_some_and(|t| t > now_nanos)
    {
        return defer("Deferred: live GitHub owner review has a future timestamp.".to_owned());
    }
    if decoded_live_fb.has_changes_requested {
        return defer(
            "Deferred: live GitHub owner reviews contain pending `CHANGES_REQUESTED`.".to_owned(),
        );
    }

    let live_ci_report = match github
        .required_ci_checks(&profile.repository, pr_ref.number(), tracked_head)
        .await
    {
        Ok(report) => report,
        Err(_) => {
            return defer(
                "Deferred: failed to verify live required CI checks on GitHub.".to_owned(),
            );
        }
    };
    let Some(live_failures) =
        crate::pr_watch::active_required_failing_checks(&live_ci_report, now_nanos)
    else {
        return defer(
            "Deferred: live required CI report contains timestamp-ambiguous or future evidence."
                .to_owned(),
        );
    };
    let mut live_by_hash: BTreeMap<String, String> = BTreeMap::new();
    for (check, completed_nanos) in live_failures {
        let trimmed_name = check.name.trim();
        if trimmed_name.is_empty() {
            return defer("Deferred: live failing required CI check has blank name.".to_owned());
        }
        if now_nanos
            .checked_sub(completed_nanos)
            .is_none_or(|elapsed| elapsed < grace_nanos)
        {
            return defer(
                "Deferred: live failing required CI check has not yet elapsed the grace window."
                    .to_owned(),
            );
        }
        let hash = ci_check_identity(&check.name);
        live_by_hash.insert(hash, sanitize_pr_url(trimmed_name));
    }
    if live_by_hash.is_empty()
        || !live_by_hash.keys().eq(cached_hashes.iter())
        || !live_by_hash
            .keys()
            .eq(accepted_ci.failing_identities.iter())
    {
        return defer(
            "Deferred: live failing required CI check set does not exactly match accepted authorization."
                .to_owned(),
        );
    }

    let matched_hashes: Vec<String> = live_by_hash.keys().cloned().collect();
    let failed_checks: Vec<String> = live_by_hash.into_values().collect();
    let batch_key = ci_revise_batch_key(&canonical_pr_url, tracked_head, &matched_hashes);
    if batch_key != accepted_ci.batch_key {
        return defer(
            "Deferred: derived CI revision batch_key drifted from accepted authorization."
                .to_owned(),
        );
    }
    let run_uuid = deterministic_ci_revise_uuid(&batch_key);
    let short_head = &tracked_head[..12];
    let checks_summary = failed_checks
        .iter()
        .take(5)
        .map(|c| order_up_core::land_queue::scrub_secrets(c))
        .collect::<Vec<_>>()
        .join(", ");
    let title = clip_chars(
        &format!(
            "Fix failing CI on PR #{}: {checks_summary}",
            pr_ref.number()
        ),
        MAX_CI_TITLE_CHARS,
    );
    let instructions = clip_chars(
        &format!(
            "Expediter active CI recovery for PR #{} ({canonical_pr_url}) on head `{short_head}`.\n\
             Failing required checks: {checks_summary}.\n\
             Investigate the root cause of these failing checks on branch `{}`, apply a minimal targeted fix, \
             re-run local verification, and push fast-forward commits to the existing PR branch without force-pushing.",
            pr_ref.number(),
            info.head_ref_name
        ),
        MAX_CI_INSTRUCTIONS_CHARS,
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
    let identifier = if !run.identifier.trim().is_empty() {
        run.identifier.trim().to_owned()
    } else {
        format!("REV-{}", &run_uuid.to_string()[..8])
    };
    let run_req = InsertRunRequest {
        run_id: Some(run_uuid.to_string()),
        issue_id,
        identifier,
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

    let admit_req = match AdmitAutoReviseRunRequest::try_new_ci_at_nanos(
        AdmitCiReviseRunInput {
            run_req,
            parent_run_id: run.id.clone(),
            parent_attempt: run.attempt,
            target_id: run.target_id.clone(),
            pr_number: pr_ref.number(),
            normalized_pr_url: canonical_pr_url,
            head_branch: info.head_ref_name,
            tracked_head: tracked_head.to_owned(),
            batch_key,
            ci_guard: ExpediterCiAdmitGuard {
                sweep_seq: auth.sweep_seq,
                expected_last_sweep_at: origin_sweep_at,
                expected_fingerprint: auth.fingerprint.clone(),
                expected_owner: owner.to_owned(),
                expected_failed_identities: matched_hashes,
                ci_grace_secs: cfg.pr_ci_grace_secs,
            },
            max_auto_revisions_per_pr: profile.pr_advance.max_auto_revisions_per_pr,
            auto_revise_cooldown_secs: profile.pr_advance.auto_revise_cooldown_secs,
            repository: profile.repository.clone(),
            forge_authority: profile.trusted_forge_authority(),
            now_unix,
        },
        now_nanos,
    ) {
        Ok(req) => req,
        Err(err) => {
            return defer(format!(
                "Deferred: CI revision admission token validation failed ({}).",
                order_up_core::land_queue::scrub_secrets(&err.to_string())
            ));
        }
    };

    match db.admit_auto_revise_run(admit_req).await {
        Ok(AutoReviseAdmitOutcome::Queued(q)) if q.newly_inserted => {
            let short_run: String = q.run_id.chars().take(8).collect();
            tracing::info!(
                parent_run_id = %run.id,
                revise_run_id = %q.run_id,
                target_id = %run.target_id,
                pr_number = pr_ref.number(),
                "order-up expediter: active mode auto-queued pr-revise for failing CI"
            );
            (
                ExpediterActionOutcome::Executed,
                Some(q.run_id),
                format!(
                    "Queued CI revision run {short_run} for PR #{} on `{short_head}` ({checks_summary}).",
                    pr_ref.number()
                ),
            )
        }
        Ok(AutoReviseAdmitOutcome::Queued(_)) => defer(
            "Deferred: CI revision run for this exact failing check set was already queued."
                .to_owned(),
        ),
        Ok(AutoReviseAdmitOutcome::AlreadyHandled) => defer(
            "Deferred: CI failure batch was already handled for this PR head.".to_owned(),
        ),
        Ok(AutoReviseAdmitOutcome::HoldActive) => {
            defer("Deferred: execution_hold is active inside admission transaction.".to_owned())
        }
        Ok(AutoReviseAdmitOutcome::HoldUnreadable(_)) => defer(
            "Deferred: execution_hold is unreadable inside admission transaction.".to_owned(),
        ),
        Ok(AutoReviseAdmitOutcome::LedgerUnreadable(_)) => defer(
            "Deferred: `pr_auto_revise_state` ledger is unreadable inside admission transaction."
                .to_owned(),
        ),
        Ok(AutoReviseAdmitOutcome::AuthorizationStale) => defer(
            "Deferred: active sweep authorization was superseded, disabled, or consumed before admission."
                .to_owned(),
        ),
        Ok(AutoReviseAdmitOutcome::ParentStale) => defer(
            "Deferred: parent PR state, observations, or queue preconditions changed before admission."
                .to_owned(),
        ),
        Ok(AutoReviseAdmitOutcome::ConflictingRun(conflict)) => defer(format!(
            "Deferred: conflicting active run {} ({}) already owns this PR/branch.",
            conflict.identifier, conflict.stage
        )),
        Ok(AutoReviseAdmitOutcome::LandQueueActive(state)) => defer(format!(
            "Deferred: PR is active in the Land Queue (`{state}`)."
        )),
        Ok(AutoReviseAdmitOutcome::CapReached(cap)) => defer(format!(
            "Deferred: per-PR auto-revise cap reached ({}/{}).",
            cap.queued, cap.cap
        )),
        Ok(AutoReviseAdmitOutcome::Cooldown(cd)) => defer(format!(
            "Deferred: per-PR auto-revise cooldown active ({}s remaining).",
            cd.remaining_secs
        )),
        Err(err) => (
            ExpediterActionOutcome::Failed,
            None,
            format!(
                "Failed to admit CI revision run: {}",
                order_up_core::land_queue::scrub_secrets(&err.to_string())
            ),
        ),
    }
}

async fn sync_expediter_paseo_thread(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
    recorded: &ExpediterSweepRecorded,
    now_unix: i64,
) -> Result<()> {
    let state = &recorded.state;
    let proposals = &recorded.new_proposals;
    // Legacy turn/age thresholds never authorize launching a second thread.
    let req = if let Some(prior) = &state.thread {
        let id = Uuid::parse_str(&prior.agent_id)?;
        // Check the monotonic transition before sending. Commit only after safe dispatch.
        let mut thread = prior.clone();
        thread.turn_count = prior.turn_count.checked_add(1).ok_or_else(|| {
            anyhow::anyhow!("expediter thread turn_count saturated; refusing in-place post")
        })?;
        thread.last_posted_at = now_unix;
        let req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: state.config.clone(),
            expected_ledger: ExpectedExpediterLedger::Existing(Some(prior.clone())),
            thread,
        })?;
        let digest = build_thread_digest(state, proposals, now_unix);
        let inspection = paseo.inspect_expediter_agent(id).await?;
        let agent = &inspection.agent;
        if !is_owned_expediter_agent(agent, id) || agent.archived || agent.pending_permissions {
            return Ok(());
        }
        let status = agent.status.trim();
        if !(status.eq_ignore_ascii_case("idle")
            || (status.eq_ignore_ascii_case("closed") && inspection.supports_session_persistence))
        {
            return Ok(());
        }

        // The last local transaction checks the inspected target against the current
        // durable binding, sweep and hold. The adapter must protect later permission and turn changes.
        if !matches!(db.prepare_expediter_dispatch(state.clone()).await?,
            ExpediterDispatch::Send(target) if target == id)
        {
            return Ok(());
        }
        match paseo.deliver_expediter_digest(id, &digest).await? {
            ExpediterDelivery::Dispatched(target) if target == id => {}
            ExpediterDelivery::Dispatched(_) => {
                anyhow::bail!("Expediter dispatch returned a different thread");
            }
            ExpediterDelivery::Deferred => {
                tracing::warn!("order-up expediter: automatic digest deferred, permission-safe dispatch unavailable");
                return Ok(());
            }
        }
        req
    } else {
        let (provider, model, mode, cwd) = resolve_expediter_actor(db, paseo, config).await?;
        let prompt = build_thread_handoff(state, None, proposals, now_unix);
        let ExpediterDispatch::Launch(reservation) =
            db.prepare_expediter_dispatch(state.clone()).await?
        else {
            return Ok(());
        };
        let id = paseo
            .launch_expediter_thread(&LaunchExpediterThreadRequest {
                attempt: reservation.attempt(),
                provider,
                model,
                mode,
                cwd,
                title: EXPEDITER_THREAD_TITLE.to_owned(),
                prompt,
            })
            .await?;
        reservation.confirm(id)?
    };
    db.record_expediter_thread(req).await?;
    Ok(())
}

async fn resolve_expediter_actor(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
) -> Result<(String, String, String, std::path::PathBuf)> {
    let policy = config.load_agent_policy_for_all_targets();
    let stored_agents = db.setting_value("agents").await?;
    let prefs = policy.effective_preferences(stored_agents.as_ref());
    let live_providers = paseo.providers().await?;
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
