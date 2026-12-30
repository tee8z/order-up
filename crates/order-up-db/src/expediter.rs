//! Durable SQLite input collection and atomic sole-writer persistence for
//! `ThreadDriveState` and the Shadow Workstream Expediter.
//!
//! All state reads reject duplicate JSON keys recursively on raw setting text,
//! all state writes run inside one sole-writer SQLite transaction, fail closed
//! when `settings["workstream_expediter"]` is malformed or `execution_hold` is
//! active/unreadable, and require validated non-`Clone` request tokens.

use std::collections::{BTreeMap, BTreeSet};

use order_up_core::config::ProjectRegistry;
use order_up_core::expediter::{
    parse_json_no_duplicate_keys, ExpediterConfig, ExpediterMode, ExpediterProposal,
    ExpediterState, ExpediterSummary, ExpediterSweepPlan, ExpediterThreadState, RunDriveInput,
    WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_core::lessons::pr_revise_inputs;
use order_up_core::pr_advance::{AutoReviseLedger, PR_AUTO_REVISE_SETTING_KEY};
use order_up_core::settings::EXECUTION_HOLD;
use order_up_core::{OrderUpError, Result};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

use crate::controller_store::{ControllerStore, ACTIVE_STAGES};
use crate::store::OrderUpReadStore;
use crate::write_db::OrderWriteError;

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

fn normalize_pr_url(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
}

fn parse_rfc3339_unix(raw: &str) -> Option<i64> {
    OffsetDateTime::parse(raw.trim(), &Rfc3339)
        .ok()
        .map(OffsetDateTime::unix_timestamp)
}

async fn setting_raw_text(conn: &mut SqliteConnection, key: &str) -> Result<Option<String>> {
    sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(key)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)
}

/// Strictly decodes `settings["workstream_expediter"]` from raw JSON text
/// (rejecting duplicate keys recursively), returning a fixed sanitized corrupt
/// marker when present but malformed (never leaking raw parser diagnostics).
pub(crate) async fn read_expediter_status_json(
    conn: &mut SqliteConnection,
) -> Result<Option<Value>> {
    let Some(raw) = setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await? else {
        return Ok(None);
    };
    let fixed_corrupt = || {
        serde_json::json!({
            "corrupt": true,
            "error": order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE,
        })
    };
    Ok(Some(
        match ExpediterState::try_parse_str(Some(&raw), None) {
            Ok(state) => serde_json::to_value(&state).unwrap_or_else(|_| fixed_corrupt()),
            Err(_) => fixed_corrupt(),
        },
    ))
}

/// Strictly decodes `settings["workstream_expediter"]` from raw JSON text
/// (rejecting duplicate keys recursively) and projects aggregate-only telemetry
/// for `GET /api/v1/summary`.
///
/// Never exposes per-run metadata, PR URLs, proposal reasons, thread IDs,
/// cooldown keys, or raw parser diagnostics.
pub(crate) async fn read_expediter_summary(
    conn: &mut SqliteConnection,
    now_unix: i64,
) -> Result<Option<ExpediterSummary>> {
    let Some(raw) = setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await? else {
        return Ok(None);
    };
    Ok(Some(
        match ExpediterState::try_parse_str(Some(&raw), None) {
            Ok(state) => ExpediterSummary::from_state(&state, now_unix),
            Err(_) => ExpediterSummary::corrupt(),
        },
    ))
}

async fn has_table(conn: &mut SqliteConnection, name: &str) -> Result<bool> {
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(name)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
    Ok(count > 0)
}

/// Read-only snapshot gathered from SQLite for one Shadow Expediter sweep.
#[derive(Debug, Clone)]
pub struct ExpediterSweepInputs {
    pub hold_active: bool,
    pub terminal_runs_count: u32,
    pub run_inputs: Vec<RunDriveInput>,
    /// Raw JSON text from `settings["workstream_expediter"]` so duplicate keys
    /// are rejected before validation.
    pub existing_state_raw_text: Option<String>,
}

/// Collects active/open workstream runs plus cached PR CI/review observations
/// (matched strictly to current tracked head & PR URL), pending worker questions,
/// active Land Queue entries, auto-revise caps (fail-closed on corrupt ledger),
/// and `execution_hold` state in one read-only SQLite pass.
pub async fn collect_expediter_inputs(
    conn: &mut SqliteConnection,
    registry: &ProjectRegistry,
) -> Result<ExpediterSweepInputs> {
    let read = OrderUpReadStore;

    // 1. Fail-closed `execution_hold` check (active or unreadable => held).
    let hold_active = match read.setting_typed(conn, &EXECUTION_HOLD).await {
        Ok(Some(hold)) => hold.enabled,
        Ok(None) => false,
        Err(_) => true,
    };

    // Read raw JSON text so duplicate keys never silently collapse.
    let existing_state_raw_text = setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await?;

    // 2. Strictly decode `settings["pr_auto_revise_state"]`, distinguishing absent
    // from corrupt so a corrupt budget ledger fails closed to NeedsOwner.
    let (auto_revise_ledger, auto_revise_budget_unreadable) =
        match setting_raw_text(conn, PR_AUTO_REVISE_SETTING_KEY).await? {
            None => (AutoReviseLedger::default(), false),
            Some(raw_text) => match parse_json_no_duplicate_keys(&raw_text)
                .and_then(|v| AutoReviseLedger::try_parse(Some(&v)))
            {
                Ok(ledger) => (ledger, false),
                Err(_) => (AutoReviseLedger::default(), true),
            },
        };

    // 3. Count terminal/cancelled runs without loading full historical rows.
    let terminal_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM runs
         WHERE cancel != 0
            OR stage IN ('done', 'merged', 'closed', 'cancelled', 'superseded', 'abandoned')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    let terminal_runs_count = u32::try_from(terminal_cnt.max(0)).unwrap_or(u32::MAX);

    // 4. Load non-terminal, non-cancelled runs.
    let open_rows = sqlx::query(
        "SELECT id, identifier, target_id, stage, attempt, cancel, updated, created,
                pr_url, published_head, head, task_spec
         FROM runs
         WHERE cancel = 0
           AND stage NOT IN ('done', 'merged', 'closed', 'cancelled', 'superseded', 'abandoned')",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    // Track normalized PR URLs that already have an in-flight `pr-revise` run
    // (excluding published `pr_open` observers, matching `conflicting_revision_owner`
    // and `admit_auto_revise_run`).
    let mut active_revise_urls: BTreeSet<String> = BTreeSet::new();
    for row in &open_rows {
        let stage: String = row.get("stage");
        if !ACTIVE_STAGES.contains(&stage.as_str()) || stage == "pr_open" {
            continue;
        }
        let task_spec: Option<String> = row.get("task_spec");
        if let Some(rv) = pr_revise_inputs(task_spec.as_deref()) {
            let norm = normalize_pr_url(&rv.pr_url);
            if !norm.is_empty() {
                active_revise_urls.insert(norm);
            }
        }
    }

    // 5. Active Land Queue entries (by PR URL and run_id).
    let mut land_urls: BTreeSet<String> = BTreeSet::new();
    let mut land_run_ids: BTreeSet<String> = BTreeSet::new();
    if has_table(conn, "land_queue").await? {
        let lq_rows = sqlx::query(
            "SELECT pr_url, run_id FROM land_queue
             WHERE state IN ('queued', 'blocked', 'rebasing', 'verifying', 'waiting_checks', 'merging')",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in lq_rows {
            if let Ok(url) = row.try_get::<String, _>("pr_url") {
                let norm = normalize_pr_url(&url);
                if !norm.is_empty() {
                    land_urls.insert(norm);
                }
            }
            if let Ok(Some(rid)) = row.try_get::<Option<String>, _>("run_id") {
                if !rid.is_empty() {
                    land_run_ids.insert(rid);
                }
            }
        }
    }

    // 6. Pending unanswered worker questions.
    let mut pending_questions: BTreeSet<(String, i64)> = BTreeSet::new();
    if has_table(conn, "run_questions").await? {
        let q_rows =
            sqlx::query("SELECT run_id, attempt FROM run_questions WHERE status = 'pending'")
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?;
        for row in q_rows {
            let rid: String = row.get("run_id");
            let att: i64 = row.get("attempt");
            pending_questions.insert((rid, att));
        }
    }

    // 7. Cached PR CI observations (`pr_ci_observations`), decoded strictly (no
    // duplicate JSON keys, strict boolean `active_failure` when present; absent
    // legacy marker still counts as active; malformed markers or active entries
    // without a usable check name preserve an explicit `Invalid` state so matching
    // runs suppress BOTH `EnqueueReviseForCi` and clean-CI `NudgeOwnerOrAutoLand`).
    struct ValidCiObs {
        failed_names: Vec<String>,
        failed_since_unix: Option<i64>,
    }
    enum DecodedCiObs {
        Valid(ValidCiObs),
        Invalid,
    }
    struct CiObs {
        head: String,
        norm_pr_url: String,
        state: DecodedCiObs,
    }
    let mut ci_by_run: BTreeMap<(String, i64), CiObs> = BTreeMap::new();
    if has_table(conn, "pr_ci_observations").await? {
        let ci_rows = sqlx::query(
            "SELECT run_id, attempt, head, pr_url, observed, checks FROM pr_ci_observations",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in ci_rows {
            let rid: String = row.get("run_id");
            let att: i64 = row.get("attempt");
            let obs_head: String = row.get("head");
            let obs_pr_url: String = row.get("pr_url");
            let observed: String = row.get("observed");
            let checks_raw: String = row.get("checks");
            let state = match decode_ci_observation_checks(&checks_raw) {
                Some((failed_names, earliest_completed)) => DecodedCiObs::Valid(ValidCiObs {
                    failed_names,
                    failed_since_unix: earliest_completed.or_else(|| parse_rfc3339_unix(&observed)),
                }),
                None => DecodedCiObs::Invalid,
            };
            ci_by_run.insert(
                (rid, att),
                CiObs {
                    head: obs_head.trim().to_owned(),
                    norm_pr_url: normalize_pr_url(&obs_pr_url),
                    state,
                },
            );
        }
    }

    // 8. Cached owner review feedback (`pr_owner_feedback`), strictly decoded and
    // matched against current `tracked_head` and `pr_url`, preserving exact
    // `CHANGES_REQUESTED` review IDs and an explicit `Invalid` state on malformed
    // observations so invalid evidence is never mistaken for clean review state.
    struct ValidOwnerFb {
        has_changes_requested: bool,
        changes_requested_review_ids: Vec<u64>,
    }
    enum DecodedOwnerFb {
        Valid(ValidOwnerFb),
        Invalid,
    }
    struct OwnerFbObs {
        head: String,
        norm_pr_url: String,
        state: DecodedOwnerFb,
    }
    let mut owner_fb_by_run: BTreeMap<(String, i64), OwnerFbObs> = BTreeMap::new();
    if has_table(conn, "pr_owner_feedback").await? {
        let fb_rows =
            sqlx::query("SELECT run_id, attempt, head, pr_url, reviews FROM pr_owner_feedback")
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?;
        for row in fb_rows {
            let rid: String = row.get("run_id");
            let att: i64 = row.get("attempt");
            let obs_head: String = row.get("head");
            let obs_pr_url: String = row.get("pr_url");
            let reviews_raw: String = row.get("reviews");
            let state = match decode_owner_feedback_reviews(&reviews_raw) {
                Some((has_changes_requested, changes_requested_review_ids)) => {
                    DecodedOwnerFb::Valid(ValidOwnerFb {
                        has_changes_requested,
                        changes_requested_review_ids,
                    })
                }
                None => DecodedOwnerFb::Invalid,
            };
            owner_fb_by_run.insert(
                (rid, att),
                OwnerFbObs {
                    head: obs_head.trim().to_owned(),
                    norm_pr_url: normalize_pr_url(&obs_pr_url),
                    state,
                },
            );
        }
    }

    // 9. Assemble pure `RunDriveInput` entries.
    let mut run_inputs = Vec::with_capacity(open_rows.len());
    for row in open_rows {
        let run_id: String = row.get("id");
        let identifier: String = row.get("identifier");
        let target_id: String = row.get("target_id");
        let stage: String = row.get("stage");
        let attempt: i64 = row.get("attempt");
        let cancel: i64 = row.get("cancel");
        let updated: String = row.get("updated");
        let created: String = row.get("created");
        let pr_url: Option<String> = row.get("pr_url");
        let published_head: Option<String> = row.get("published_head");
        let head: Option<String> = row.get("head");
        let tracked_head = published_head
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .or_else(|| head.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()));
        let updated_unix = parse_rfc3339_unix(&updated)
            .or_else(|| parse_rfc3339_unix(&created))
            .unwrap_or(0);

        let norm_pr = pr_url
            .as_deref()
            .map(normalize_pr_url)
            .filter(|s| !s.is_empty());
        let in_active_land_queue = land_run_ids.contains(&run_id)
            || norm_pr.as_deref().is_some_and(|u| land_urls.contains(u));
        let has_active_revise_run = norm_pr
            .as_deref()
            .is_some_and(|u| active_revise_urls.contains(u));

        let (failing_ci_checks, ci_failed_since_unix, ci_observation_invalid) = match (
            ci_by_run.remove(&(run_id.clone(), attempt)),
            tracked_head.as_deref(),
            norm_pr.as_deref(),
        ) {
            (Some(obs), Some(cur_head), Some(cur_url))
                if obs.head == cur_head && obs.norm_pr_url == cur_url =>
            {
                match obs.state {
                    DecodedCiObs::Valid(valid) => {
                        (valid.failed_names, valid.failed_since_unix, false)
                    }
                    DecodedCiObs::Invalid => (Vec::new(), None, true),
                }
            }
            _ => (Vec::new(), None, false),
        };
        let (has_unhandled_owner_changes, owner_feedback_invalid) = match (
            owner_fb_by_run.get(&(run_id.clone(), attempt)),
            tracked_head.as_deref(),
            norm_pr.as_deref(),
        ) {
            (Some(obs), Some(cur_head), Some(cur_url))
                if obs.head == cur_head && obs.norm_pr_url == cur_url =>
            {
                match &obs.state {
                    DecodedOwnerFb::Valid(valid) if valid.has_changes_requested => {
                        let batch_already_handled = !auto_revise_budget_unreadable
                            && !valid.changes_requested_review_ids.is_empty()
                            && auto_revise_ledger.get(cur_url).is_some_and(|rec| {
                                let key = order_up_core::pr_advance::review_batch_key(
                                    cur_url,
                                    cur_head,
                                    &valid.changes_requested_review_ids,
                                );
                                rec.handled_batches.iter().any(|k| k == &key)
                            });
                        (!batch_already_handled, false)
                    }
                    DecodedOwnerFb::Valid(_) => (false, false),
                    DecodedOwnerFb::Invalid => (false, true),
                }
            }
            _ => (false, false),
        };

        let profile = registry.targets.get(&target_id);
        let auto_bounds_enabled = profile.is_some_and(|p| p.merge.active_auto_bounds().is_some());
        let auto_revise_enabled =
            profile.is_some_and(|p| p.pr_advance.auto_revise_on_owner_changes);
        let auto_revise_cap_reached = match (norm_pr.as_deref(), profile) {
            (Some(url), Some(p)) if !auto_revise_budget_unreadable => auto_revise_ledger
                .get(url)
                .is_some_and(|rec| rec.revisions_queued >= p.pr_advance.max_auto_revisions_per_pr),
            _ => false,
        };

        run_inputs.push(RunDriveInput {
            run_id: run_id.clone(),
            identifier,
            target_id,
            stage,
            cancel: cancel != 0,
            updated_unix,
            pr_url,
            tracked_head,
            has_pending_question: pending_questions.contains(&(run_id, attempt)),
            in_active_land_queue,
            has_active_revise_run,
            failing_ci_checks,
            ci_failed_since_unix,
            ci_observation_invalid,
            has_unhandled_owner_changes,
            owner_feedback_invalid,
            auto_revise_enabled,
            auto_revise_cap_reached,
            auto_revise_budget_unreadable,
            auto_bounds_enabled,
        });
    }

    Ok(ExpediterSweepInputs {
        hold_active,
        terminal_runs_count,
        run_inputs,
        existing_state_raw_text,
    })
}

/// Unvalidated inputs used to build [`RecordExpediterSweepRequest`].
#[derive(Debug)]
pub struct RecordExpediterSweepInput {
    pub config: ExpediterConfig,
    pub plan: ExpediterSweepPlan,
    pub terminal_runs_count: u32,
    pub now_unix: i64,
}

/// Validated, non-`Clone` admission token consumed by [`record_expediter_sweep`].
///
/// Direct struct construction bypasses validation and fails to compile:
///
/// ```compile_fail
/// use order_up_core::expediter::{ExpediterConfig, ExpediterSweepPlan};
/// use order_up_db::RecordExpediterSweepRequest;
///
/// fn bypass() {
///     let _ = RecordExpediterSweepRequest {
///         config: ExpediterConfig::default(),
///         plan: ExpediterSweepPlan::default(),
///         terminal_runs_count: 0,
///         now_unix: 1,
///     };
/// }
/// ```
///
/// A validated sweep token is linear (not `Clone`) and cannot be submitted twice:
///
/// ```compile_fail
/// use order_up_db::{OrderUpWriteDb, RecordExpediterSweepRequest};
///
/// async fn double_submit(db: &OrderUpWriteDb, req: RecordExpediterSweepRequest) {
///     let _ = db.record_expediter_sweep(req).await;
///     let _ = db.record_expediter_sweep(req).await;
/// }
/// ```
#[derive(Debug)]
pub struct RecordExpediterSweepRequest {
    config: ExpediterConfig,
    plan: ExpediterSweepPlan,
    terminal_runs_count: u32,
    now_unix: i64,
}

impl RecordExpediterSweepRequest {
    pub fn try_new(mut input: RecordExpediterSweepInput) -> Result<Self> {
        input.config.validate()?;
        if input.now_unix <= 0 {
            return Err(OrderUpError::InvalidData(
                "expediter sweep requires positive now_unix".to_owned(),
            ));
        }
        if input.config.mode == ExpediterMode::Off && !input.plan.proposals.is_empty() {
            return Err(OrderUpError::InvalidData(
                "expediter sweep cannot record proposals when mode is `off`".to_owned(),
            ));
        }
        if input.plan.proposals.len() > input.config.max_proposals_per_pass {
            return Err(OrderUpError::InvalidData(
                "expediter sweep proposals exceed config.max_proposals_per_pass".to_owned(),
            ));
        }
        for prop in &mut input.plan.proposals {
            order_up_core::expediter::validate_safe_identity(
                "proposal.fingerprint",
                &prop.fingerprint,
            )?;
            order_up_core::expediter::validate_safe_identity("proposal.run_id", &prop.run_id)?;
            prop.sanitize_display_fields();
            if prop.identifier.trim().is_empty()
                || prop.target_id.trim().is_empty()
                || prop.reason.trim().is_empty()
            {
                return Err(OrderUpError::InvalidData(
                    "expediter proposal contains empty or padded required fields".to_owned(),
                ));
            }
            if prop.proposed_at != input.now_unix {
                return Err(OrderUpError::InvalidData(
                    "expediter proposal `proposed_at` must equal sweep `now_unix`".to_owned(),
                ));
            }
        }
        for run in &mut input.plan.tracked_runs {
            order_up_core::expediter::validate_safe_identity("tracked_run.run_id", &run.run_id)?;
            run.sanitize_display_fields();
            if run.identifier.trim().is_empty()
                || run.target_id.trim().is_empty()
                || run.stage.trim().is_empty()
                || run.reason.trim().is_empty()
            {
                return Err(OrderUpError::InvalidData(
                    "expediter tracked run contains empty or padded required fields".to_owned(),
                ));
            }
        }
        Ok(Self {
            config: input.config,
            plan: input.plan,
            terminal_runs_count: input.terminal_runs_count,
            now_unix: input.now_unix,
        })
    }
}

/// Payload returned when [`record_expediter_sweep`] persists a sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpediterSweepRecorded {
    pub state: ExpediterState,
    pub new_proposals: Vec<ExpediterProposal>,
    /// Authoritative in-transaction `execution_hold` state (active or unreadable => `true`).
    /// Callers must suppress Paseo thread synchronization whenever this is `true`.
    pub hold_active: bool,
}

/// Atomic outcome of [`record_expediter_sweep`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpediterSweepOutcome {
    Recorded(Box<ExpediterSweepRecorded>),
    LedgerUnreadable(String),
}

pub async fn record_expediter_sweep(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    req: &RecordExpediterSweepRequest,
) -> std::result::Result<ExpediterSweepOutcome, OrderWriteError> {
    let read = OrderUpReadStore;

    // 1. Strictly decode raw JSON text (rejecting duplicate keys recursively) so
    // corrupt state fails closed instead of resetting cooldowns or overwriting.
    let raw_text = match setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await {
        Ok(val) => val,
        Err(_) => {
            return Ok(ExpediterSweepOutcome::LedgerUnreadable(
                order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE.to_owned(),
            ));
        }
    };
    let mut state = match ExpediterState::try_parse_str(raw_text.as_deref(), Some(&req.config)) {
        Ok(parsed) => parsed,
        Err(_) => {
            return Ok(ExpediterSweepOutcome::LedgerUnreadable(
                order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE.to_owned(),
            ));
        }
    };
    state.config = req.config.clone();

    // 2. Re-check `execution_hold` inside the sole-writer transaction (no TOCTOU).
    let hold_active = match read.setting_typed(conn, &EXECUTION_HOLD).await {
        Ok(Some(hold)) => hold.enabled,
        Ok(None) => false,
        Err(_) => true,
    };

    let mut effective_plan = req.plan.clone();
    effective_plan.drive_counts.done = effective_plan
        .drive_counts
        .done
        .saturating_add(req.terminal_runs_count);
    if hold_active {
        effective_plan.proposals.clear();
    }

    let new_proposals = state.apply_sweep(&effective_plan, req.now_unix);
    let encoded = serde_json::to_value(&state)
        .map_err(|e| OrderUpError::InvalidData(format!("encode workstream_expediter: {e}")))?;
    controller
        .set_setting(conn, WORKSTREAM_EXPEDITER_SETTING_KEY, &encoded)
        .await?;

    Ok(ExpediterSweepOutcome::Recorded(Box::new(
        ExpediterSweepRecorded {
            state,
            new_proposals,
            hold_active,
        },
    )))
}

/// Unvalidated inputs used to build [`RecordExpediterThreadRequest`].
#[derive(Debug)]
pub struct RecordExpediterThreadInput {
    pub config: ExpediterConfig,
    pub thread: ExpediterThreadState,
}

/// Validated, non-`Clone` token consumed by [`record_expediter_thread`].
///
/// Direct struct construction fails to compile:
///
/// ```compile_fail
/// use order_up_core::expediter::{ExpediterConfig, ExpediterThreadState};
/// use order_up_db::RecordExpediterThreadRequest;
///
/// fn bypass(thread: ExpediterThreadState) {
///     let _ = RecordExpediterThreadRequest {
///         config: ExpediterConfig::default(),
///         thread,
///     };
/// }
/// ```
///
/// Submitting the same token twice fails to compile:
///
/// ```compile_fail
/// use order_up_db::{OrderUpWriteDb, RecordExpediterThreadRequest};
///
/// async fn double_submit(db: &OrderUpWriteDb, req: RecordExpediterThreadRequest) {
///     let _ = db.record_expediter_thread(req).await;
///     let _ = db.record_expediter_thread(req).await;
/// }
/// ```
#[derive(Debug)]
pub struct RecordExpediterThreadRequest {
    config: ExpediterConfig,
    thread: ExpediterThreadState,
}

impl RecordExpediterThreadRequest {
    pub fn try_new(input: RecordExpediterThreadInput) -> Result<Self> {
        input.config.validate()?;
        input.thread.validate()?;
        Ok(Self {
            config: input.config,
            thread: input.thread,
        })
    }
}

pub async fn record_expediter_thread(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    req: &RecordExpediterThreadRequest,
) -> std::result::Result<ExpediterState, OrderWriteError> {
    let raw_text = setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await?;
    let mut state =
        ExpediterState::try_parse_str(raw_text.as_deref(), Some(&req.config)).map_err(|_| {
            OrderUpError::InvalidData(
                order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE.to_owned(),
            )
        })?;
    state.thread = Some(req.thread.clone());
    let encoded = serde_json::to_value(&state)
        .map_err(|e| OrderUpError::InvalidData(format!("encode workstream_expediter: {e}")))?;
    controller
        .set_setting(conn, WORKSTREAM_EXPEDITER_SETTING_KEY, &encoded)
        .await?;
    Ok(state)
}

/// Strictly decode `pr_ci_observations.checks`, rejecting duplicate JSON keys,
/// non-object rows, and malformed `active_failure`/`name`/`completed` types.
///
/// - Absent `active_failure` (legacy observations) is treated as an active failure.
/// - Literal `active_failure: false` suppresses that check entry (recovered rerun).
/// - Literal `active_failure: true` includes that check entry.
/// - Any other `active_failure` type (e.g. string `"false"`, `null`, number) returns
///   `None` so invalid evidence fails closed and suppresses CI revision proposals.
fn decode_ci_observation_checks(checks_raw: &str) -> Option<(Vec<String>, Option<i64>)> {
    let parsed = order_up_core::expediter::parse_json_no_duplicate_keys(checks_raw).ok()?;
    let map = parsed.as_object()?;
    let mut failed_names = Vec::new();
    let mut earliest_completed: Option<i64> = None;
    for entry in map.values() {
        let obj = entry.as_object()?;
        let is_active = match obj.get("active_failure") {
            None | Some(Value::Bool(true)) => true,
            Some(Value::Bool(false)) => false,
            Some(_) => return None,
        };
        let name = match obj.get("name") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.trim()),
            Some(_) => return None,
        };
        let completed = match obj.get("completed") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.as_str()),
            Some(_) => return None,
        };
        if !is_active {
            continue;
        }
        // Active failure entries MUST carry a non-empty display name; rejecting
        // unnamed active entries prevents `{"503":{"active_failure":true}}` from
        // looking like a clean observation eligible for `NudgeOwnerOrAutoLand`.
        let trimmed = name.filter(|s| !s.is_empty())?;
        failed_names.push(trimmed.to_owned());
        if let Some(comp_ts) = completed.and_then(parse_rfc3339_unix) {
            earliest_completed = Some(match earliest_completed {
                Some(cur) => cur.min(comp_ts),
                None => comp_ts,
            });
        }
    }
    failed_names.sort();
    failed_names.dedup();
    Some((failed_names, earliest_completed))
}

/// Strictly decode `pr_owner_feedback.reviews`, rejecting duplicate JSON keys,
/// non-array payloads, non-object entries, missing/blank/non-string `state`,
/// and missing/non-integer/zero `id` on `CHANGES_REQUESTED` reviews (or
/// non-integer `id` on any review). Returns `None` on invalid evidence so the
/// caller marks `owner_feedback_invalid = true` rather than treating malformed
/// feedback as clean.
fn decode_owner_feedback_reviews(reviews_raw: &str) -> Option<(bool, Vec<u64>)> {
    let parsed = order_up_core::expediter::parse_json_no_duplicate_keys(reviews_raw).ok()?;
    let arr = parsed.as_array()?;
    let mut has_cr = false;
    let mut review_ids = BTreeSet::new();
    for entry in arr {
        let obj = entry.as_object()?;
        let state = obj
            .get("state")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        if state.eq_ignore_ascii_case("CHANGES_REQUESTED") {
            let id = obj.get("id").and_then(Value::as_u64).filter(|&id| id > 0)?;
            has_cr = true;
            review_ids.insert(id);
        } else if let Some(id_val) = obj.get("id") {
            if !id_val.is_null() && id_val.as_u64().is_none() {
                return None;
            }
        }
    }
    Some((has_cr, review_ids.into_iter().collect()))
}
