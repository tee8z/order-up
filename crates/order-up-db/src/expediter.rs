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
    ExpediterActionRecord, ExpediterConfig, ExpediterMode, ExpediterProposal, ExpediterState,
    ExpediterSummary, ExpediterSweepPlan, ExpediterThreadState, ObservedFailingCiCheck,
    RunDriveInput, WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_core::lessons::{pr_review_inputs, pr_revise_inputs, run_task_kind, PR_REVIEW_TASK};
use order_up_core::pr_advance::{AutoReviseLedger, PR_AUTO_REVISE_SETTING_KEY};
use order_up_core::{OrderUpError, Result};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;

use crate::controller_store::{
    ControllerStore, EnqueueLandOutcome, EnqueueLandRequest, ACTIVE_STAGES,
};
use crate::pr_advance::AutoReviseConflict;
use crate::write_db::OrderWriteError;

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

fn normalize_pr_url(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
}

/// Strictly parses an RFC 3339 timestamp to UTC [`OffsetDateTime`], rejecting
/// leading/trailing whitespace, non-RFC3339 separator bytes (such as `X` or
/// space), and out-of-range UTC year conversions outside `0000..=9999`.
pub(crate) fn parse_strict_rfc3339_utc(raw: &str) -> Option<OffsetDateTime> {
    order_up_core::parse_strict_rfc3339_utc(raw)
}

pub(crate) fn parse_rfc3339_unix(raw: &str) -> Option<i64> {
    parse_strict_rfc3339_utc(raw).map(OffsetDateTime::unix_timestamp)
}

pub(crate) async fn setting_raw_text(
    conn: &mut SqliteConnection,
    key: &str,
) -> Result<Option<String>> {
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

/// Outcome of strictly decoding `settings["execution_hold"]` from raw JSON text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StrictExecutionHoldState {
    Clear,
    Active,
    Unreadable,
}

/// Strictly decode `settings["execution_hold"]` from raw JSON text using the
/// recursive duplicate-key-rejecting parser so sweep collection, atomic Land
/// Queue admission, and atomic CI-revise admission share identical fail-closed
/// hold semantics.
pub(crate) async fn read_execution_hold_strict(
    conn: &mut SqliteConnection,
) -> Result<StrictExecutionHoldState> {
    let Some(raw) = setting_raw_text(conn, "execution_hold").await? else {
        return Ok(StrictExecutionHoldState::Clear);
    };
    let decoded = order_up_core::expediter::parse_json_no_duplicate_keys(&raw).and_then(|v| {
        serde_json::from_value::<order_up_core::settings::ExecutionHoldSetting>(v)
            .map_err(|_| OrderUpError::InvalidData("invalid execution_hold".to_owned()))
    });
    match decoded {
        Ok(hold) if hold.enabled => Ok(StrictExecutionHoldState::Active),
        Ok(_) => Ok(StrictExecutionHoldState::Clear),
        Err(_) => Ok(StrictExecutionHoldState::Unreadable),
    }
}

/// Collects active/open workstream runs plus cached PR CI/review observations
/// (matched strictly to current tracked head & PR URL), pending worker questions,
/// active Land Queue entries, auto-revise caps (fail-closed on corrupt ledger),
/// and `execution_hold` state in one read-only SQLite pass.
pub async fn collect_expediter_inputs(
    conn: &mut SqliteConnection,
    registry: &ProjectRegistry,
    configured_owner: &str,
) -> Result<ExpediterSweepInputs> {
    // 1. Fail-closed `execution_hold` check (active, malformed, or duplicate-key => held).
    let hold_active = !matches!(
        read_execution_hold_strict(conn).await,
        Ok(StrictExecutionHoldState::Clear)
    );

    // Read raw JSON text so duplicate keys never silently collapse.
    let existing_state_raw_text = setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await?;

    // 2. Strictly decode `settings["pr_auto_revise_state"]`, distinguishing absent
    // from corrupt so a corrupt budget ledger fails closed to NeedsOwner.
    let (auto_revise_ledger, auto_revise_budget_unreadable) =
        match setting_raw_text(conn, PR_AUTO_REVISE_SETTING_KEY).await? {
            None => (AutoReviseLedger::default(), false),
            Some(raw_text) => match AutoReviseLedger::try_parse_str(Some(&raw_text)) {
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
        "SELECT id, identifier, target_id, stage, attempt, agent_id, cancel, updated, created,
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
        let stage: String = row.try_get("stage").map_err(db_err)?;
        if !ACTIVE_STAGES.contains(&stage.as_str()) || stage == "pr_open" {
            continue;
        }
        let task_spec: Option<String> = row.try_get("task_spec").map_err(db_err)?;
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

    // 6. Pending unanswered worker questions (preserving exact same-attempt
    // question identity and strict RFC 3339 creation timestamp, marking
    // multiple pending rows or invalid metadata as ambiguous fail-closed).
    struct ValidPendingQuestion {
        question_id: String,
        created_nanos: i128,
    }
    enum PendingQuestionObs {
        Valid(ValidPendingQuestion),
        Ambiguous,
    }
    let mut pending_questions: BTreeMap<(String, i64), PendingQuestionObs> = BTreeMap::new();
    if has_table(conn, "run_questions").await? {
        let q_rows = sqlx::query(
            "SELECT question_id, run_id, attempt, created
             FROM run_questions
             WHERE status = 'pending'",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in q_rows {
            let rid: String = row.try_get("run_id").map_err(db_err)?;
            let att: i64 = row.try_get("attempt").map_err(db_err)?;
            let valid_entry = match (
                row.try_get::<String, _>("question_id"),
                row.try_get::<String, _>("created"),
            ) {
                (Ok(qid), Ok(created))
                    if !qid.is_empty()
                        && qid.bytes().all(|b| b.is_ascii_graphic())
                        && qid.len() <= 128 =>
                {
                    parse_strict_rfc3339_utc(&created).map(|dt| {
                        PendingQuestionObs::Valid(ValidPendingQuestion {
                            question_id: qid,
                            created_nanos: dt.unix_timestamp_nanos(),
                        })
                    })
                }
                _ => None,
            };
            pending_questions
                .entry((rid, att))
                .and_modify(|existing| *existing = PendingQuestionObs::Ambiguous)
                .or_insert_with(|| valid_entry.unwrap_or(PendingQuestionObs::Ambiguous));
        }
    }

    // 7. Cached PR CI observations (`pr_ci_observations`), decoded strictly (no
    // duplicate JSON keys, strict boolean `active_failure` when present; absent
    // legacy marker still counts as active; malformed markers or active entries
    // without a usable check name preserve an explicit `Invalid` state so matching
    // runs suppress BOTH `EnqueueReviseForCi` and clean-CI `NudgeOwnerOrAutoLand`).
    struct ValidCiObs {
        failed_names: Vec<String>,
        per_check_since: BTreeMap<String, i64>,
        check_records: Vec<ObservedFailingCiCheck>,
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
            let rid: String = row.try_get("run_id").map_err(db_err)?;
            let att: i64 = row.try_get("attempt").map_err(db_err)?;
            let obs_head: String = row.try_get("head").map_err(db_err)?;
            let obs_pr_url: String = row.try_get("pr_url").map_err(db_err)?;
            let observed: Option<String> = row.try_get("observed").ok();
            let checks_raw: Option<String> = row.try_get("checks").ok();
            let state =
                match observed
                    .as_deref()
                    .zip(checks_raw.as_deref())
                    .and_then(|(obs, checks)| {
                        parse_strict_rfc3339_utc(obs).and_then(|observed_dt| {
                            decode_ci_observation_checks(checks, observed_dt)
                                .map(|decoded| (observed_dt.unix_timestamp(), decoded))
                        })
                    }) {
                    Some((observed_ts, decoded)) => DecodedCiObs::Valid(ValidCiObs {
                        failed_names: decoded.failed_names,
                        per_check_since: decoded.per_check_since,
                        check_records: decoded.check_records,
                        failed_since_unix: decoded.earliest_completed.or(Some(observed_ts)),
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
        owner: String,
        state: DecodedOwnerFb,
    }
    let expected_owner = configured_owner.trim();
    let mut owner_fb_by_run: BTreeMap<(String, i64), OwnerFbObs> = BTreeMap::new();
    if has_table(conn, "pr_owner_feedback").await? {
        let fb_rows = sqlx::query(
            "SELECT run_id, attempt, head, pr_url, owner, observed, reviews FROM pr_owner_feedback",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in fb_rows {
            let rid: String = row.try_get("run_id").map_err(db_err)?;
            let att: i64 = row.try_get("attempt").map_err(db_err)?;
            let obs_head: String = row.try_get("head").map_err(db_err)?;
            let obs_pr_url: String = row.try_get("pr_url").map_err(db_err)?;
            let obs_owner: String = row.try_get("owner").map_err(db_err)?;
            let obs_observed: Option<String> = row.try_get("observed").ok();
            let reviews_raw: Option<String> = row.try_get("reviews").ok();
            let state = match obs_observed
                .as_deref()
                .zip(reviews_raw.as_deref())
                .filter(|(obs, _)| parse_rfc3339_unix(obs).is_some())
                .and_then(|(_, reviews)| decode_owner_feedback_reviews(reviews))
            {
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
                    owner: obs_owner.trim().to_owned(),
                    state,
                },
            );
        }
    }

    // 9. Assemble pure `RunDriveInput` entries.
    let mut run_inputs = Vec::with_capacity(open_rows.len());
    for row in open_rows {
        let run_id: String = row.try_get("id").map_err(db_err)?;
        let identifier: String = row.try_get("identifier").map_err(db_err)?;
        let target_id: String = row.try_get("target_id").map_err(db_err)?;
        let stage: String = row.try_get("stage").map_err(db_err)?;
        let attempt: i64 = row.try_get("attempt").map_err(db_err)?;
        let agent_id: Option<String> = row.try_get("agent_id").map_err(db_err)?;
        let cancel: i64 = row.try_get("cancel").map_err(db_err)?;
        let updated_raw: Option<String> = row.try_get("updated").ok();
        let created_raw: Option<String> = row.try_get("created").ok();
        let pr_url: Option<String> = row.try_get("pr_url").map_err(db_err)?;
        let published_head: Option<String> = row.try_get("published_head").map_err(db_err)?;
        let head: Option<String> = row.try_get("head").map_err(db_err)?;
        let tracked_head = published_head
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .or_else(|| head.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()));
        let parsed_updated = updated_raw.as_deref().and_then(parse_strict_rfc3339_utc);
        let updated_invalid = parsed_updated.is_none();
        let display_updated =
            parsed_updated.or_else(|| created_raw.as_deref().and_then(parse_strict_rfc3339_utc));
        let updated_unix = display_updated
            .map(OffsetDateTime::unix_timestamp)
            .unwrap_or(0);
        let updated_nanos = parsed_updated.map(OffsetDateTime::unix_timestamp_nanos);

        let norm_pr = pr_url
            .as_deref()
            .map(normalize_pr_url)
            .filter(|s| !s.is_empty());
        let in_active_land_queue = land_run_ids.contains(&run_id)
            || norm_pr.as_deref().is_some_and(|u| land_urls.contains(u));
        let has_active_revise_run = norm_pr
            .as_deref()
            .is_some_and(|u| active_revise_urls.contains(u));

        let (
            failing_ci_checks,
            failing_ci_check_times,
            failing_ci_check_records,
            ci_failed_since_unix,
            ci_observation_invalid,
            has_verified_ci_observation,
        ) = match (
            ci_by_run.remove(&(run_id.clone(), attempt)),
            tracked_head.as_deref(),
            norm_pr.as_deref(),
        ) {
            (Some(obs), Some(cur_head), Some(cur_url))
                if obs.head == cur_head && obs.norm_pr_url == cur_url =>
            {
                match obs.state {
                    DecodedCiObs::Valid(valid) => (
                        valid.failed_names,
                        valid.per_check_since,
                        valid.check_records,
                        valid.failed_since_unix,
                        false,
                        true,
                    ),
                    DecodedCiObs::Invalid => {
                        (Vec::new(), BTreeMap::new(), Vec::new(), None, true, false)
                    }
                }
            }
            _ => (Vec::new(), BTreeMap::new(), Vec::new(), None, false, false),
        };
        let (
            has_unhandled_owner_changes,
            has_owner_changes_requested,
            owner_feedback_invalid,
            has_verified_owner_feedback,
        ) = match (
            owner_fb_by_run.get(&(run_id.clone(), attempt)),
            tracked_head.as_deref(),
            norm_pr.as_deref(),
        ) {
            (Some(obs), Some(cur_head), Some(cur_url))
                if obs.head == cur_head
                    && obs.norm_pr_url == cur_url
                    && !expected_owner.is_empty()
                    && obs.owner.eq_ignore_ascii_case(expected_owner) =>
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
                        (!batch_already_handled, true, false, true)
                    }
                    DecodedOwnerFb::Valid(_) => (false, false, false, true),
                    DecodedOwnerFb::Invalid => (false, false, true, false),
                }
            }
            _ => (false, false, false, false),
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

        let (
            has_pending_question,
            pending_question_id,
            pending_question_created_nanos,
            pending_question_ambiguous,
        ) = match pending_questions.get(&(run_id.clone(), attempt)) {
            Some(PendingQuestionObs::Valid(valid)) => (
                true,
                Some(valid.question_id.clone()),
                Some(valid.created_nanos),
                false,
            ),
            Some(PendingQuestionObs::Ambiguous) => (true, None, None, true),
            None => (false, None, None, false),
        };

        run_inputs.push(RunDriveInput {
            run_id: run_id.clone(),
            identifier,
            target_id,
            stage,
            attempt,
            agent_id,
            cancel: cancel != 0,
            updated_unix,
            updated_nanos,
            updated_invalid,
            pr_url,
            tracked_head,
            has_pending_question,
            pending_question_id,
            pending_question_created_nanos,
            pending_question_ambiguous,
            in_active_land_queue,
            has_active_revise_run,
            failing_ci_checks,
            failing_ci_check_times,
            failing_ci_check_records,
            ci_failed_since_unix,
            ci_observation_invalid,
            has_verified_ci_observation,
            has_unhandled_owner_changes,
            has_owner_changes_requested,
            owner_feedback_invalid,
            has_verified_owner_feedback,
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

    // 2. Re-check `execution_hold` inside the sole-writer transaction (no TOCTOU,
    // using the shared strict duplicate-key-rejecting raw-text decoder).
    let hold_active = !matches!(
        read_execution_hold_strict(conn).await,
        Ok(StrictExecutionHoldState::Clear)
    );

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

/// Unvalidated inputs used to build [`RecordExpediterActionsRequest`].
#[derive(Debug)]
pub struct RecordExpediterActionsInput {
    pub config: ExpediterConfig,
    pub actions: Vec<ExpediterActionRecord>,
}

/// Validated, non-`Clone` token consumed by [`record_expediter_actions`].
///
/// Direct struct construction fails to compile:
///
/// ```compile_fail
/// use order_up_core::expediter::ExpediterConfig;
/// use order_up_db::RecordExpediterActionsRequest;
///
/// fn bypass() {
///     let _ = RecordExpediterActionsRequest {
///         config: ExpediterConfig::default(),
///         actions: Vec::new(),
///     };
/// }
/// ```
#[derive(Debug)]
pub struct RecordExpediterActionsRequest {
    config: ExpediterConfig,
    actions: Vec<ExpediterActionRecord>,
}

impl RecordExpediterActionsRequest {
    pub fn try_new(mut input: RecordExpediterActionsInput) -> Result<Self> {
        input.config.validate()?;
        for act in &mut input.actions {
            act.sanitize_display_fields();
            act.validate()?;
        }
        Ok(Self {
            config: input.config,
            actions: input.actions,
        })
    }
}

pub async fn record_expediter_actions(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    req: &RecordExpediterActionsRequest,
) -> std::result::Result<ExpediterState, OrderWriteError> {
    let raw_text = setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await?;
    let mut state =
        ExpediterState::try_parse_str(raw_text.as_deref(), Some(&req.config)).map_err(|_| {
            OrderUpError::InvalidData(
                order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE.to_owned(),
            )
        })?;
    state.config = req.config.clone();
    state.record_actions(req.actions.clone());
    let encoded = serde_json::to_value(&state)
        .map_err(|e| OrderUpError::InvalidData(format!("encode workstream_expediter: {e}")))?;
    controller
        .set_setting(conn, WORKSTREAM_EXPEDITER_SETTING_KEY, &encoded)
        .await?;
    Ok(state)
}

/// Atomic outcome of [`enqueue_expediter_land_pr`], verifying `execution_hold`,
/// source run authority (open, uncancelled, matching head/PR/branch, no pending
/// question, no named review), absence of an existing human-merge routing marker
/// or prior same-run/same-head Land Queue entry, and absence of conflicting
/// active revision runs inside the same SQLite write transaction BEFORE writing
/// either the authorization receipt or the `land_queue` entry.
#[derive(Debug, Clone)]
pub enum ExpediterLandAdmitOutcome {
    Enqueued(Box<EnqueueLandOutcome>),
    HoldActiveOrUnreadable,
    SourceRunStale,
    AlreadyRoutedToHumanMerge,
    HeadPreviouslyQueued,
    ConflictingRun(AutoReviseConflict),
}

/// Unvalidated domain input for [`RecordExpediterHumanMergeRoutingRequest::try_new`].
/// Callers supply only the routing decision (`bound`, `reason`) and expected
/// source-run identity; the settings key (`auto-merge-routed:{run_id}:{head}`),
/// JSON payload, and summary are derived strictly from the validated run and
/// routing decision rather than arbitrary caller-provided keys or JSON.
#[derive(Debug)]
pub struct RecordExpediterHumanMergeRoutingInput {
    pub run_id: String,
    pub target_id: String,
    pub pr_url: String,
    pub branch: String,
    pub expected_head: String,
    pub expected_attempt: i64,
    pub expected_updated: String,
    pub expected_owner: String,
    pub bound: String,
    pub reason: String,
}

/// Validator-issued, non-`Clone` consuming request to atomically record
/// Expediter human-merge bounds routing inside a single guarded SQLite write
/// transaction.
#[derive(Debug)]
pub struct RecordExpediterHumanMergeRoutingRequest {
    run_id: String,
    target_id: String,
    pr_url: String,
    branch: String,
    expected_head: String,
    expected_attempt: i64,
    expected_updated: String,
    expected_owner: String,
    bound: String,
    safe_reason: String,
}

impl RecordExpediterHumanMergeRoutingRequest {
    pub fn try_new(input: RecordExpediterHumanMergeRoutingInput) -> Result<Self> {
        let run_id = input.run_id.trim();
        let target_id = input.target_id.trim();
        let pr_url = input.pr_url.trim();
        let branch = input.branch.trim();
        let expected_head = input.expected_head.trim();
        let expected_updated = input.expected_updated.trim();
        let expected_owner = input.expected_owner.trim();
        let bound = order_up_core::expediter::sanitize_display_text(input.bound.trim());
        let safe_reason = order_up_core::expediter::sanitize_display_text(input.reason.trim());
        if run_id.is_empty()
            || target_id.is_empty()
            || pr_url.is_empty()
            || branch.is_empty()
            || expected_head.len() != 40
            || !expected_head.bytes().all(|b| b.is_ascii_hexdigit())
            || input.expected_attempt < 1
            || expected_updated.is_empty()
            || expected_owner.is_empty()
            || bound.is_empty()
            || safe_reason.is_empty()
        {
            return Err(OrderUpError::InvalidData(
                "invalid RecordExpediterHumanMergeRoutingInput".to_owned(),
            ));
        }
        Ok(Self {
            run_id: run_id.to_owned(),
            target_id: target_id.to_owned(),
            pr_url: pr_url.to_owned(),
            branch: branch.to_owned(),
            expected_head: expected_head.to_ascii_lowercase(),
            expected_attempt: input.expected_attempt,
            expected_updated: expected_updated.to_owned(),
            expected_owner: expected_owner.to_owned(),
            bound,
            safe_reason,
        })
    }
}

/// Atomic outcome of [`record_expediter_human_merge_routing`].
#[derive(Debug, Clone)]
pub enum ExpediterHumanMergeRoutingOutcome {
    Recorded,
    HoldActiveOrUnreadable,
    SourceRunStale,
    ConflictingRun(AutoReviseConflict),
}

struct SourceRunGuard<'a> {
    run_id: Option<&'a str>,
    target_id: &'a str,
    pr_url: &'a str,
    branch: &'a str,
    expected_head: &'a str,
    expected_attempt: i64,
    expected_updated: &'a str,
    expected_owner: &'a str,
}

enum SourceRunGuardFailure {
    HoldActiveOrUnreadable,
    SourceRunStale,
    ConflictingRun(AutoReviseConflict),
}

async fn validate_expediter_land_source_tx(
    conn: &mut SqliteConnection,
    guard: &SourceRunGuard<'_>,
) -> std::result::Result<std::result::Result<(), SourceRunGuardFailure>, OrderWriteError> {
    // 1. Fail closed on active or malformed/duplicate-key `execution_hold`.
    if !matches!(
        read_execution_hold_strict(conn).await,
        Ok(StrictExecutionHoldState::Clear)
    ) {
        return Ok(Err(SourceRunGuardFailure::HoldActiveOrUnreadable));
    }

    // 2. Revalidate current source run authority inside this same write transaction.
    let Some(source_run_id) = guard.run_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    let normalized_pr_url = normalize_pr_url(guard.pr_url);
    let source_row = sqlx::query(
        "SELECT stage, attempt, cancel, target_id, head, published_head, pr_url, published_branch, updated
         FROM runs
         WHERE id = ?",
    )
    .bind(source_run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(row) = source_row else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    let (
        Ok(stage),
        Ok(attempt),
        Ok(cancel),
        Ok(target_id),
        Ok(head),
        Ok(published_head),
        Ok(pr_url),
        Ok(published_branch),
        Ok(updated),
    ) = (
        row.try_get::<String, _>("stage"),
        row.try_get::<i64, _>("attempt"),
        row.try_get::<i64, _>("cancel"),
        row.try_get::<String, _>("target_id"),
        row.try_get::<Option<String>, _>("head"),
        row.try_get::<Option<String>, _>("published_head"),
        row.try_get::<Option<String>, _>("pr_url"),
        row.try_get::<Option<String>, _>("published_branch"),
        row.try_get::<String, _>("updated"),
    )
    else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    let tracked_head = published_head
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| head.as_deref().map(str::trim).filter(|s| !s.is_empty()));
    let run_valid = cancel == 0
        && stage == "pr_open"
        && attempt == guard.expected_attempt
        && updated == guard.expected_updated
        && target_id == guard.target_id
        && head
            .as_deref()
            .map(str::trim)
            .is_some_and(|h| h.eq_ignore_ascii_case(guard.expected_head))
        && tracked_head.is_some_and(|h| h.eq_ignore_ascii_case(guard.expected_head))
        && pr_url
            .as_deref()
            .is_some_and(|u| normalize_pr_url(u) == normalized_pr_url)
        && published_branch.as_deref() == Some(guard.branch);
    if !run_valid {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }
    if crate::paseo_threads::pending_question_for_run(conn, source_run_id, attempt)
        .await?
        .is_some()
    {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }
    if crate::buzz_builds::ReviewBinding::current(conn, source_run_id)
        .await?
        .is_some()
    {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }

    // 2b. Revalidate exact-head clean CI and owner-feedback observations inside this same write
    // transaction so a concurrent `pr_watch` refresh (failing CI or new `CHANGES_REQUESTED`
    // review on the same attempt/head without touching `runs.updated`) cannot slip past enrollment
    // or human-merge routing.
    if !has_table(conn, "pr_ci_observations").await? {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }
    let ci_row = sqlx::query(
        "SELECT head, pr_url, observed, checks
         FROM pr_ci_observations
         WHERE run_id = ? AND attempt = ?",
    )
    .bind(source_run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(ci_row) = ci_row else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    let (Ok(ci_head), Ok(ci_pr_url), Ok(ci_observed), Ok(ci_checks_raw)) = (
        ci_row.try_get::<String, _>("head"),
        ci_row.try_get::<String, _>("pr_url"),
        ci_row.try_get::<String, _>("observed"),
        ci_row.try_get::<String, _>("checks"),
    ) else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    if !ci_head.trim().eq_ignore_ascii_case(guard.expected_head)
        || normalize_pr_url(&ci_pr_url) != normalized_pr_url
    {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }
    let Some(ci_observed_dt) = parse_strict_rfc3339_utc(&ci_observed) else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    let Some(decoded_ci) = decode_ci_observation_checks(&ci_checks_raw, ci_observed_dt) else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    if !decoded_ci.failed_names.is_empty() {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }

    let expected_owner = guard.expected_owner.trim();
    if expected_owner.is_empty() || !has_table(conn, "pr_owner_feedback").await? {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }
    let fb_row = sqlx::query(
        "SELECT head, pr_url, owner, observed, reviews
         FROM pr_owner_feedback
         WHERE run_id = ? AND attempt = ?",
    )
    .bind(source_run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(fb_row) = fb_row else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    let (Ok(fb_head), Ok(fb_pr_url), Ok(fb_owner), Ok(fb_observed), Ok(fb_reviews_raw)) = (
        fb_row.try_get::<String, _>("head"),
        fb_row.try_get::<String, _>("pr_url"),
        fb_row.try_get::<String, _>("owner"),
        fb_row.try_get::<String, _>("observed"),
        fb_row.try_get::<String, _>("reviews"),
    ) else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    if !fb_head.trim().eq_ignore_ascii_case(guard.expected_head)
        || normalize_pr_url(&fb_pr_url) != normalized_pr_url
        || !fb_owner.trim().eq_ignore_ascii_case(expected_owner)
        || parse_rfc3339_unix(&fb_observed).is_none()
    {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }
    let Some((has_cr, _cr_ids)) = decode_owner_feedback_reviews(&fb_reviews_raw) else {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    };
    // Any unsuperseded `CHANGES_REQUESTED` review on this head blocks Active
    // landing/routing independently of `auto_revise_ledger.handled_batches`
    // (a queued revision child may fail or be cancelled without moving the head,
    // or a bodyless change request may have shared a batch).
    if has_cr {
        return Ok(Err(SourceRunGuardFailure::SourceRunStale));
    }

    // 3. Revalidate absence of conflicting active revision runs inside this same write tx.
    let active_rows = sqlx::query(
        "SELECT id, identifier, target_id, stage, pr_url, published_branch, task_spec
         FROM runs
         WHERE cancel = 0 AND stage != 'pr_open' AND id != ?",
    )
    .bind(source_run_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in &active_rows {
        let active_stage: String = row.try_get("stage").map_err(db_err)?;
        if !ACTIVE_STAGES.contains(&active_stage.as_str()) {
            continue;
        }
        let task_spec: Option<String> = row.try_get("task_spec").map_err(db_err)?;
        if pr_review_inputs(task_spec.as_deref()).is_some()
            || run_task_kind(task_spec.as_deref()).as_deref() == Some(PR_REVIEW_TASK)
        {
            continue;
        }
        let run_pr_url: Option<String> = row.try_get("pr_url").map_err(db_err)?;
        let run_target_id: String = row.try_get("target_id").map_err(db_err)?;
        let run_branch: Option<String> = row.try_get("published_branch").map_err(db_err)?;
        let same_url = run_pr_url
            .as_deref()
            .is_some_and(|u| normalize_pr_url(u) == normalized_pr_url);
        let same_branch =
            run_target_id == guard.target_id && run_branch.as_deref() == Some(guard.branch);
        let queued_revise = pr_revise_inputs(task_spec.as_deref()).is_some_and(|rv| {
            normalize_pr_url(&rv.pr_url) == normalized_pr_url
                || (run_target_id == guard.target_id && rv.head_branch == guard.branch)
        });
        if same_url || same_branch || queued_revise {
            return Ok(Err(SourceRunGuardFailure::ConflictingRun(
                AutoReviseConflict {
                    run_id: row.try_get("id").map_err(db_err)?,
                    identifier: row.try_get("identifier").map_err(db_err)?,
                    stage: active_stage,
                },
            )));
        }
    }

    Ok(Ok(()))
}

/// Returns true when a human-merge routing marker exists for `(run_id, head)`,
/// matching both canonical lowercase keys and any pre-existing mixed-case head
/// SHA keys while preserving exact `run_id` case.
pub(crate) async fn auto_merge_routed_marker_exists_sql(
    conn: &mut SqliteConnection,
    run_id: &str,
    head: &str,
) -> Result<bool> {
    let run_id_trimmed = run_id.trim();
    let head_lower = head.trim().to_ascii_lowercase();
    let canonical_key =
        order_up_core::expediter::auto_merge_routed_setting_key(run_id_trimmed, &head_lower);
    let prefix = format!("auto-merge-routed:{run_id_trimmed}:");
    let prefix_len = prefix.chars().count() as i64;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM settings
             WHERE key = ?
                OR (
                    substr(key, 1, ?) = ?
                    AND lower(substr(key, ?)) = ?
                )
         )",
    )
    .bind(&canonical_key)
    .bind(prefix_len)
    .bind(&prefix)
    .bind(prefix_len + 1)
    .bind(&head_lower)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(exists)
}

#[allow(clippy::too_many_arguments)]
pub async fn enqueue_expediter_land_pr(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    receipt_key: &str,
    receipt_val: &Value,
    expected_attempt: i64,
    expected_updated: &str,
    expected_owner: &str,
    req: &EnqueueLandRequest,
    now: OffsetDateTime,
) -> std::result::Result<ExpediterLandAdmitOutcome, OrderWriteError> {
    if let Err(failure) = validate_expediter_land_source_tx(
        conn,
        &SourceRunGuard {
            run_id: req.run_id.as_deref(),
            target_id: &req.target_id,
            pr_url: &req.pr_url,
            branch: &req.branch,
            expected_head: &req.queued_head,
            expected_attempt,
            expected_updated,
            expected_owner,
        },
    )
    .await?
    {
        return Ok(match failure {
            SourceRunGuardFailure::HoldActiveOrUnreadable => {
                ExpediterLandAdmitOutcome::HoldActiveOrUnreadable
            }
            SourceRunGuardFailure::SourceRunStale => ExpediterLandAdmitOutcome::SourceRunStale,
            SourceRunGuardFailure::ConflictingRun(c) => {
                ExpediterLandAdmitOutcome::ConflictingRun(c)
            }
        });
    }

    // 4. Honor the persisted human-merge routing marker and prior same-run/same-head
    // Land Queue history atomically inside this write transaction so a transient bound
    // clearing or an owner-cancelled/dequeued landing cannot be silently re-enrolled on
    // the unchanged head (bypassing human merge routing or guarded dequeued recovery).
    let source_run_id = req
        .run_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| OrderUpError::InvalidData("missing validated source run id".to_owned()))?;
    if auto_merge_routed_marker_exists_sql(conn, source_run_id, &req.queued_head).await? {
        return Ok(ExpediterLandAdmitOutcome::AlreadyRoutedToHumanMerge);
    }
    if has_table(conn, "land_queue").await? {
        let prior_settled: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1 FROM land_queue
                 WHERE lower(repository) = lower(?)
                   AND pr_number = ?
                   AND run_id = ?
                   AND (
                       lower(queued_head) = lower(?)
                       OR lower(COALESCE(rebased_head, '')) = lower(?)
                   )
                   AND state NOT IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked')
             )",
        )
        .bind(&req.repository)
        .bind(req.pr_number as i64)
        .bind(source_run_id)
        .bind(&req.queued_head)
        .bind(&req.queued_head)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if prior_settled {
            return Ok(ExpediterLandAdmitOutcome::HeadPreviouslyQueued);
        }
    }

    // 5. Enqueue Land Queue entry first and persist the authorization receipt
    // inside this same write transaction ONLY for a newly queued entry so a
    // concurrent enrollment returning `AlreadyQueued` never creates or
    // overwrites an authorization receipt.
    let outcome = controller.enqueue_land_pr(conn, req, now).await?;
    if matches!(
        outcome,
        crate::controller_store::EnqueueLandOutcome::Queued(_)
    ) {
        controller
            .set_setting(conn, receipt_key, receipt_val)
            .await?;
    }
    Ok(ExpediterLandAdmitOutcome::Enqueued(Box::new(outcome)))
}

pub(crate) async fn record_expediter_human_merge_routing(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    req: RecordExpediterHumanMergeRoutingRequest,
    now: OffsetDateTime,
) -> std::result::Result<ExpediterHumanMergeRoutingOutcome, OrderWriteError> {
    if let Err(failure) = validate_expediter_land_source_tx(
        conn,
        &SourceRunGuard {
            run_id: Some(&req.run_id),
            target_id: &req.target_id,
            pr_url: &req.pr_url,
            branch: &req.branch,
            expected_head: &req.expected_head,
            expected_attempt: req.expected_attempt,
            expected_updated: &req.expected_updated,
            expected_owner: &req.expected_owner,
        },
    )
    .await?
    {
        return Ok(match failure {
            SourceRunGuardFailure::HoldActiveOrUnreadable => {
                ExpediterHumanMergeRoutingOutcome::HoldActiveOrUnreadable
            }
            SourceRunGuardFailure::SourceRunStale => {
                ExpediterHumanMergeRoutingOutcome::SourceRunStale
            }
            SourceRunGuardFailure::ConflictingRun(c) => {
                ExpediterHumanMergeRoutingOutcome::ConflictingRun(c)
            }
        });
    }

    let setting_key =
        order_up_core::expediter::auto_merge_routed_setting_key(&req.run_id, &req.expected_head);
    let setting_val = serde_json::json!({
        "run_id": req.run_id,
        "head": req.expected_head,
        "pr_url": req.pr_url,
        "bound": req.bound,
        "reason": req.safe_reason,
    });
    let summary = format!(
        "Pull request open (ready for review): {}\n\n{} PR remains open for human merge.",
        req.pr_url, req.safe_reason
    );
    controller
        .set_setting(conn, &setting_key, &setting_val)
        .await?;
    controller
        .update_waiting_summary(
            conn,
            &req.run_id,
            req.expected_attempt,
            "pr_open",
            &summary,
            now,
        )
        .await?;
    Ok(ExpediterHumanMergeRoutingOutcome::Recorded)
}

/// Strictly decode `pr_ci_observations.checks`, rejecting duplicate JSON keys,
/// non-object rows, and malformed `active_failure`/`name`/`completed` types.
///
/// - Absent `active_failure` (legacy observations) is treated as an active failure.
/// - Literal `active_failure: false` suppresses that check entry (recovered rerun).
/// - Literal `active_failure: true` includes that check entry.
/// - Any other `active_failure` type (e.g. string `"false"`, `null`, number) returns
///   `None` so invalid evidence fails closed and suppresses CI revision proposals.
pub(crate) struct DecodedCiChecks {
    pub(crate) failed_names: Vec<String>,
    pub(crate) per_check_since: BTreeMap<String, i64>,
    pub(crate) check_records: Vec<ObservedFailingCiCheck>,
    pub(crate) earliest_completed: Option<i64>,
}

pub(crate) fn decode_ci_observation_checks(
    checks_raw: &str,
    observed_utc: OffsetDateTime,
) -> Option<DecodedCiChecks> {
    let observed_unix = observed_utc.unix_timestamp();
    let observed_nanos = observed_utc.unix_timestamp_nanos();
    let parsed = order_up_core::expediter::parse_json_no_duplicate_keys(checks_raw).ok()?;
    let map = parsed.as_object()?;
    let mut failed_names = Vec::new();
    let mut per_check_since: BTreeMap<String, i64> = BTreeMap::new();
    // Group per-check records by lossless identity (`name_hash` when present,
    // else display name) so two distinct checks that redact to the same display
    // string never merge or share completion timestamps.
    let mut records_by_key: BTreeMap<String, ObservedFailingCiCheck> = BTreeMap::new();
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
        let name_hash = match obj.get("name_hash") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()) => {
                Some(s.to_ascii_lowercase())
            }
            Some(_) => return None,
        };
        // Distinguish legitimate legacy missing/null `completed` (falls back to
        // validated `observed_utc`) from an explicitly present malformed string
        // (such as `"not-a-timestamp"`, `"2026-12-30X10:00:00Z"`, or padded
        // `"2026-12-30T10:00:00Z\n"`), which MUST fail closed.
        let completed_utc = match obj.get("completed") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(parse_strict_rfc3339_utc(s)?),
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
        let check_ts = completed_utc
            .map(OffsetDateTime::unix_timestamp)
            .unwrap_or(observed_unix);
        let check_nanos = completed_utc
            .map(OffsetDateTime::unix_timestamp_nanos)
            .unwrap_or(observed_nanos);
        per_check_since
            .entry(trimmed.to_owned())
            .and_modify(|cur| *cur = (*cur).min(check_ts))
            .or_insert(check_ts);
        earliest_completed = Some(match earliest_completed {
            Some(cur) => cur.min(check_ts),
            None => check_ts,
        });
        let key = match &name_hash {
            Some(h) => format!("hash:{h}"),
            None => format!("name:{trimmed}"),
        };
        records_by_key
            .entry(key)
            .and_modify(|rec| {
                rec.failed_since_unix = Some(match rec.failed_since_unix {
                    Some(cur) => cur.min(check_ts),
                    None => check_ts,
                });
                rec.failed_since_nanos = Some(match rec.failed_since_nanos {
                    Some(cur) => cur.min(check_nanos),
                    None => check_nanos,
                });
            })
            .or_insert_with(|| ObservedFailingCiCheck {
                display_name: trimmed.to_owned(),
                identity_hash: name_hash,
                failed_since_unix: Some(check_ts),
                failed_since_nanos: Some(check_nanos),
            });
    }
    failed_names.sort();
    failed_names.dedup();
    Some(DecodedCiChecks {
        failed_names,
        per_check_since,
        check_records: records_by_key.into_values().collect(),
        earliest_completed,
    })
}

/// Strictly decode `pr_owner_feedback.reviews`, rejecting duplicate JSON keys,
/// non-array payloads, non-object entries, missing/non-string/padded/non-canonical
/// `state` values (matching only the exact verbatim GitHub review state literals
/// `CHANGES_REQUESTED`, `APPROVED`, `COMMENTED`, and `DISMISSED`), and
/// missing/non-integer/zero `id` on `CHANGES_REQUESTED` reviews (or non-integer
/// `id` on any review). Returns `None` on invalid evidence so the caller marks
/// `owner_feedback_invalid = true` rather than treating malformed feedback as
/// clean.
pub(crate) fn decode_owner_feedback_reviews(reviews_raw: &str) -> Option<(bool, Vec<u64>)> {
    let parsed = order_up_core::expediter::parse_json_no_duplicate_keys(reviews_raw).ok()?;
    let arr = parsed.as_array()?;
    let mut has_cr = false;
    let mut review_ids = BTreeSet::new();
    for entry in arr {
        let obj = entry.as_object()?;
        let state = obj.get("state").and_then(Value::as_str)?;
        match state {
            "CHANGES_REQUESTED" => {
                let id = obj.get("id").and_then(Value::as_u64).filter(|&id| id > 0)?;
                has_cr = true;
                review_ids.insert(id);
            }
            "APPROVED" | "COMMENTED" | "DISMISSED" => {
                if let Some(id_val) = obj.get("id") {
                    if !id_val.is_null() && id_val.as_u64().is_none() {
                        return None;
                    }
                }
            }
            _ => return None,
        }
    }
    Some((has_cr, review_ids.into_iter().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_strict_rfc3339_utc_accepts_t_and_offsets_and_rejects_malformed_separators() {
        let base = parse_strict_rfc3339_utc("2026-12-30T11:00:00Z")
            .unwrap()
            .unix_timestamp();
        assert_eq!(parse_rfc3339_unix("2026-12-30t11:00:00Z"), Some(base));
        assert_eq!(parse_rfc3339_unix("2026-12-30t11:00:00z"), Some(base));
        assert_eq!(parse_rfc3339_unix("2026-12-30T11:00:00+00:00"), Some(base));
        assert_eq!(parse_rfc3339_unix("2026-12-30t13:00:00+02:00"), Some(base));
        assert_eq!(parse_rfc3339_unix("2026-12-30T07:00:00-04:00"), Some(base));
        assert_eq!(parse_rfc3339_unix("2026-12-30T11:00:00.500Z"), Some(base));

        // Non-RFC3339 separator bytes and leading/trailing whitespace MUST be rejected.
        assert_eq!(parse_rfc3339_unix("2026-12-30X11:00:00Z"), None);
        assert_eq!(parse_rfc3339_unix("2026-12-30 11:00:00Z"), None);
        assert_eq!(parse_rfc3339_unix(" 2026-12-30T11:00:00Z"), None);
        assert_eq!(parse_rfc3339_unix("2026-12-30T11:00:00Z\n"), None);
        assert_eq!(parse_rfc3339_unix("2026-12-30T11:00:00Z "), None);
        assert_eq!(parse_rfc3339_unix("\t2026-12-30T11:00:00Z"), None);
        assert_eq!(parse_rfc3339_unix("2026-12-30T11:00:00"), None);
        assert_eq!(parse_rfc3339_unix("not-a-timestamp"), None);
        assert_eq!(parse_rfc3339_unix(""), None);

        // Out-of-range UTC year conversions MUST return `None` without panicking
        // (`9999-12-31T23:59:59-01:00` -> UTC year 10000; `0000-01-01T00:00:00+01:00` -> UTC year -1),
        // while valid adjacent boundaries in canonical UTC year `0000..=9999` succeed and round-trip.
        assert_eq!(parse_strict_rfc3339_utc("9999-12-31T23:59:59-01:00"), None);
        assert_eq!(parse_strict_rfc3339_utc("0000-01-01T00:00:00+01:00"), None);

        let max_valid = parse_strict_rfc3339_utc("9999-12-31T22:59:59-01:00")
            .expect("UTC 9999-12-31T23:59:59+00:00 must succeed");
        let max_fmt = order_up_core::format_utc_seconds(max_valid);
        assert_eq!(max_fmt, "9999-12-31T23:59:59+00:00");
        assert_eq!(parse_strict_rfc3339_utc(&max_fmt), Some(max_valid));

        let min_valid = parse_strict_rfc3339_utc("0000-01-01T01:00:00+01:00")
            .expect("UTC 0000-01-01T00:00:00+00:00 must succeed");
        let min_fmt = order_up_core::format_utc_seconds(min_valid);
        assert_eq!(min_fmt, "0000-01-01T00:00:00+00:00");
        assert_eq!(parse_strict_rfc3339_utc(&min_fmt), Some(min_valid));
    }

    #[test]
    fn decode_ci_observation_checks_distinguishes_missing_completed_from_malformed() {
        let obs_dt = parse_strict_rfc3339_utc("2026-12-30T10:00:00.250Z").unwrap();
        let obs_unix = obs_dt.unix_timestamp();
        let obs_nanos = obs_dt.unix_timestamp_nanos();
        // Legitimate legacy missing or null `completed` falls back to validated `observed_utc`.
        for legacy_json in [
            r#"{"1":{"name":"cargo test","active_failure":true}}"#,
            r#"{"1":{"name":"cargo test","active_failure":true,"completed":null}}"#,
        ] {
            let decoded = decode_ci_observation_checks(legacy_json, obs_dt)
                .expect("legacy missing/null completed must fall back to observed_utc");
            assert_eq!(decoded.failed_names, vec!["cargo test".to_owned()]);
            assert_eq!(decoded.earliest_completed, Some(obs_unix));
            assert_eq!(decoded.check_records[0].failed_since_unix, Some(obs_unix));
            assert_eq!(decoded.check_records[0].failed_since_nanos, Some(obs_nanos));
        }

        // Explicitly present malformed `completed` strings MUST fail closed (`None`) instead
        // of silently falling back to `observed_utc`.
        for bad_completed in [
            "",
            "not-a-timestamp",
            "2026-12-30X10:00:00Z",
            " 2026-12-30T10:00:00Z",
            "2026-12-30T10:00:00Z\n",
            "9999-12-31T23:59:59-01:00",
        ] {
            let payload = serde_json::json!({
                "1": {
                    "name": "cargo test",
                    "active_failure": true,
                    "completed": bad_completed,
                }
            })
            .to_string();
            assert!(
                decode_ci_observation_checks(&payload, obs_dt).is_none(),
                "explicitly malformed completed {bad_completed:?} must fail closed"
            );
        }

        // Valid fractional RFC3339 `completed` preserves exact nanosecond precision.
        let frac_payload = serde_json::json!({
            "1": {
                "name": "cargo test",
                "active_failure": true,
                "completed": "2026-12-30T10:00:00.900Z",
            }
        })
        .to_string();
        let frac_decoded =
            decode_ci_observation_checks(&frac_payload, obs_dt).expect("valid fractional");
        let expected_frac = parse_strict_rfc3339_utc("2026-12-30T10:00:00.900Z").unwrap();
        assert_eq!(
            frac_decoded.earliest_completed,
            Some(expected_frac.unix_timestamp())
        );
        assert_eq!(
            frac_decoded.check_records[0].failed_since_nanos,
            Some(expected_frac.unix_timestamp_nanos())
        );
    }

    #[tokio::test]
    async fn collect_expediter_inputs_handles_blob_run_questions_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("blob_questions.sqlite3");
        let (write_db, writer) = crate::OrderUpWriteDb::open(&db_path, 16, None)
            .await
            .unwrap();
        drop(write_db);
        drop(writer);

        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();

        sqlx::query(
            "INSERT INTO runs (
                id, issue_id, identifier, title, instructions, fingerprint, target_id,
                profile_hash, stage_id, stage, attempt, cancel, summary, created, updated
            ) VALUES (
                'run-blob-q', 1, 'DEMO-1', 't', '', 'fp-1', 'demo',
                'ph', '', 'coding', 1, 0, '',
                '2026-12-30T10:00:00Z', X'FFFE'
            )",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        // Store invalid UTF-8 BLOB values in TEXT columns `question_id` and `created`.
        sqlx::query(
            "INSERT INTO run_questions (
                question_id, run_id, attempt, prompt, status, created, updated
            ) VALUES (X'FFFE', 'run-blob-q', 1, 'prompt', 'pending', X'FFFE', '2026-12-30T10:00:00Z')",
        )
        .execute(&mut *conn)
        .await
        .unwrap();

        let reg = ProjectRegistry::default();
        let inputs = collect_expediter_inputs(&mut conn, &reg, "operator")
            .await
            .expect("invalid UTF-8 BLOB in run_questions/runs.updated must not panic or error");
        let entry = inputs
            .run_inputs
            .iter()
            .find(|r| r.run_id == "run-blob-q")
            .expect("run-blob-q collected");
        assert!(entry.has_pending_question);
        assert!(entry.pending_question_ambiguous);
        assert!(entry.pending_question_id.is_none());
        assert!(entry.pending_question_created_nanos.is_none());
        assert!(entry.updated_invalid);
        assert!(entry.updated_nanos.is_none());
    }

    #[tokio::test]
    async fn enqueue_expediter_land_pr_fails_closed_on_blob_storage_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("blob_land_guard.sqlite3");
        let (write_db, writer) = crate::OrderUpWriteDb::open(&db_path, 16, None)
            .await
            .unwrap();
        drop(write_db);
        drop(writer);

        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let head = "1111111111111111111111111111111111111111";
        let pr_url = "https://github.com/acme/demo/pull/42";
        let branch = "order-up/demo-42";
        let expected_updated = "2026-12-30T10:00:00Z";
        let now = parse_strict_rfc3339_utc("2026-12-30T10:15:00Z").unwrap();

        sqlx::query(
            "INSERT INTO runs (
                id, issue_id, identifier, title, instructions, fingerprint, target_id,
                profile_hash, stage_id, stage, attempt, cancel, summary,
                head, published_head, pr_url, published_branch, created, updated
            ) VALUES (
                'run-blob-land', 42, 'DEMO-42', 't', '', 'fp-42', 'demo',
                'ph', '', 'pr_open', 1, 0, '',
                ?, ?, ?, ?, '2026-12-30T09:00:00Z', X'FFFE'
            )",
        )
        .bind(head)
        .bind(head)
        .bind(pr_url)
        .bind(branch)
        .execute(&mut *conn)
        .await
        .unwrap();

        let controller = ControllerStore::new(
            crate::OrderUpReadStore,
            crate::OrderUpWriteStore::new(crate::OrderUpReadStore),
        );
        let receipt_key = "auto-merge-auth:run-blob-land:1111111111111111111111111111111111111111";
        let receipt_val = serde_json::json!({ "authorized": true });
        let req = EnqueueLandRequest {
            repository: "acme/demo".to_owned(),
            target_id: "demo".to_owned(),
            pr_number: 42,
            pr_url: pr_url.to_owned(),
            branch: branch.to_owned(),
            base_branch: "main".to_owned(),
            queued_head: head.to_owned(),
            patch_id: None,
            run_id: Some("run-blob-land".to_owned()),
            queued_by: "expediter".to_owned(),
            depends_on_pr: None,
        };

        // 1. Invalid UTF-8 BLOB in `runs.updated` returns SourceRunStale without panicking.
        let outcome = enqueue_expediter_land_pr(
            &controller,
            &mut conn,
            receipt_key,
            &receipt_val,
            1,
            expected_updated,
            "operator",
            &req,
            now,
        )
        .await
        .expect("BLOB runs.updated must not panic or error");
        assert!(matches!(outcome, ExpediterLandAdmitOutcome::SourceRunStale));

        // 2. Valid `runs.updated`, invalid UTF-8 BLOB in `pr_ci_observations.observed`.
        sqlx::query("UPDATE runs SET updated = ? WHERE id = 'run-blob-land'")
            .bind(expected_updated)
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO pr_ci_observations (run_id, attempt, head, pr_url, observed, checks)
             VALUES ('run-blob-land', 1, ?, ?, X'FFFE', '{}')",
        )
        .bind(head)
        .bind(pr_url)
        .execute(&mut *conn)
        .await
        .unwrap();
        let outcome_ci = enqueue_expediter_land_pr(
            &controller,
            &mut conn,
            receipt_key,
            &receipt_val,
            1,
            expected_updated,
            "operator",
            &req,
            now,
        )
        .await
        .expect("BLOB pr_ci_observations.observed must not panic or error");
        assert!(matches!(
            outcome_ci,
            ExpediterLandAdmitOutcome::SourceRunStale
        ));

        // 3. Valid `pr_ci_observations`, invalid UTF-8 BLOB in `pr_owner_feedback.observed`.
        sqlx::query("UPDATE pr_ci_observations SET observed = ? WHERE run_id = 'run-blob-land'")
            .bind(expected_updated)
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO pr_owner_feedback (run_id, attempt, head, pr_url, owner, observed, reviews)
             VALUES ('run-blob-land', 1, ?, ?, 'operator', X'FFFE', '[]')",
        )
        .bind(head)
        .bind(pr_url)
        .execute(&mut *conn)
        .await
        .unwrap();
        let outcome_fb = enqueue_expediter_land_pr(
            &controller,
            &mut conn,
            receipt_key,
            &receipt_val,
            1,
            expected_updated,
            "operator",
            &req,
            now,
        )
        .await
        .expect("BLOB pr_owner_feedback.observed must not panic or error");
        assert!(matches!(
            outcome_fb,
            ExpediterLandAdmitOutcome::SourceRunStale
        ));

        // Zero land_queue rows and zero authorization receipt written across all 3 BLOB cases.
        let lq_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM land_queue")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(lq_count, 0);
        let receipt_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM settings WHERE key = ?")
            .bind(receipt_key)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(receipt_count, 0);

        // 4. Writer upsert against existing BLOB `pr_owner_feedback.observed = X'FFFE'`
        // recovers cleanly without panicking instead of crashing the watcher refresh.
        controller
            .upsert_pr_owner_feedback(
                &mut conn,
                &crate::UpsertPrOwnerFeedbackRequest {
                    run_id: "run-blob-land".to_owned(),
                    attempt: 1,
                    head: head.to_owned(),
                    pr_url: pr_url.to_owned(),
                    owner: "operator".to_owned(),
                    observed: "2026-12-30T10:15:00Z".to_owned(),
                    reviews_json: "[]".to_owned(),
                },
            )
            .await
            .expect("upsert_pr_owner_feedback must recover BLOB observed without panicking");
        let recovered_fb: (String, String) = sqlx::query_as(
            "SELECT observed, reviews FROM pr_owner_feedback WHERE run_id = 'run-blob-land' AND attempt = 1",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(recovered_fb.0, "2026-12-30T10:15:00+00:00");
        assert_eq!(recovered_fb.1, "[]");

        // 5. Same-second upsert when persisted `pr_owner_feedback.reviews` is a BLOB
        // fails closed to `[{"id":0,"state":"INVALID"}]` without panicking.
        sqlx::query(
            "UPDATE pr_owner_feedback SET reviews = X'FFFE' WHERE run_id = 'run-blob-land' AND attempt = 1",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        controller
            .upsert_pr_owner_feedback(
                &mut conn,
                &crate::UpsertPrOwnerFeedbackRequest {
                    run_id: "run-blob-land".to_owned(),
                    attempt: 1,
                    head: head.to_owned(),
                    pr_url: pr_url.to_owned(),
                    owner: "operator".to_owned(),
                    observed: "2026-12-30T10:15:00Z".to_owned(),
                    reviews_json: "[]".to_owned(),
                },
            )
            .await
            .expect("equal-second BLOB reviews must fail closed without panicking");
        let invalidated_reviews: String = sqlx::query_scalar(
            "SELECT reviews FROM pr_owner_feedback WHERE run_id = 'run-blob-land' AND attempt = 1",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(invalidated_reviews, r#"[{"id":0,"state":"INVALID"}]"#);

        // 6. Writer upsert against existing BLOB `pr_ci_observations.observed = X'FFFE'`
        // recovers cleanly without panicking or erroring.
        sqlx::query(
            "UPDATE pr_ci_observations SET observed = X'FFFE' WHERE run_id = 'run-blob-land' AND attempt = 1",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        controller
            .upsert_pr_ci_observation(
                &mut conn,
                &crate::UpsertPrCiObservationRequest {
                    run_id: "run-blob-land".to_owned(),
                    attempt: 1,
                    head: head.to_owned(),
                    pr_url: pr_url.to_owned(),
                    observed: "2026-12-30T10:15:00Z".to_owned(),
                    checks_json: "{}".to_owned(),
                },
            )
            .await
            .expect("upsert_pr_ci_observation must recover BLOB observed without panicking");
        let recovered_ci_obs: String = sqlx::query_scalar(
            "SELECT observed FROM pr_ci_observations WHERE run_id = 'run-blob-land' AND attempt = 1",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(recovered_ci_obs, "2026-12-30T10:15:00Z");

        // 7. Duplicate JSON keys inside flattened extra fields of `settings["execution_hold"]`
        // MUST fail closed across `collect_expediter_inputs`, `enqueue_expediter_land_pr`,
        // AND `admit_auto_revise_run` using the shared strict hold decoder.
        sqlx::query(
            "INSERT OR REPLACE INTO settings (key, value)
             VALUES ('execution_hold', '{\"enabled\": false, \"extra\": {\"k\": 1, \"k\": 2}}')",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        let reg = ProjectRegistry::default();
        let sweep_held = collect_expediter_inputs(&mut conn, &reg, "operator")
            .await
            .unwrap();
        assert!(
            sweep_held.hold_active,
            "duplicate-key execution_hold extra fields must set hold_active=true in sweep"
        );
        let land_held = enqueue_expediter_land_pr(
            &controller,
            &mut conn,
            receipt_key,
            &receipt_val,
            1,
            expected_updated,
            "operator",
            &req,
            now,
        )
        .await
        .unwrap();
        assert!(matches!(
            land_held,
            ExpediterLandAdmitOutcome::HoldActiveOrUnreadable
        ));
        let ci_req = crate::pr_advance::AdmitAutoReviseRunRequest::try_new(
            crate::pr_advance::AdmitAutoReviseRunInput {
                run_req: crate::controller_store::InsertRunRequest {
                    run_id: Some("child-dup-hold".to_owned()),
                    issue_id: 4201,
                    identifier: "DEMO-42".to_owned(),
                    title: "Blocked by duplicate-key execution_hold".to_owned(),
                    instructions: "fix ci".to_owned(),
                    fingerprint: "fp-dup-hold".to_owned(),
                    target_id: "demo".to_owned(),
                    profile_hash: "ph".to_owned(),
                    stage_id: String::new(),
                    stage_hash: None,
                    stage_spec: None,
                    task_spec: Some(
                        serde_json::json!({
                            "inputs": {
                                "kind": order_up_core::lessons::PR_REVISE_TASK,
                                "pr_number": 42,
                                "pr_url": pr_url,
                                "head_branch": branch,
                                "queued_head": head,
                                "auto_revise_batch_key": "batch-dup-hold",
                            }
                        })
                        .to_string(),
                    ),
                    feedback_parent: Some("run-blob-land".to_owned()),
                    attach_kind: Some("revise".to_owned()),
                    initial_stage: "queued".to_owned(),
                    initial_summary: String::new(),
                },
                parent_run_id: "run-blob-land".to_owned(),
                expected_parent_attempt: Some(1),
                target_id: "demo".to_owned(),
                pr_number: 42,
                normalized_pr_url: pr_url.to_owned(),
                head_branch: branch.to_owned(),
                tracked_head: head.to_owned(),
                batch_key: "batch-dup-hold".to_owned(),
                review_count: 0,
                max_auto_revisions_per_pr: 2,
                auto_revise_cooldown_secs: 60,
                repository: "acme/demo".to_owned(),
                forge_authority: None,
                now_unix: now.unix_timestamp(),
                expediter_ci_guard: Some(crate::pr_advance::ExpediterCiAdmitGuard {
                    expected_owner: "operator".to_owned(),
                    expected_failed_identities: vec![order_up_core::expediter::ci_check_identity(
                        "cargo test",
                    )],
                    ci_grace_secs: 600,
                    now_nanos: None,
                }),
            },
        )
        .unwrap();
        let ci_held =
            crate::pr_advance::admit_auto_revise_run(&controller, &mut conn, &ci_req, now)
                .await
                .unwrap();
        assert!(
            matches!(ci_held, crate::pr_advance::AutoReviseAdmitOutcome::HoldUnreadable(_)),
            "duplicate-key execution_hold extra fields must return HoldUnreadable in admit_auto_revise_run, got: {ci_held:?}"
        );
        let child_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM runs WHERE id = 'child-dup-hold'")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        assert_eq!(child_count, 0);
    }
}
