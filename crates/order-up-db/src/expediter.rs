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
    decode_ci_observation, decode_owner_feedback, evaluate_run_proposal_candidate,
    is_unknown_write_outcome_summary, parse_json_no_duplicate_keys, parse_pr_watch_tainted_str,
    sanitize_owner_brief_excerpt, sanitize_pr_url, select_canonical_expediter_inputs,
    validate_safe_identity, ActionablePendingQuestion, DriveStateCounts, EvaluatedRunCandidate,
    ExpediterActionKind, ExpediterConfig, ExpediterMode, ExpediterProposal, ExpediterState,
    ExpediterSummary, ExpediterSweepPlan, ExpediterTargetPolicy, ExpediterThreadState, OwnerAction,
    PendingQuestionEvidence, PrWatchTaintState, ReviewFindingEvidence, RunDriveInput,
    ThreadDriveState, TrackedRunDrive,
    ValidCiObservation, ValidOwnerFeedback, PR_WATCH_OBSERVATIONS_TAINTED_KEY,
    WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_core::lessons::pr_revise_inputs;
use order_up_core::pr_advance::{AutoReviseLedger, PR_AUTO_REVISE_SETTING_KEY};
use order_up_core::settings::{parse_execution_hold_str, ExecutionHoldState, EXECUTION_HOLD};
use order_up_core::{parse_strict_rfc3339_utc, OrderUpError, Result};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};

use crate::controller_store::{ControllerStore, ACTIVE_STAGES};
use crate::write_db::OrderWriteError;

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

fn normalize_pr_url(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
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

/// Strictly decodes `settings["execution_hold"]` from raw JSON text using the
/// shared recursive duplicate-key-rejecting parser so input collection, sweep
/// persistence, dispatch preparation, and auto-revise admission share identical
/// fail-closed semantics.
pub(crate) async fn read_execution_hold_strict(
    conn: &mut SqliteConnection,
) -> Result<ExecutionHoldState> {
    let raw = setting_raw_text(conn, EXECUTION_HOLD.as_str()).await?;
    Ok(parse_execution_hold_str(raw.as_deref()))
}

/// Fail-closed boolean wrapper over [`read_execution_hold_strict`] reused across
/// planning (`collect_expediter_inputs`), sweep persistence (`record_expediter_sweep`),
/// and final dispatch preparation (`prepare_expediter_dispatch`).
async fn execution_held(conn: &mut SqliteConnection) -> bool {
    match read_execution_hold_strict(conn).await {
        Ok(state) => state.is_held(),
        Err(_) => true,
    }
}

/// Strictly decodes `settings["pr_watch_observations_tainted"]` fail-closed.
/// Unreadable rows fail closed to [`PrWatchTaintState::Global`].
pub(crate) async fn read_pr_watch_tainted_strict(conn: &mut SqliteConnection) -> PrWatchTaintState {
    match setting_raw_text(conn, PR_WATCH_OBSERVATIONS_TAINTED_KEY).await {
        Ok(raw) => parse_pr_watch_tainted_str(raw.as_deref()),
        Err(_) => PrWatchTaintState::Global,
    }
}

/// Strictly resolves a run's tracked PR head (`COALESCE(published_head, head)`),
/// matching `watch_open_prs` and observation writers exactly:
/// - Only an absent (`NULL`) `published_head` may fall back to `head`.
/// - Explicitly empty, padded, non-40-hex, or SQLite-unreadable (BLOB)
///   `published_head` (or fallback `head`) is rejected fail-closed instead of
///   trimming or falling back to an older `head`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResolvedTrackedHead {
    Valid(String),
    Absent,
    InvalidOrUnreadable,
}

pub(crate) fn resolve_tracked_pr_head(row: &sqlx::sqlite::SqliteRow) -> ResolvedTrackedHead {
    let Ok(published_head) = row.try_get::<Option<String>, _>("published_head") else {
        return ResolvedTrackedHead::InvalidOrUnreadable;
    };
    let Ok(head) = row.try_get::<Option<String>, _>("head") else {
        return ResolvedTrackedHead::InvalidOrUnreadable;
    };
    let raw = match published_head {
        Some(ph) => ph,
        None => match head {
            Some(h) => h,
            None => return ResolvedTrackedHead::Absent,
        },
    };
    if order_up_core::is_valid_git_sha1(&raw) {
        ResolvedTrackedHead::Valid(raw)
    } else {
        ResolvedTrackedHead::InvalidOrUnreadable
    }
}

enum DecodedCiObs {
    Valid(ValidCiObservation),
    Invalid,
}

enum CiObsRow {
    Matched {
        head: String,
        norm_pr_url: String,
        state: DecodedCiObs,
    },
    Corrupt,
}

fn decode_ci_obs_sqlite_row(row: &sqlx::sqlite::SqliteRow) -> CiObsRow {
    match (
        row.try_get::<String, _>("head"),
        row.try_get::<String, _>("pr_url"),
    ) {
        (Ok(obs_head), Ok(obs_pr_url)) => {
            let observed: Option<String> = row.try_get("observed").ok();
            let checks_raw: Option<String> = row.try_get("checks").ok();
            let state = match observed
                .as_deref()
                .zip(checks_raw.as_deref())
                .and_then(|(obs, checks)| decode_ci_observation(obs, checks))
            {
                Some(valid) => DecodedCiObs::Valid(valid),
                None => DecodedCiObs::Invalid,
            };
            CiObsRow::Matched {
                head: obs_head,
                norm_pr_url: normalize_pr_url(&obs_pr_url),
                state,
            }
        }
        _ => CiObsRow::Corrupt,
    }
}

pub(crate) enum DecodedOwnerFb {
    Valid(ValidOwnerFeedback),
    Invalid,
}

pub(crate) enum OwnerFbRow {
    Matched {
        head: String,
        norm_pr_url: String,
        state: DecodedOwnerFb,
    },
    Corrupt,
}

pub(crate) fn decode_owner_fb_sqlite_row(row: &sqlx::sqlite::SqliteRow) -> OwnerFbRow {
    match (
        row.try_get::<String, _>("head"),
        row.try_get::<String, _>("pr_url"),
    ) {
        (Ok(obs_head), Ok(obs_pr_url)) => {
            let observed: Option<String> = row.try_get("observed").ok();
            let reviews_raw: Option<String> = row.try_get("reviews").ok();
            let state = match observed
                .as_deref()
                .zip(reviews_raw.as_deref())
                .and_then(|(obs, reviews)| decode_owner_feedback(obs, reviews))
            {
                Some(valid) => DecodedOwnerFb::Valid(valid),
                None => DecodedOwnerFb::Invalid,
            };
            OwnerFbRow::Matched {
                head: obs_head,
                norm_pr_url: normalize_pr_url(&obs_pr_url),
                state,
            }
        }
        _ => OwnerFbRow::Corrupt,
    }
}

// Keep the single-flight guard independent of the replaceable sweep ledger. Never expire an
// uncertain create. A lost response or failed pointer commit requires explicit reconciliation.
const LAUNCH_GUARD: &str = "workstream_expediter_launch";

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum LaunchGuard {
    Pending(String),
    Bound(String),
}

async fn launch_guard(conn: &mut SqliteConnection) -> Result<Option<LaunchGuard>> {
    setting_raw_text(conn, LAUNCH_GUARD)
        .await?
        .map(|raw| {
            parse_json_no_duplicate_keys(&raw)
                .ok()
                .and_then(|v| serde_json::from_value(v).ok())
                .ok_or_else(|| OrderUpError::InvalidData("invalid Expediter launch guard".into()))
        })
        .transpose()
}

async fn store_guard(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    guard: LaunchGuard,
) -> Result<()> {
    let value = serde_json::to_value(guard)
        .map_err(|_| OrderUpError::InvalidData("cannot encode Expediter launch guard".into()))?;
    controller.set_setting(conn, LAUNCH_GUARD, &value).await
}

/// Only a committed reservation permits a single first launch.
#[derive(Debug)]
pub struct ExpediterLaunchReservation {
    attempt: uuid::Uuid,
    config: ExpediterConfig,
    created_at: i64,
}

impl ExpediterLaunchReservation {
    pub fn attempt(&self) -> uuid::Uuid {
        self.attempt
    }

    pub fn confirm(self, agent_id: uuid::Uuid) -> Result<RecordExpediterThreadRequest> {
        let mut req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: self.config,
            expected_ledger: ExpectedExpediterLedger::Existing(None),
            thread: ExpediterThreadState {
                agent_id: agent_id.to_string(),
                created_at: self.created_at,
                turn_count: 1,
                last_posted_at: self.created_at,
                rotations: 0,
                last_rotated_at: None,
            },
        })?;
        req.launch_attempt = Some(self.attempt);
        Ok(req)
    }
}

#[derive(Debug)]
pub enum ExpediterDispatch {
    Launch(ExpediterLaunchReservation),
    Send(uuid::Uuid),
    Defer,
}

/// Last local check after all Paseo lookups. Never hold the SQLite transaction over a CLI call.
///
/// Compares `expected` strictly against the durable SQLite `ExpediterState` (never the
/// historical status projection) and uses the shared strict `execution_hold` decoder.
pub(crate) async fn prepare_expediter_dispatch(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    expected: &ExpediterState,
) -> std::result::Result<ExpediterDispatch, OrderWriteError> {
    let Some(raw) = setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await? else {
        return Ok(ExpediterDispatch::Defer);
    };
    let Ok(state) = ExpediterState::try_parse_str(Some(&raw), None) else {
        return Ok(ExpediterDispatch::Defer);
    };
    let Some(created_at) = state.last_sweep_at else {
        return Ok(ExpediterDispatch::Defer);
    };
    if state != *expected
        || state.config.mode == ExpediterMode::Off
        || !state.config.paseo_thread_enabled
        || execution_held(conn).await
    {
        return Ok(ExpediterDispatch::Defer);
    }
    match (state.thread, launch_guard(conn).await?) {
        (Some(thread), Some(LaunchGuard::Bound(id))) if thread.agent_id == id => {
            Ok(ExpediterDispatch::Send(
                uuid::Uuid::parse_str(&id)
                    .map_err(|_| OrderUpError::InvalidData("invalid Expediter binding".into()))?,
            ))
        }
        (None, None) => {
            let attempt = uuid::Uuid::new_v4();
            store_guard(controller, conn, LaunchGuard::Pending(attempt.to_string())).await?;
            Ok(ExpediterDispatch::Launch(ExpediterLaunchReservation {
                attempt,
                config: state.config,
                created_at,
            }))
        }
        _ => Ok(ExpediterDispatch::Defer),
    }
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
            Ok(state) => serde_json::to_value(state.to_status_projection())
                .unwrap_or_else(|_| fixed_corrupt()),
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

async fn table_has_columns(
    conn: &mut SqliteConnection,
    pragma_sql: &'static str,
    required: &[&str],
) -> Result<bool> {
    let rows = sqlx::query(pragma_sql)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    if rows.is_empty() {
        return Ok(false);
    }
    let mut cols = BTreeSet::new();
    for row in rows {
        if let Ok(name) = row.try_get::<String, _>("name") {
            cols.insert(name.to_ascii_lowercase());
        }
    }
    Ok(required.iter().all(|c| cols.contains(*c)))
}

async fn run_questions_schema_available(conn: &mut SqliteConnection) -> Result<bool> {
    table_has_columns(
        conn,
        "PRAGMA table_info(run_questions)",
        &[
            "question_id",
            "run_id",
            "attempt",
            "worker_agent_id",
            "prompt",
            "status",
        ],
    )
    .await
}

async fn run_worker_sessions_schema_available(conn: &mut SqliteConnection) -> Result<bool> {
    table_has_columns(
        conn,
        "PRAGMA table_info(run_worker_sessions)",
        &["run_id", "attempt", "role", "agent_id", "status", "started"],
    )
    .await
}

async fn rounds_schema_available(conn: &mut SqliteConnection) -> Result<bool> {
    table_has_columns(
        conn,
        "PRAGMA table_info(rounds)",
        &["id", "run_id", "attempt", "kind", "outcome", "detail"],
    )
    .await
}

#[derive(Debug, Clone)]
struct RawPendingQuestionRow {
    question_id: String,
    attempt: i64,
    worker_agent_id: Option<String>,
    prompt: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerSessionStatusKind {
    /// Exact active / awaiting-owner-input implement session statuses.
    Active,
    /// Exact closed / terminal / stopped implement session statuses.
    Inactive,
    /// Malformed, padded, wrong-case, or unknown textual status -> fail closed `Unavailable`.
    Malformed,
}

fn classify_worker_session_status(status: &str) -> WorkerSessionStatusKind {
    match status {
        "starting" | "running" | "needs_input" => WorkerSessionStatusKind::Active,
        "completed" | "failed" | "cancelled" | "superseded" | "abandoned" | "stopped"
        | "closed" => WorkerSessionStatusKind::Inactive,
        _ => WorkerSessionStatusKind::Malformed,
    }
}

#[derive(Debug, Clone)]
struct LatestImplementSession {
    agent_id: Option<String>,
    status_kind: WorkerSessionStatusKind,
}

struct RunQuestionsSnapshot {
    schema_ok: bool,
    table_corrupt: bool,
    corrupt_runs: BTreeSet<String>,
    pending_by_run: BTreeMap<String, Vec<RawPendingQuestionRow>>,
}

async fn load_run_questions_snapshot(conn: &mut SqliteConnection) -> Result<RunQuestionsSnapshot> {
    let schema_ok = run_questions_schema_available(conn).await?;
    let mut table_corrupt = false;
    let mut corrupt_runs = BTreeSet::new();
    let mut pending_by_run: BTreeMap<String, Vec<RawPendingQuestionRow>> = BTreeMap::new();
    if !schema_ok {
        return Ok(RunQuestionsSnapshot {
            schema_ok,
            table_corrupt,
            corrupt_runs,
            pending_by_run,
        });
    }
    // Load every pending row PLUS any non-text or malformed textual status row
    // (anything outside the closed resolved set `answered|superseded|cancelled`).
    let q_rows = sqlx::query(
        "SELECT question_id, run_id, attempt, worker_agent_id, prompt, status
         FROM run_questions
         WHERE status NOT IN ('answered', 'superseded', 'cancelled')
            OR typeof(status) != 'text'
         ORDER BY rowid ASC",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in q_rows {
        let Ok(rid) = row.try_get::<String, _>("run_id") else {
            table_corrupt = true;
            continue;
        };
        let Ok(status) = row.try_get::<String, _>("status") else {
            corrupt_runs.insert(rid);
            continue;
        };
        match status.as_str() {
            "pending" => {}
            "answered" | "superseded" | "cancelled" => continue,
            _ => {
                // Malformed/unknown/wrong-case/padded textual status fails closed.
                corrupt_runs.insert(rid);
                continue;
            }
        }
        let (Ok(question_id), Ok(attempt), Ok(worker_agent_id), Ok(prompt)) = (
            row.try_get::<String, _>("question_id"),
            row.try_get::<i64, _>("attempt"),
            row.try_get::<Option<String>, _>("worker_agent_id"),
            row.try_get::<String, _>("prompt"),
        ) else {
            corrupt_runs.insert(rid);
            continue;
        };
        pending_by_run
            .entry(rid)
            .or_default()
            .push(RawPendingQuestionRow {
                question_id,
                attempt,
                worker_agent_id,
                prompt,
            });
    }
    Ok(RunQuestionsSnapshot {
        schema_ok,
        table_corrupt,
        corrupt_runs,
        pending_by_run,
    })
}

struct ImplementSessionsSnapshot {
    table_corrupt: bool,
    latest_by_run_attempt: BTreeMap<(String, i64), std::result::Result<LatestImplementSession, ()>>,
}

async fn load_implement_sessions_snapshot(
    conn: &mut SqliteConnection,
) -> Result<ImplementSessionsSnapshot> {
    let mut table_corrupt = false;
    let mut latest_by_run_attempt: BTreeMap<
        (String, i64),
        std::result::Result<LatestImplementSession, ()>,
    > = BTreeMap::new();
    if !run_worker_sessions_schema_available(conn).await? {
        return Ok(ImplementSessionsSnapshot {
            table_corrupt,
            latest_by_run_attempt,
        });
    }
    // Load exact `implement` rows PLUS any non-text role or malformed case/padded
    // variant of `implement` so corrupt session rows fail closed.
    let s_rows = sqlx::query(
        "SELECT run_id, attempt, role, agent_id, status
         FROM run_worker_sessions
         WHERE role = 'implement'
            OR typeof(role) != 'text'
            OR lower(trim(role)) = 'implement'
         ORDER BY started ASC, rowid ASC",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in s_rows {
        let (Ok(rid), Ok(att)) = (
            row.try_get::<String, _>("run_id"),
            row.try_get::<i64, _>("attempt"),
        ) else {
            table_corrupt = true;
            continue;
        };
        let key = (rid, att);
        if matches!(latest_by_run_attempt.get(&key), Some(Err(()))) {
            continue;
        }
        let Ok(role) = row.try_get::<String, _>("role") else {
            latest_by_run_attempt.insert(key, Err(()));
            continue;
        };
        if role != "implement" {
            // Malformed case/padded textual role variant fails closed.
            latest_by_run_attempt.insert(key, Err(()));
            continue;
        }
        let (Ok(agent_id), Ok(status)) = (
            row.try_get::<Option<String>, _>("agent_id"),
            row.try_get::<String, _>("status"),
        ) else {
            latest_by_run_attempt.insert(key, Err(()));
            continue;
        };
        let status_kind = classify_worker_session_status(&status);
        if status_kind == WorkerSessionStatusKind::Malformed {
            latest_by_run_attempt.insert(key, Err(()));
            continue;
        }
        latest_by_run_attempt.insert(
            key,
            Ok(LatestImplementSession {
                agent_id,
                status_kind,
            }),
        );
    }
    Ok(ImplementSessionsSnapshot {
        table_corrupt,
        latest_by_run_attempt,
    })
}

#[allow(clippy::too_many_arguments)]
fn resolve_pending_question_evidence(
    schema_available: bool,
    corrupt_table: bool,
    corrupt_run_rows: bool,
    run_attempt: i64,
    assigned_worker: Option<&str>,
    latest_implement_session: Option<std::result::Result<&LatestImplementSession, ()>>,
    pending_rows: &[RawPendingQuestionRow],
) -> PendingQuestionEvidence {
    if !schema_available || corrupt_table || corrupt_run_rows {
        return PendingQuestionEvidence::Unavailable;
    }
    if pending_rows.is_empty() {
        return PendingQuestionEvidence::None;
    }
    if matches!(latest_implement_session, Some(Err(()))) {
        return PendingQuestionEvidence::Unavailable;
    }
    if run_attempt < 1 {
        return PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: "run has invalid attempt number".to_owned(),
        };
    }
    let matching_attempt: Vec<&RawPendingQuestionRow> = pending_rows
        .iter()
        .filter(|q| q.attempt == run_attempt)
        .collect();
    if matching_attempt.is_empty() {
        let stale_attempt = pending_rows[0].attempt;
        return PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: format!(
                "pending question belongs to stale attempt {stale_attempt} (current attempt {run_attempt})"
            ),
        };
    }
    if matching_attempt.len() > 1 {
        return PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: "multiple pending worker questions exist for this attempt".to_owned(),
        };
    }
    let q = matching_attempt[0];
    if validate_safe_identity("question_id", &q.question_id).is_err() {
        return PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: "pending question has invalid question_id".to_owned(),
        };
    }
    let Some(q_worker) = q
        .worker_agent_id
        .as_deref()
        .filter(|w| !w.is_empty() && validate_safe_identity("worker_agent_id", w).is_ok())
    else {
        return PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: "pending question has missing or invalid worker_agent_id".to_owned(),
        };
    };
    let Some(prompt_excerpt) = sanitize_owner_brief_excerpt(&q.prompt) else {
        return PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: "pending question has empty prompt".to_owned(),
        };
    };
    let Some(cur_worker) = assigned_worker
        .filter(|w| !w.is_empty() && validate_safe_identity("assigned_worker", w).is_ok())
    else {
        return PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: "current attempt has no valid assigned worker".to_owned(),
        };
    };
    if cur_worker != q_worker {
        return PendingQuestionEvidence::MismatchedOrAmbiguous {
            reason: "pending question worker does not match current assigned worker".to_owned(),
        };
    }
    if let Some(Ok(session)) = latest_implement_session {
        if session.agent_id.as_deref() != Some(q_worker) {
            return PendingQuestionEvidence::MismatchedOrAmbiguous {
                reason: "pending question worker does not match latest implement worker session"
                    .to_owned(),
            };
        }
        if session.status_kind != WorkerSessionStatusKind::Active {
            return PendingQuestionEvidence::MismatchedOrAmbiguous {
                reason: "worker session for pending question is no longer active".to_owned(),
            };
        }
    }
    PendingQuestionEvidence::Actionable(ActionablePendingQuestion {
        attempt: q.attempt,
        question_id: q.question_id.clone(),
        worker_agent_id: q_worker.to_owned(),
        prompt_excerpt: Some(prompt_excerpt),
    })
}

fn format_first_review_finding(findings: &[Value]) -> Option<String> {
    let first = findings.first()?.as_object()?;
    let summary = first
        .get("summary")
        .and_then(Value::as_str)
        .and_then(sanitize_owner_brief_excerpt)?;
    let severity = first
        .get("severity")
        .and_then(Value::as_str)
        .and_then(sanitize_owner_brief_excerpt);
    let file = first
        .get("file")
        .and_then(Value::as_str)
        .and_then(sanitize_owner_brief_excerpt);
    let line = first.get("line").and_then(Value::as_u64);
    let mut parts = String::new();
    if let Some(sev) = severity {
        parts.push('[');
        parts.push_str(&sev);
        parts.push_str("] ");
    }
    if let Some(f) = file {
        parts.push_str(&f);
        if let Some(ln) = line.filter(|&l| l > 0) {
            parts.push(':');
            parts.push_str(&ln.to_string());
        }
        parts.push_str(" — ");
    }
    parts.push_str(&summary);
    if findings.len() > 1 {
        parts.push_str(&format!(" (+{} more)", findings.len() - 1));
    }
    sanitize_owner_brief_excerpt(&parts)
}

fn extract_review_finding_summary(detail: Option<&str>) -> Option<String> {
    let raw = detail?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(parsed) = serde_json::from_str::<Value>(raw) {
        if let Some(findings) = parsed
            .pointer("/verdict/findings")
            .and_then(Value::as_array)
            .or_else(|| parsed.get("findings").and_then(Value::as_array))
        {
            if let Some(formatted) = format_first_review_finding(findings) {
                return Some(formatted);
            }
        }
        if let Some(summary) = parsed
            .pointer("/verdict/summary")
            .and_then(Value::as_str)
            .or_else(|| parsed.get("summary").and_then(Value::as_str))
        {
            return sanitize_owner_brief_excerpt(summary);
        }
        return None;
    }
    if raw.starts_with('{') || raw.starts_with('[') {
        return None;
    }
    sanitize_owner_brief_excerpt(raw)
}

fn review_finding_from_latest_round(
    outcome: &str,
    detail: Option<&str>,
) -> Option<ReviewFindingEvidence> {
    let trimmed = outcome.trim();
    if !trimmed.eq_ignore_ascii_case("changes") && !trimmed.eq_ignore_ascii_case("escalate") {
        return None;
    }
    Some(ReviewFindingEvidence {
        verdict: trimmed.to_ascii_lowercase(),
        summary: extract_review_finding_summary(detail),
    })
}

async fn load_latest_review_rounds(
    conn: &mut SqliteConnection,
) -> Result<BTreeMap<(String, i64), (String, Option<String>)>> {
    let mut latest_review_rounds = BTreeMap::new();
    if !rounds_schema_available(conn).await? {
        return Ok(latest_review_rounds);
    }
    let r_rows = sqlx::query(
        "SELECT run_id, attempt, outcome, detail
         FROM rounds
         WHERE kind IN ('review', 'second_review')
           AND outcome IS NOT NULL
         ORDER BY id ASC",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in r_rows {
        let (Ok(rid), Ok(att)) = (
            row.try_get::<String, _>("run_id"),
            row.try_get::<i64, _>("attempt"),
        ) else {
            continue;
        };
        let Ok(outcome) = row.try_get::<String, _>("outcome") else {
            // Do not retain a stale earlier review verdict if a newer review
            // round row for `(run_id, attempt)` is unreadable.
            latest_review_rounds.remove(&(rid, att));
            continue;
        };
        let detail = row.try_get::<Option<String>, _>("detail").ok().flatten();
        latest_review_rounds.insert((rid, att), (outcome, detail));
    }
    Ok(latest_review_rounds)
}

struct LiveExpediterSnapshot {
    terminal_runs_count: u32,
    run_inputs: Vec<RunDriveInput>,
    land_queue_corrupt: bool,
    active_revise_corrupt: bool,
}

/// Shared live SQLite snapshot loader reused identically by both
/// [`collect_expediter_inputs`] (read snapshot) and [`record_expediter_sweep`]
/// (in-transaction sole-writer revalidation) so planner and writer observe the
/// exact same strict decoders, policies, timestamps, heads, PR observations,
/// pending questions, worker sessions, and review verdicts.
async fn load_live_expediter_snapshot(
    conn: &mut SqliteConnection,
    target_policies: &BTreeMap<String, ExpediterTargetPolicy>,
) -> Result<LiveExpediterSnapshot> {
    let pr_watch_tainted = read_pr_watch_tainted_strict(conn).await;

    // Strictly decode `settings["pr_auto_revise_state"]`, distinguishing absent
    // from corrupt so a corrupt budget ledger fails closed to NeedsOwner.
    let (auto_revise_ledger, auto_revise_budget_unreadable) =
        match setting_raw_text(conn, PR_AUTO_REVISE_SETTING_KEY).await {
            Ok(None) => (AutoReviseLedger::default(), false),
            Ok(Some(raw_text)) => match parse_json_no_duplicate_keys(&raw_text)
                .and_then(|v| AutoReviseLedger::try_parse(Some(&v)))
            {
                Ok(ledger) => (ledger, false),
                Err(_) => (AutoReviseLedger::default(), true),
            },
            Err(_) => (AutoReviseLedger::default(), true),
        };

    // Count terminal/cancelled runs without loading full historical rows.
    let terminal_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM runs
         WHERE cancel != 0
            OR stage IN ('done', 'merged', 'closed', 'cancelled', 'superseded', 'abandoned')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    let terminal_runs_count = u32::try_from(terminal_cnt.max(0)).unwrap_or(u32::MAX);

    // Load non-terminal, non-cancelled runs.
    let open_rows = sqlx::query(
        "SELECT id, identifier, target_id, stage, attempt, cancel, updated,
                pr_url, published_head, head, agent_id, summary, task_spec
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
    let mut active_revise_corrupt = false;
    for row in &open_rows {
        let Ok(stage) = row.try_get::<String, _>("stage") else {
            active_revise_corrupt = true;
            continue;
        };
        if !ACTIVE_STAGES.contains(&stage.as_str()) || stage == "pr_open" {
            continue;
        }
        let Ok(task_spec) = row.try_get::<Option<String>, _>("task_spec") else {
            active_revise_corrupt = true;
            continue;
        };
        if let Some(rv) = pr_revise_inputs(task_spec.as_deref()) {
            let norm = normalize_pr_url(&rv.pr_url);
            if !norm.is_empty() {
                active_revise_urls.insert(norm);
            }
        }
    }

    // Active Land Queue entries (by PR URL and run_id).
    let mut land_urls: BTreeSet<String> = BTreeSet::new();
    let mut land_run_ids: BTreeSet<String> = BTreeSet::new();
    let mut land_queue_corrupt = false;
    if has_table(conn, "land_queue").await? {
        let lq_rows = sqlx::query(
            "SELECT pr_url, run_id FROM land_queue
             WHERE state IN ('queued', 'blocked', 'rebasing', 'verifying', 'waiting_checks', 'merging')",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in lq_rows {
            match row.try_get::<String, _>("pr_url") {
                Ok(url) => {
                    let norm = normalize_pr_url(&url);
                    if !norm.is_empty() {
                        land_urls.insert(norm);
                    }
                }
                Err(_) => land_queue_corrupt = true,
            }
            match row.try_get::<Option<String>, _>("run_id") {
                Ok(Some(rid)) if !rid.is_empty() => {
                    land_run_ids.insert(rid);
                }
                Ok(_) => {}
                Err(_) => land_queue_corrupt = true,
            }
        }
    }

    let board = order_up_core::workstreams::StoredBoard::from_setting(
        setting_raw_text(conn, "order_up_board")
            .await?
            .as_deref()
            .and_then(|raw| parse_json_no_duplicate_keys(raw).ok()),
    );
    let publishable = board.publishable_attempts();

    let questions_snap = load_run_questions_snapshot(conn).await?;
    let sessions_snap = load_implement_sessions_snapshot(conn).await?;
    let latest_review_rounds = load_latest_review_rounds(conn).await?;

    // Cached PR CI observations (`pr_ci_observations`), decoded strictly through
    // the shared `order_up_core::expediter::decode_ci_observation` boundary.
    let mut ci_by_run: BTreeMap<(String, i64), CiObsRow> = BTreeMap::new();
    if has_table(conn, "pr_ci_observations").await? {
        let ci_rows = sqlx::query(
            "SELECT run_id, attempt, head, pr_url, observed, checks FROM pr_ci_observations",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in ci_rows {
            let (Ok(rid), Ok(att)) = (
                row.try_get::<String, _>("run_id"),
                row.try_get::<i64, _>("attempt"),
            ) else {
                continue;
            };
            ci_by_run.insert((rid, att), decode_ci_obs_sqlite_row(&row));
        }
    }

    // Cached owner review feedback (`pr_owner_feedback`), decoded strictly
    // through `order_up_core::expediter::decode_owner_feedback`.
    let mut owner_fb_by_run: BTreeMap<(String, i64), OwnerFbRow> = BTreeMap::new();
    if has_table(conn, "pr_owner_feedback").await? {
        let fb_rows = sqlx::query(
            "SELECT run_id, attempt, head, pr_url, observed, reviews FROM pr_owner_feedback",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in fb_rows {
            let (Ok(rid), Ok(att)) = (
                row.try_get::<String, _>("run_id"),
                row.try_get::<i64, _>("attempt"),
            ) else {
                continue;
            };
            owner_fb_by_run.insert((rid, att), decode_owner_fb_sqlite_row(&row));
        }
    }

    // Assemble pure `RunDriveInput` entries without panicking on corrupt rows.
    let mut run_inputs = Vec::with_capacity(open_rows.len());
    for row in open_rows {
        let (Ok(run_id), Ok(identifier), Ok(target_id), Ok(stage), Ok(attempt), Ok(cancel)) = (
            row.try_get::<String, _>("id"),
            row.try_get::<String, _>("identifier"),
            row.try_get::<String, _>("target_id"),
            row.try_get::<String, _>("stage"),
            row.try_get::<i64, _>("attempt"),
            row.try_get::<i64, _>("cancel"),
        ) else {
            continue;
        };
        let updated: Option<String> = row.try_get("updated").ok();
        let (pr_url, pr_url_unreadable) = match row.try_get::<Option<String>, _>("pr_url") {
            Ok(v) => (v, false),
            Err(_) => (None, true),
        };
        let head: Option<String> = row
            .try_get::<Option<String>, _>("head")
            .ok()
            .flatten()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let (tracked_head, head_invalid) = match resolve_tracked_pr_head(&row) {
            ResolvedTrackedHead::Valid(h) => (Some(h), false),
            ResolvedTrackedHead::Absent => (None, false),
            ResolvedTrackedHead::InvalidOrUnreadable => (None, true),
        };
        let agent_id_res = row.try_get::<Option<String>, _>("agent_id");
        let assigned_worker = agent_id_res
            .as_ref()
            .ok()
            .and_then(|opt| opt.clone())
            .filter(|s| !s.is_empty());
        let summary_raw: String = row
            .try_get::<Option<String>, _>("summary")
            .ok()
            .flatten()
            .unwrap_or_default();

        // Strictly parse `runs.updated` without falling back to `runs.created` or
        // epoch 0; malformed/missing `updated` marks `updated_invalid = true`.
        let (updated_unix, updated_nanos, updated_invalid) =
            match updated.as_deref().and_then(parse_strict_rfc3339_utc) {
                Some(dt) => (dt.unix_timestamp(), Some(dt.unix_timestamp_nanos()), false),
                None => (0, None, true),
            };

        let latest_session = if sessions_snap.table_corrupt {
            Some(Err(()))
        } else {
            sessions_snap
                .latest_by_run_attempt
                .get(&(run_id.clone(), attempt))
                .map(|res| res.as_ref().map_err(|_| ()))
        };
        let question_evidence = if agent_id_res.is_err() {
            PendingQuestionEvidence::Unavailable
        } else {
            let pending_rows = questions_snap
                .pending_by_run
                .get(&run_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            resolve_pending_question_evidence(
                questions_snap.schema_ok,
                questions_snap.table_corrupt,
                questions_snap.corrupt_runs.contains(&run_id),
                attempt,
                assigned_worker.as_deref(),
                latest_session,
                pending_rows,
            )
        };
        let unknown_write_outcome = is_unknown_write_outcome_summary(&summary_raw);
        let owner_summary = sanitize_owner_brief_excerpt(&summary_raw);
        let review_finding = latest_review_rounds
            .get(&(run_id.clone(), attempt))
            .and_then(|(outcome, detail)| {
                review_finding_from_latest_round(outcome, detail.as_deref())
            });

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
            ci_failed_since_unix,
            ci_failed_since_nanos,
            ci_failed_latest_nanos,
            ci_observed_nanos,
            ci_observation_invalid,
        ) = match (
            ci_by_run.remove(&(run_id.clone(), attempt)),
            tracked_head.as_deref(),
            norm_pr.as_deref(),
        ) {
            (Some(CiObsRow::Corrupt), _, _) => (Vec::new(), None, None, None, None, true),
            (
                Some(CiObsRow::Matched {
                    head,
                    norm_pr_url,
                    state,
                }),
                Some(cur_head),
                Some(cur_url),
            ) if head == cur_head && norm_pr_url == cur_url => match state {
                DecodedCiObs::Valid(valid) => {
                    let earliest_unix = valid
                        .earliest_completed_nanos
                        .and_then(|ns| i64::try_from(ns.div_euclid(1_000_000_000)).ok());
                    (
                        valid.failed_names,
                        earliest_unix,
                        valid.earliest_completed_nanos,
                        valid.latest_completed_nanos,
                        Some(valid.observed_nanos),
                        false,
                    )
                }
                DecodedCiObs::Invalid => (Vec::new(), None, None, None, None, true),
            },
            _ => (Vec::new(), None, None, None, None, false),
        };
        let (
            has_unhandled_owner_changes,
            owner_feedback_observed_nanos,
            owner_feedback_latest_submitted_nanos,
            owner_feedback_invalid,
        ) = match (
            owner_fb_by_run.get(&(run_id.clone(), attempt)),
            tracked_head.as_deref(),
            norm_pr.as_deref(),
        ) {
            (Some(OwnerFbRow::Corrupt), _, _) => (false, None, None, true),
            (
                Some(OwnerFbRow::Matched {
                    head,
                    norm_pr_url,
                    state,
                }),
                Some(cur_head),
                Some(cur_url),
            ) if head == cur_head && norm_pr_url == cur_url => match state {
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
                    (
                        !batch_already_handled,
                        Some(valid.observed_nanos),
                        valid.latest_submitted_nanos,
                        false,
                    )
                }
                DecodedOwnerFb::Valid(valid) => (
                    false,
                    Some(valid.observed_nanos),
                    valid.latest_submitted_nanos,
                    false,
                ),
                DecodedOwnerFb::Invalid => (false, None, None, true),
            },
            _ => (false, None, None, false),
        };
        let has_pending_branch_update = if stage == "pr_open" {
            crate::controller_store::has_pending_pr_branch_update_row(conn, &run_id, attempt)
                .await
                .unwrap_or(true)
        } else {
            false
        };
        let pr_open_metadata_invalid = stage == "pr_open"
            && (head_invalid
                || pr_url_unreadable
                || tracked_head.is_none()
                || norm_pr.is_none()
                || pr_watch_tainted.is_run_tainted(&run_id, attempt)
                || has_pending_branch_update);
        let ci_observation_invalid = ci_observation_invalid || pr_open_metadata_invalid;
        let owner_feedback_invalid = owner_feedback_invalid || pr_open_metadata_invalid;

        let policy = target_policies.get(&target_id);
        let auto_bounds_enabled = policy.is_some_and(|p| p.auto_bounds_enabled);
        let auto_revise_enabled = policy.is_some_and(|p| p.auto_revise_on_owner_changes);
        let auto_revise_cap_reached = match (norm_pr.as_deref(), policy) {
            (Some(url), Some(p)) if !auto_revise_budget_unreadable => auto_revise_ledger
                .get(url)
                .is_some_and(|rec| rec.revisions_queued >= p.max_auto_revisions_per_pr),
            _ => false,
        };

        let key = (run_id.clone(), attempt);
        let owner_action = if matches!(question_evidence, PendingQuestionEvidence::Actionable(_)) {
            Some(OwnerAction::Question)
        } else if stage == "publication_attention" {
            Some(OwnerAction::PublicationAttention)
        } else if stage == "ready" && publishable.contains(&key) {
            Some(OwnerAction::Publish)
        } else {
            None
        };
        run_inputs.push(RunDriveInput {
            run_id,
            identifier,
            target_id,
            stage,
            attempt,
            assigned_worker,
            cancel: cancel != 0,
            updated_unix,
            updated_nanos,
            updated_invalid,
            pr_url,
            tracked_head,
            reviewed_head: head,
            owner_action,
            question_evidence,
            unknown_write_outcome,
            review_finding,
            owner_summary,
            in_active_land_queue,
            has_active_revise_run,
            failing_ci_checks,
            ci_failed_since_unix,
            ci_failed_since_nanos,
            ci_failed_latest_nanos,
            ci_observed_nanos,
            ci_observation_invalid,
            has_unhandled_owner_changes,
            owner_feedback_observed_nanos,
            owner_feedback_latest_submitted_nanos,
            owner_feedback_invalid,
            auto_revise_enabled,
            auto_revise_cap_reached,
            auto_revise_budget_unreadable,
            auto_bounds_enabled,
        });
    }

    Ok(LiveExpediterSnapshot {
        terminal_runs_count,
        run_inputs,
        land_queue_corrupt,
        active_revise_corrupt,
    })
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
    // 1. Fail-closed `execution_hold` check (active, malformed, or duplicate-key => held).
    let hold_active = execution_held(conn).await;

    // Read raw JSON text so duplicate keys never silently collapse.
    let existing_state_raw_text = setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await?;

    let target_policies = ExpediterTargetPolicy::map_from_registry(registry);
    let snapshot = load_live_expediter_snapshot(conn, &target_policies).await?;

    Ok(ExpediterSweepInputs {
        hold_active,
        terminal_runs_count: snapshot.terminal_runs_count,
        run_inputs: snapshot.run_inputs,
        existing_state_raw_text,
    })
}

/// Unvalidated inputs used to build [`RecordExpediterSweepRequest`].
#[derive(Debug)]
pub struct RecordExpediterSweepInput {
    /// Thread observed in the same snapshot as the inputs to this sweep.
    pub observed_thread: Option<ExpediterThreadState>,
    pub config: ExpediterConfig,
    pub plan: ExpediterSweepPlan,
    pub terminal_runs_count: u32,
    pub now_unix: i64,
    /// Per-target policy knobs from the active registry so the sole writer
    /// re-evaluates exact live proposal reasons with planner precedence.
    pub target_policies: BTreeMap<String, ExpediterTargetPolicy>,
}

/// Validated, non-`Clone` admission token consumed by [`record_expediter_sweep`].
///
/// Direct struct construction bypasses validation and fails to compile:
///
/// ```compile_fail
/// use std::collections::BTreeMap;
/// use order_up_core::expediter::{ExpediterConfig, ExpediterSweepPlan};
/// use order_up_db::RecordExpediterSweepRequest;
///
/// fn bypass() {
///     let _ = RecordExpediterSweepRequest {
///         observed_thread: None,
///         config: ExpediterConfig::default(),
///         plan: ExpediterSweepPlan::default(),
///         terminal_runs_count: 0,
///         now_unix: 1,
///         now_nanos: 1_000_000_000,
///         target_policies: BTreeMap::new(),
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
    observed_thread: Option<ExpediterThreadState>,
    config: ExpediterConfig,
    plan: ExpediterSweepPlan,
    terminal_runs_count: u32,
    now_unix: i64,
    now_nanos: i128,
    target_policies: BTreeMap<String, ExpediterTargetPolicy>,
}

impl RecordExpediterSweepRequest {
    pub fn try_new(input: RecordExpediterSweepInput) -> Result<Self> {
        let now_nanos = i128::from(input.now_unix) * 1_000_000_000;
        Self::try_new_at_nanos(input, now_nanos)
    }

    /// Builds a validated sweep admission token carrying exact nanosecond
    /// `now_nanos` (whose whole-second floor must match `input.now_unix`).
    pub fn try_new_at_nanos(mut input: RecordExpediterSweepInput, now_nanos: i128) -> Result<Self> {
        input.config.validate()?;
        if let Some(thread) = &input.observed_thread {
            thread.validate()?;
        }
        if input.now_unix <= 0 {
            return Err(OrderUpError::InvalidData(
                "expediter sweep requires positive now_unix".to_owned(),
            ));
        }
        if now_nanos.div_euclid(1_000_000_000) != i128::from(input.now_unix) {
            return Err(OrderUpError::InvalidData(
                "expediter sweep `now_nanos` must match `now_unix`".to_owned(),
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
            if let Some(ref brief) = prop.owner_brief {
                if prop.action != ExpediterActionKind::EmitActionBrief {
                    return Err(OrderUpError::InvalidData(
                        "expediter `proposal.owner_brief` is only valid for `emit_action_brief` proposals"
                            .to_owned(),
                    ));
                }
                brief.validate()?;
            }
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
            if let Some(ref brief) = run.owner_brief {
                if run.drive_state != ThreadDriveState::NeedsOwner {
                    return Err(OrderUpError::InvalidData(
                        "expediter `tracked_run.owner_brief` is only valid for `needs_owner` runs"
                            .to_owned(),
                    ));
                }
                brief.validate()?;
            }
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
            observed_thread: input.observed_thread,
            plan: input.plan,
            terminal_runs_count: input.terminal_runs_count,
            now_unix: input.now_unix,
            now_nanos,
            target_policies: input.target_policies,
        })
    }
}

/// Revalidates EVERY planned proposal and EVERY tracked run inside the
/// sole-writer transaction using the exact shared [`load_live_expediter_snapshot`]
/// loader and [`evaluate_run_proposal_candidate`] evaluator.
///
/// Guarantees:
/// - No stale proposal (nudge, CI revision, auto-land, or owner brief) can be
///   accepted or consume cooldown after concurrent question answers/replacements,
///   unknown write outcomes, PR feedback resolution, head/attempt changes,
///   timestamp refreshes, policy changes, holds, or run cancellation.
/// - Every tracked run (non-owner and owner-blocked alike) and `drive_counts`
///   are refreshed from the exact same live SQLite snapshot with zero recycled
///   planned reasons.
async fn revalidate_sweep_plan_in_tx(
    conn: &mut SqliteConnection,
    cfg: &ExpediterConfig,
    target_policies: &BTreeMap<String, ExpediterTargetPolicy>,
    plan: &mut ExpediterSweepPlan,
    terminal_runs_count: u32,
    hold_active: bool,
    now_nanos: i128,
) -> Result<()> {
    // Never accept an un-evidenced `EmitActionBrief` proposal through the sole writer.
    plan.proposals
        .retain(|p| p.action != ExpediterActionKind::EmitActionBrief || p.owner_brief.is_some());
    if hold_active {
        plan.proposals.clear();
    }

    if plan.proposals.is_empty() && plan.tracked_runs.is_empty() {
        plan.drive_counts.done = plan.drive_counts.done.saturating_add(terminal_runs_count);
        return Ok(());
    }

    let snapshot = load_live_expediter_snapshot(conn, target_policies).await?;
    let live_evals: BTreeMap<&str, (&RunDriveInput, EvaluatedRunCandidate)> = snapshot
        .run_inputs
        .iter()
        .map(|inp| {
            let eval = evaluate_run_proposal_candidate(inp, cfg, hold_active, now_nanos);
            (inp.run_id.as_str(), (inp, eval))
        })
        .collect();

    // 1. Revalidate EVERY planned proposal (all action kinds) BEFORE `apply_sweep`
    //    so rejected proposals burn zero cooldown and leave zero audit entry.
    //    Accepted proposals adopt live recomputed reason/brief so no stale
    //    planned text can ever survive the sole writer.
    if hold_active {
        plan.proposals.clear();
    } else {
        plan.proposals.retain_mut(|prop| {
            if prop.action == ExpediterActionKind::EmitActionBrief && prop.owner_brief.is_none() {
                return false;
            }
            let Some((live_inp, eval)) = live_evals.get(prop.run_id.as_str()) else {
                return false;
            };
            if (snapshot.land_queue_corrupt || snapshot.active_revise_corrupt)
                && (prop.action != ExpediterActionKind::EmitActionBrief
                    || live_inp.stage == "pr_open")
            {
                return false;
            }
            if order_up_core::land_queue::scrub_secrets(&live_inp.identifier) != prop.identifier
                || order_up_core::land_queue::scrub_secrets(&live_inp.target_id) != prop.target_id
            {
                return false;
            }
            let live_sanitized_url = live_inp
                .pr_url
                .as_deref()
                .map(|u| normalize_pr_url(&sanitize_pr_url(u)))
                .filter(|s| !s.is_empty());
            let prop_sanitized_url = prop
                .pr_url
                .as_deref()
                .map(|u| normalize_pr_url(&sanitize_pr_url(u)))
                .filter(|s| !s.is_empty());
            if prop_sanitized_url != live_sanitized_url {
                return false;
            }
            if eval.drive_state != prop.drive_state {
                return false;
            }
            let Some(cand) = eval.candidate.as_ref() else {
                return false;
            };
            if cand.action != prop.action
                || cand.fingerprint != prop.fingerprint
                || cand.owner_brief != prop.owner_brief
            {
                return false;
            }
            prop.reason = cand.proposal_reason.clone();
            prop.owner_brief = cand.owner_brief.clone();
            prop.sanitize_display_fields();
            true
        });
    }

    // 2. Refresh EVERY tracked run (non-owner and owner-blocked alike) and recompute
    //    `drive_counts` from the exact same live SQLite snapshot.
    let had_tracked = !plan.tracked_runs.is_empty();
    let mut refreshed_tracked = Vec::with_capacity(plan.tracked_runs.len());
    let mut newly_terminal_count: u32 = 0;

    for tracked in std::mem::take(&mut plan.tracked_runs) {
        if let Some((live_inp, eval)) = live_evals.get(tracked.run_id.as_str()) {
            if eval.drive_state == ThreadDriveState::Done {
                newly_terminal_count = newly_terminal_count.saturating_add(1);
                continue;
            }
            let mut updated = TrackedRunDrive {
                run_id: live_inp.run_id.clone(),
                identifier: live_inp.identifier.clone(),
                target_id: live_inp.target_id.clone(),
                stage: live_inp.stage.clone(),
                drive_state: eval.drive_state,
                reason: eval.reason.clone(),
                updated_at: live_inp.updated_unix,
                pr_url: live_inp.pr_url.clone(),
                owner_brief: eval.owner_brief.clone(),
            };
            updated.sanitize_display_fields();
            refreshed_tracked.push(updated);
        } else {
            // Check whether this planned open run moved to terminal/cancelled in `runs`
            // (as opposed to never existing), so `drive_counts.done` stays exact.
            let is_terminal_in_db: i64 = sqlx::query_scalar(
                "SELECT EXISTS(
                    SELECT 1 FROM runs
                    WHERE id = ?
                      AND (cancel != 0 OR stage IN ('done', 'merged', 'closed', 'cancelled', 'superseded', 'abandoned'))
                 )",
            )
            .bind(&tracked.run_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
            if is_terminal_in_db != 0 {
                newly_terminal_count = newly_terminal_count.saturating_add(1);
            }
        }
    }

    if had_tracked {
        let mut counts = DriveStateCounts::default();
        for run in &refreshed_tracked {
            counts.inc(run.drive_state);
        }
        counts.done = terminal_runs_count.saturating_add(newly_terminal_count);
        plan.drive_counts = counts;
    } else {
        plan.drive_counts.done = plan.drive_counts.done.saturating_add(terminal_runs_count);
    }
    plan.tracked_runs = refreshed_tracked;
    Ok(())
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
    /// No sweep applied. Commit any first-observed binding even if the ledger disappeared.
    ThreadChanged,
    LedgerUnreadable(String),
}

pub async fn record_expediter_sweep(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    req: &RecordExpediterSweepRequest,
) -> std::result::Result<ExpediterSweepOutcome, OrderWriteError> {
    // Adopt the collection snapshot's legacy ID before the writer rereads the ledger.
    // A missing or substituted pointer must never turn into first-launch authority.
    // A pending attempt or established binding always takes precedence.
    if let Some(thread) = &req.observed_thread {
        if setting_raw_text(conn, LAUNCH_GUARD).await?.is_none() {
            store_guard(
                controller,
                conn,
                LaunchGuard::Bound(thread.agent_id.clone()),
            )
            .await?;
        }
    }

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
    if state.thread != req.observed_thread {
        // An error would roll back the binding. Leave the changed ledger untouched.
        return Ok(ExpediterSweepOutcome::ThreadChanged);
    }
    state.config = req.config.clone();

    // 2. Re-check `execution_hold` inside the sole-writer transaction using the
    // shared strict raw-text decoder (no TOCTOU, rejects duplicate JSON keys).
    let hold_active = execution_held(conn).await;

    let mut effective_plan = req.plan.clone();

    // 3. Revalidate ALL planned proposals and ALL tracked runs against live
    //    in-transaction SQLite evidence, policies, and exact fractional grace
    //    boundaries before applying cooldowns or persisting.
    revalidate_sweep_plan_in_tx(
        conn,
        &req.config,
        &req.target_policies,
        &mut effective_plan,
        req.terminal_runs_count,
        hold_active,
        req.now_nanos,
    )
    .await?;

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

/// Expected durable `settings["workstream_expediter"]` state before applying
/// a thread pointer update inside [`record_expediter_thread`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedExpediterLedger {
    /// First-use initialization when `settings["workstream_expediter"]` does not
    /// exist yet in SQLite. Refused if the row already exists.
    Absent,
    /// Existing `settings["workstream_expediter"]` row whose `thread` pointer
    /// matches `None` (sweep committed, no thread launched yet) or `Some(prior)`
    /// (in-place post or rotation). Refused if the row was deleted mid-flight or
    /// `thread` drifted concurrently.
    Existing(Option<ExpediterThreadState>),
}

/// Unvalidated inputs used to build [`RecordExpediterThreadRequest`].
#[derive(Debug)]
pub struct RecordExpediterThreadInput {
    pub config: ExpediterConfig,
    /// Expected durable ledger state that authorized this update. Checked
    /// atomically inside the sole-writer transaction so stale updates or
    /// mid-flight deletions can never recreate, clobber, or double-advance the
    /// ledger.
    pub expected_ledger: ExpectedExpediterLedger,
    pub thread: ExpediterThreadState,
}

/// Validated, non-`Clone` token consumed by [`record_expediter_thread`].
///
/// Direct struct construction fails to compile:
///
/// ```compile_fail
/// use order_up_core::expediter::{ExpediterConfig, ExpediterThreadState};
/// use order_up_db::{ExpectedExpediterLedger, RecordExpediterThreadRequest};
///
/// fn bypass(thread: ExpediterThreadState) {
///     let _ = RecordExpediterThreadRequest {
///         launch_attempt: None,
///         config: ExpediterConfig::default(),
///         expected_ledger: ExpectedExpediterLedger::Absent,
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
    launch_attempt: Option<uuid::Uuid>,
    config: ExpediterConfig,
    expected_ledger: ExpectedExpediterLedger,
    thread: ExpediterThreadState,
}

impl RecordExpediterThreadRequest {
    pub fn try_new(input: RecordExpediterThreadInput) -> Result<Self> {
        input.config.validate()?;
        input.thread.validate()?;
        match &input.expected_ledger {
            ExpectedExpediterLedger::Absent | ExpectedExpediterLedger::Existing(None) => {
                if input.thread.rotations != 0
                    || input.thread.turn_count != 1
                    || input.thread.last_rotated_at.is_some()
                    || input.thread.last_posted_at != input.thread.created_at
                {
                    return Err(OrderUpError::InvalidData(
                        "initial expediter thread must start at turn 1 with 0 rotations and last_posted_at == created_at"
                            .to_owned(),
                    ));
                }
            }
            ExpectedExpediterLedger::Existing(Some(prior)) => {
                prior.validate()?;
                let next_uuid = uuid::Uuid::parse_str(&input.thread.agent_id).map_err(|_| {
                    OrderUpError::InvalidData(
                        "expediter thread requires canonical UUID `agent_id`".to_owned(),
                    )
                })?;
                let prior_uuid = uuid::Uuid::parse_str(&prior.agent_id).map_err(|_| {
                    OrderUpError::InvalidData(
                        "prior expediter thread requires canonical UUID `agent_id`".to_owned(),
                    )
                })?;
                if next_uuid == prior_uuid {
                    let expected_turn = prior.turn_count.checked_add(1).ok_or_else(|| {
                        OrderUpError::InvalidData(
                            "expediter thread turn_count saturated; rotation required".to_owned(),
                        )
                    })?;
                    if input.thread.rotations != prior.rotations
                        || input.thread.created_at != prior.created_at
                        || input.thread.last_rotated_at != prior.last_rotated_at
                        || input.thread.turn_count != expected_turn
                        || input.thread.last_posted_at < prior.last_posted_at
                    {
                        return Err(OrderUpError::InvalidData(
                            "in-place expediter thread update must advance turn_count by 1 with monotonic last_posted_at"
                                .to_owned(),
                        ));
                    }
                } else {
                    let expected_rotations = prior.rotations.checked_add(1).ok_or_else(|| {
                        OrderUpError::InvalidData(
                            "expediter thread rotations counter saturated".to_owned(),
                        )
                    })?;
                    if input.thread.rotations != expected_rotations
                        || input.thread.turn_count != 1
                        || input.thread.created_at < prior.last_posted_at
                        || input.thread.last_posted_at != input.thread.created_at
                        || input.thread.last_rotated_at != Some(input.thread.created_at)
                    {
                        return Err(OrderUpError::InvalidData(
                            "rotated expediter thread must advance rotations by 1, reset turn_count to 1, and preserve monotonic timestamps"
                                .to_owned(),
                        ));
                    }
                }
            }
        }
        Ok(Self {
            config: input.config,
            launch_attempt: None,
            expected_ledger: input.expected_ledger,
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
    let mut state = match (&req.expected_ledger, raw_text.as_deref()) {
        (ExpectedExpediterLedger::Absent, None) => {
            ExpediterState::try_parse_str(None, Some(&req.config)).map_err(|_| {
                OrderUpError::InvalidData(
                    order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE.to_owned(),
                )
            })?
        }
        (ExpectedExpediterLedger::Absent, Some(raw)) => {
            let _ = ExpediterState::try_parse_str(Some(raw), Some(&req.config)).map_err(|_| {
                OrderUpError::InvalidData(
                    order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE.to_owned(),
                )
            })?;
            return Err(OrderUpError::InvalidData(
                "expediter thread ledger already exists; refusing first-use initialization"
                    .to_owned(),
            )
            .into());
        }
        (ExpectedExpediterLedger::Existing(_), None) => {
            return Err(OrderUpError::InvalidData(
                "expediter thread ledger missing; refusing to recreate deleted ledger".to_owned(),
            )
            .into());
        }
        (ExpectedExpediterLedger::Existing(expected_prior), Some(raw)) => {
            let parsed =
                ExpediterState::try_parse_str(Some(raw), Some(&req.config)).map_err(|_| {
                    OrderUpError::InvalidData(
                        order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE.to_owned(),
                    )
                })?;
            if parsed.thread != *expected_prior {
                return Err(OrderUpError::InvalidData(
                    "expediter thread ledger changed concurrently; refusing stale thread update"
                        .to_owned(),
                )
                .into());
            }
            parsed
        }
    };
    // The pointer and guard advance in the same transaction. An unrelated or stale
    // completion cannot consume another attempt, even if the ledger still says null.
    match (req.launch_attempt, launch_guard(conn).await?) {
        (Some(attempt), Some(LaunchGuard::Pending(id))) if attempt.to_string() == id => {
            store_guard(
                controller,
                conn,
                LaunchGuard::Bound(req.thread.agent_id.clone()),
            )
            .await?;
        }
        (None, Some(LaunchGuard::Bound(id))) if id == req.thread.agent_id => {}
        (None, None) => {}
        _ => return Err(OrderUpError::InvalidData("Expediter launch guard changed".into()).into()),
    }
    state.thread = Some(req.thread.clone());
    let encoded = serde_json::to_value(&state)
        .map_err(|e| OrderUpError::InvalidData(format!("encode workstream_expediter: {e}")))?;
    controller
        .set_setting(conn, WORKSTREAM_EXPEDITER_SETTING_KEY, &encoded)
        .await?;
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OrderUpWriteDb;

    #[tokio::test]
    async fn expediter_dispatch_refuses_duplicate_and_malformed_raw_holds() {
        use crate::{store::OrderUpReadStore, write_store::OrderUpWriteStore};
        use sqlx::Connection;
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        sqlx::query("CREATE TABLE settings(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            .execute(&mut conn)
            .await
            .unwrap();
        let controller =
            ControllerStore::new(OrderUpReadStore, OrderUpWriteStore::new(OrderUpReadStore));
        let state = ExpediterState {
            last_sweep_at: Some(100),
            ..Default::default()
        };
        controller
            .set_setting(
                &mut conn,
                WORKSTREAM_EXPEDITER_SETTING_KEY,
                &serde_json::json!(state),
            )
            .await
            .unwrap();
        for raw in [
            r#"{"enabled":true,"enabled":false}"#,
            r#"{"enabled":false,"extra":{"a":1,"a":2}}"#,
            r#"{"enabled":"false"}"#,
            "{}",
            "null",
            "{",
            "[]",
        ] {
            sqlx::query("INSERT OR REPLACE INTO settings VALUES ('execution_hold', ?)")
                .bind(raw)
                .execute(&mut conn)
                .await
                .unwrap();
            assert!(execution_held(&mut conn).await);
            assert!(matches!(
                prepare_expediter_dispatch(&controller, &mut conn, &state)
                    .await
                    .unwrap(),
                ExpediterDispatch::Defer
            ));
            assert_eq!(launch_guard(&mut conn).await.unwrap(), None);
        }
        controller
            .set_setting(
                &mut conn,
                EXECUTION_HOLD.as_str(),
                &serde_json::json!({"enabled":false}),
            )
            .await
            .unwrap();
        let ExpediterDispatch::Launch(reservation) =
            prepare_expediter_dispatch(&controller, &mut conn, &state)
                .await
                .unwrap()
        else {
            panic!("valid explicit clear should allow one launch");
        };
        assert_eq!(
            launch_guard(&mut conn).await.unwrap(),
            Some(LaunchGuard::Pending(reservation.attempt().to_string()))
        );
        assert!(matches!(
            prepare_expediter_dispatch(&controller, &mut conn, &state)
                .await
                .unwrap(),
            ExpediterDispatch::Defer
        ));
        let different = LaunchGuard::Pending(uuid::Uuid::new_v4().to_string());
        store_guard(&controller, &mut conn, different)
            .await
            .unwrap();
        let stale = reservation.confirm(uuid::Uuid::new_v4()).unwrap();
        assert!(record_expediter_thread(&controller, &mut conn, &stale)
            .await
            .is_err());
        assert!(matches!(
            launch_guard(&mut conn).await.unwrap(),
            Some(LaunchGuard::Pending(_))
        ));
    }

    fn sample_thread(
        agent_id: uuid::Uuid,
        created_at: i64,
        turn_count: u32,
        rotations: u32,
        last_rotated_at: Option<i64>,
    ) -> ExpediterThreadState {
        ExpediterThreadState {
            agent_id: agent_id.to_string(),
            created_at,
            turn_count,
            last_posted_at: created_at,
            rotations,
            last_rotated_at,
        }
    }

    #[test]
    fn record_expediter_thread_request_enforces_single_step_transitions() {
        let cfg = ExpediterConfig::default();
        let id1 = uuid::Uuid::new_v4();
        let id2 = uuid::Uuid::new_v4();

        // Initial launch must start at turn 1, rotations 0, last_rotated_at None,
        // and last_posted_at == created_at.
        let init = sample_thread(id1, 10_000, 1, 0, None);
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Absent,
                thread: init.clone(),
            })
            .is_ok()
        );
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(None),
                thread: init.clone(),
            })
            .is_ok()
        );
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(None),
                thread: sample_thread(id1, 10_000, 1, 1, Some(10_000)),
            })
            .is_err()
        );
        let mut init_bad_post_ts = init.clone();
        init_bad_post_ts.last_posted_at = 10_010;
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(None),
                thread: init_bad_post_ts,
            })
            .is_err()
        );

        // In-place post advances turn_count by 1 with monotonic last_posted_at.
        let mut posted = init.clone();
        posted.turn_count = 2;
        posted.last_posted_at = 10_060;
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(init.clone())),
                thread: posted.clone(),
            })
            .is_ok()
        );

        // In-place timestamp regression (`10_060 -> 10_000`) is rejected.
        let mut regressed_post = posted.clone();
        regressed_post.turn_count = 3;
        regressed_post.last_posted_at = 10_000;
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(posted.clone())),
                thread: regressed_post,
            })
            .is_err()
        );

        // Isolated UUID equivalence test: every non-UUID replacement field is valid
        // (`created_at == last_posted_at == last_rotated_at == 10_060`, `turn_count == 1`,
        // `rotations == 1`), differing ONLY in hex case of `id1`.
        let mut same_id_rotated = sample_thread(id1, 10_060, 1, 1, Some(10_060));
        same_id_rotated.agent_id = id1.to_string().to_ascii_uppercase();
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(init)),
                thread: same_id_rotated,
            })
            .is_err()
        );

        // Replacement must change agent_id, advance rotations by 1, reset turn_count to 1,
        // preserve monotonic timestamps (`created_at >= prior.last_posted_at`), and set
        // `last_posted_at == created_at` and `last_rotated_at == Some(created_at)`.
        let rotated = sample_thread(id2, 20_000, 1, 1, Some(20_000));
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(posted.clone())),
                thread: rotated,
            })
            .is_ok()
        );

        // Replacement predating previous thread's last_posted_at (`10_050 < 10_060`) is rejected.
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(posted.clone())),
                thread: sample_thread(id2, 10_050, 1, 1, Some(10_050)),
            })
            .is_err()
        );

        // Replacement with last_posted_at != created_at is rejected.
        let mut rot_bad_post_ts = sample_thread(id2, 20_000, 1, 1, Some(20_000));
        rot_bad_post_ts.last_posted_at = 20_010;
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(posted.clone())),
                thread: rot_bad_post_ts,
            })
            .is_err()
        );

        // Double-advancing rotations or leaving turn_count != 1 is rejected.
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(posted.clone())),
                thread: sample_thread(id2, 20_000, 1, 2, Some(20_000)),
            })
            .is_err()
        );
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(posted)),
                thread: sample_thread(id2, 20_000, 2, 1, Some(20_000)),
            })
            .is_err()
        );

        // Counter saturation: at `turn_count == u32::MAX`, in-place post is rejected
        // (no unchanged/saturated snapshot can pass), while replacement rotation succeeds.
        let max_turns = sample_thread(id1, 10_000, u32::MAX, 0, None);
        let mut same_max_turns = max_turns.clone();
        same_max_turns.last_posted_at = 10_060;
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(max_turns.clone())),
                thread: same_max_turns,
            })
            .is_err()
        );
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(max_turns)),
                thread: sample_thread(id2, 20_000, 1, 1, Some(20_000)),
            })
            .is_ok()
        );

        // At `rotations == u32::MAX`, further rotation is rejected by checked increment.
        let max_rotations = sample_thread(id1, 10_000, 40, u32::MAX, Some(10_000));
        assert!(
            RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg,
                expected_ledger: ExpectedExpediterLedger::Existing(Some(max_rotations)),
                thread: sample_thread(id2, 20_000, 1, u32::MAX, Some(20_000)),
            })
            .is_err()
        );
    }

    #[tokio::test]
    async fn record_expediter_thread_advances_ledger_once_and_refuses_stale_cas() {
        let dir = tempfile::TempDir::new().unwrap();
        let (db, writer) = OrderUpWriteDb::open(&dir.path().join("exp.sqlite3"), 16, None)
            .await
            .unwrap();
        let cfg = ExpediterConfig::default();
        let id1 = uuid::Uuid::new_v4();
        let id2 = uuid::Uuid::new_v4();
        let id3 = uuid::Uuid::new_v4();

        // 1. Existing(None) refuses when the settings row is absent (does not recreate a
        // deleted or missing ledger).
        let th1 = sample_thread(id1, 10_000, 1, 0, None);
        let missing_row_req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: cfg.clone(),
            expected_ledger: ExpectedExpediterLedger::Existing(None),
            thread: th1.clone(),
        })
        .unwrap();
        assert!(db.record_expediter_thread(missing_row_req).await.is_err());
        assert!(db
            .setting_value(WORKSTREAM_EXPEDITER_SETTING_KEY)
            .await
            .unwrap()
            .is_none());

        // 2. Explicit first-use Absent initialization succeeds once on an empty DB, then
        // refuses a duplicate Absent write once the row exists.
        let first_use_req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: cfg.clone(),
            expected_ledger: ExpectedExpediterLedger::Absent,
            thread: th1.clone(),
        })
        .unwrap();
        let st1 = db.record_expediter_thread(first_use_req).await.unwrap();
        assert_eq!(st1.thread.as_ref(), Some(&th1));

        let dup_absent = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: cfg.clone(),
            expected_ledger: ExpectedExpediterLedger::Absent,
            thread: sample_thread(id2, 10_050, 1, 0, None),
        })
        .unwrap();
        assert!(db.record_expediter_thread(dup_absent).await.is_err());

        // 3. Rotation from th1 -> th2 succeeds once and increments rotations 0 -> 1.
        let th2 = sample_thread(id2, 20_000, 1, 1, Some(20_000));
        let rot1 = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: cfg.clone(),
            expected_ledger: ExpectedExpediterLedger::Existing(Some(th1.clone())),
            thread: th2.clone(),
        })
        .unwrap();
        let st2 = db.record_expediter_thread(rot1).await.unwrap();
        assert_eq!(st2.thread.as_ref(), Some(&th2));

        // 4. Stale concurrent rotation built against th1 is refused without overwriting th2
        // or double-advancing the ledger.
        let stale_rot = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: cfg.clone(),
            expected_ledger: ExpectedExpediterLedger::Existing(Some(th1)),
            thread: sample_thread(id3, 20_010, 1, 1, Some(20_010)),
        })
        .unwrap();
        assert!(db.record_expediter_thread(stale_rot).await.is_err());

        let persisted = db
            .setting_value(WORKSTREAM_EXPEDITER_SETTING_KEY)
            .await
            .unwrap()
            .unwrap();
        let decoded = ExpediterState::try_parse(Some(&persisted), None).unwrap();
        assert_eq!(decoded.thread, Some(th2.clone()));

        // 5. Deleting the ledger mid-flight causes Existing(Some(th2)) to fail closed
        // without recreating a blank ledger.
        db.delete_setting(WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned())
            .await
            .unwrap();
        let after_del = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: cfg.clone(),
            expected_ledger: ExpectedExpediterLedger::Existing(Some(th2)),
            thread: sample_thread(id3, 30_000, 1, 2, Some(30_000)),
        })
        .unwrap();
        assert!(db.record_expediter_thread(after_del).await.is_err());
        assert!(db
            .setting_value(WORKSTREAM_EXPEDITER_SETTING_KEY)
            .await
            .unwrap()
            .is_none());

        // 6. Existing(None) succeeds once when a committed sweep ledger exists with
        // `thread: None`, then refuses a duplicate Existing(None) write.
        let sweep_only = ExpediterState {
            config: cfg.clone(),
            last_sweep_at: Some(29_900),
            ..ExpediterState::default()
        };
        db.set_setting(
            WORKSTREAM_EXPEDITER_SETTING_KEY.to_owned(),
            serde_json::to_value(&sweep_only).unwrap(),
        )
        .await
        .unwrap();
        let th_init_existing = sample_thread(id3, 30_000, 1, 0, None);
        let init_existing_req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: cfg.clone(),
            expected_ledger: ExpectedExpediterLedger::Existing(None),
            thread: th_init_existing.clone(),
        })
        .unwrap();
        let st_existing = db.record_expediter_thread(init_existing_req).await.unwrap();
        assert_eq!(st_existing.last_sweep_at, Some(29_900));
        assert_eq!(st_existing.thread.as_ref(), Some(&th_init_existing));

        let dup_existing_none = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: cfg,
            expected_ledger: ExpectedExpediterLedger::Existing(None),
            thread: sample_thread(id1, 30_050, 1, 0, None),
        })
        .unwrap();
        assert!(db.record_expediter_thread(dup_existing_none).await.is_err());

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }
}
