//! SQLite persistence and fast read-model queries for persisted eval/benchmark runs,
//! unified per-model performance metrics, bounded recent runs, and fast schedule snapshots (`LAB-143`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Context};
use order_up_core::evals::{
    AdvisorCheckpointCount, AdvisorPerformanceSummary, EvalKind, EvalRunDetail, EvalRunRecord,
    EvalRunStatus, EvalRunSummary, EvalTrialRecord, FastRunSummary, FastRunsResponse,
    ModelBenchmarkScore, ModelPerformanceRow, ModelReviewEvalScore, RecordEvalRunRequest,
    ScheduleSnapshotResponse, SkillConsolidateSummary, SYNTHETIC_BASIS,
};
use order_up_core::{format_utc_seconds, OrderUpError, Result};
use serde_json::{json, Value};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Connection, Row, SqliteConnection};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::controller_store::ACTIVE_STAGES;

const MAX_TITLE_CHARS: usize = 240;
const MAX_SUITE_CHARS: usize = 128;
const MAX_ERROR_CHARS: usize = 1_000;
const MAX_JSON_BYTES: usize = 256 * 1024;

/// Columns shared by the current and pre-0018 evaluation schemas.
const EVAL_RUN_COLUMNS: &str = "id, kind, suite_slug, title, status, trigger_source,
    baseline_provider, baseline_model, challenger_provider, challenger_model,
    target_id, repository, repeats, total_trials, passed_trials, failed_trials,
    error_trials, false_holds, defects_passed, blocker_misses,
    total_elapsed_ms, total_tokens, summary_json, error_message,
    created_at, finished_at";

/// Stages indicating a run's candidate code passed verification.
const VERIFIED_STAGES: &[&str] = &[
    "review_queued",
    "reviewing",
    "ready",
    "publish_queued",
    "publishing",
    "publication_retry",
    "publication_attention",
    "pr_open",
    "merged",
    "done",
];

/// Terminal failure/stopped stages for live coding pass-rate accounting.
const FAILED_CODING_STAGES: &[&str] = &["failed", "needs_you", "interrupted"];

fn db_err(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

fn clip_str(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_owned()
    } else {
        trimmed.chars().take(max_chars).collect()
    }
}

fn sanitize_json_text(value: &Value) -> Result<String> {
    let encoded = serde_json::to_string(value)
        .map_err(|e| OrderUpError::InvalidInput(format!("invalid JSON payload: {e}")))?;
    if encoded.len() > MAX_JSON_BYTES {
        return Err(OrderUpError::InvalidInput(format!(
            "eval JSON payload exceeds {} byte limit",
            MAX_JSON_BYTES
        )));
    }
    Ok(encoded)
}

fn is_active_stage(stage: &str) -> bool {
    ACTIVE_STAGES.contains(&stage)
}

fn is_verified_stage(stage: &str) -> bool {
    VERIFIED_STAGES.contains(&stage)
}

fn is_failed_coding_stage(stage: &str) -> bool {
    FAILED_CODING_STAGES.contains(&stage)
}

/// Checks whether migration `0010_compatible_eval_runs` has been applied.
pub async fn has_eval_runs_table(conn: &mut SqliteConnection) -> Result<bool> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'eval_runs')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)
}

async fn has_work_lessons_table(conn: &mut SqliteConnection) -> Result<bool> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'work_lessons')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)
}

// Read-only servers also open older databases, without applying migrations.
async fn has_suite_identity(conn: &mut SqliteConnection) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT COUNT(*) = 2 FROM pragma_table_info('eval_runs')
         WHERE name IN ('suite_version', 'suite_hash')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)
}

fn eval_select(has_identity: bool) -> sqlx::QueryBuilder<sqlx::Sqlite> {
    sqlx::QueryBuilder::new(if has_identity {
        "SELECT r.suite_version, r.suite_hash, "
    } else {
        "SELECT NULL AS suite_version, NULL AS suite_hash, "
    })
}

fn run_select(has_identity: bool) -> sqlx::QueryBuilder<sqlx::Sqlite> {
    let mut query = eval_select(has_identity);
    query.push(EVAL_RUN_COLUMNS).push(" FROM eval_runs r");
    query
}

fn eval_run_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<EvalRunRecord> {
    let kind_raw: String = r.try_get("kind").map_err(db_err)?;
    let kind = EvalKind::parse(&kind_raw)
        .ok_or_else(|| OrderUpError::InvalidData(format!("unknown eval_runs.kind `{kind_raw}`")))?;
    let status_raw: String = r.try_get("status").map_err(db_err)?;
    let status = EvalRunStatus::parse(&status_raw).ok_or_else(|| {
        OrderUpError::InvalidData(format!("unknown eval_runs.status `{status_raw}`"))
    })?;
    let summary_str: String = r.try_get("summary_json").map_err(db_err)?;
    let summary_json = serde_json::from_str(&summary_str).unwrap_or_else(|_| json!({}));
    Ok(EvalRunRecord {
        id: r.try_get("id").map_err(db_err)?,
        kind,
        suite_slug: r.try_get("suite_slug").map_err(db_err)?,
        suite_version: r.try_get("suite_version").map_err(db_err)?,
        suite_hash: r.try_get("suite_hash").map_err(db_err)?,
        title: r.try_get("title").map_err(db_err)?,
        status,
        trigger_source: r.try_get("trigger_source").map_err(db_err)?,
        baseline_provider: r.try_get("baseline_provider").map_err(db_err)?,
        baseline_model: r.try_get("baseline_model").map_err(db_err)?,
        challenger_provider: r.try_get("challenger_provider").map_err(db_err)?,
        challenger_model: r.try_get("challenger_model").map_err(db_err)?,
        target_id: r.try_get("target_id").map_err(db_err)?,
        repository: r.try_get("repository").map_err(db_err)?,
        repeats: r.try_get("repeats").map_err(db_err)?,
        total_trials: r.try_get("total_trials").map_err(db_err)?,
        passed_trials: r.try_get("passed_trials").map_err(db_err)?,
        failed_trials: r.try_get("failed_trials").map_err(db_err)?,
        error_trials: r.try_get("error_trials").map_err(db_err)?,
        false_holds: r.try_get("false_holds").map_err(db_err)?,
        defects_passed: r.try_get("defects_passed").map_err(db_err)?,
        blocker_misses: r.try_get("blocker_misses").map_err(db_err)?,
        total_elapsed_ms: r.try_get("total_elapsed_ms").map_err(db_err)?,
        total_tokens: r.try_get("total_tokens").map_err(db_err)?,
        summary_json,
        error_message: r.try_get("error_message").map_err(db_err)?,
        created_at: r.try_get("created_at").map_err(db_err)?,
        finished_at: r.try_get("finished_at").map_err(db_err)?,
    })
}

fn eval_trial_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<EvalTrialRecord> {
    let detail_str: String = r.try_get("detail_json").map_err(db_err)?;
    let detail_json = serde_json::from_str(&detail_str).unwrap_or_else(|_| json!({}));
    let passed_i: i64 = r.try_get("passed").map_err(db_err)?;
    let false_hold_i: i64 = r.try_get("false_hold").map_err(db_err)?;
    let defect_passed_i: i64 = r.try_get("defect_passed").map_err(db_err)?;
    let loc_missed_i: Option<i64> = r.try_get("expected_location_missed").map_err(db_err)?;
    let advisor_rescued_i: i64 = r.try_get("advisor_rescued").map_err(db_err)?;
    Ok(EvalTrialRecord {
        id: r.try_get("id").map_err(db_err)?,
        eval_run_id: r.try_get("eval_run_id").map_err(db_err)?,
        case_id: r.try_get("case_id").map_err(db_err)?,
        profile_id: r.try_get("profile_id").map_err(db_err)?,
        provider: r.try_get("provider").map_err(db_err)?,
        model: r.try_get("model").map_err(db_err)?,
        topology: r.try_get("topology").map_err(db_err)?,
        repeat_index: r.try_get("repeat_index").map_err(db_err)?,
        outcome: r.try_get("outcome").map_err(db_err)?,
        passed: passed_i != 0,
        false_hold: false_hold_i != 0,
        defect_passed: defect_passed_i != 0,
        expected_location_missed: loc_missed_i.map(|v| v != 0),
        elapsed_ms: r.try_get("elapsed_ms").map_err(db_err)?,
        input_tokens: r.try_get("input_tokens").map_err(db_err)?,
        output_tokens: r.try_get("output_tokens").map_err(db_err)?,
        total_tokens: r.try_get("total_tokens").map_err(db_err)?,
        advisor_calls: r.try_get("advisor_calls").map_err(db_err)?,
        advisor_rescued: advisor_rescued_i != 0,
        detail_json,
        created_at: r.try_get("created_at").map_err(db_err)?,
    })
}

/// Computes aggregate counts across `eval_runs` (returns defaults on pre-migration DBs).
pub async fn summarize_eval_runs(conn: &mut SqliteConnection) -> Result<EvalRunSummary> {
    if !has_eval_runs_table(conn).await? {
        return Ok(EvalRunSummary::default());
    }
    let row = sqlx::query(
        "SELECT
            COUNT(*) AS total_runs,
            COALESCE(SUM(CASE WHEN kind = 'review_eval' THEN 1 ELSE 0 END), 0) AS review_eval_runs,
            COALESCE(SUM(CASE WHEN kind = 'benchmark' THEN 1 ELSE 0 END), 0) AS benchmark_runs,
            COALESCE(SUM(CASE WHEN status IN ('queued', 'running') THEN 1 ELSE 0 END), 0) AS running_runs,
            MAX(created_at) AS last_run_at
         FROM eval_runs",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(EvalRunSummary {
        total_runs: row.try_get("total_runs").map_err(db_err)?,
        review_eval_runs: row.try_get("review_eval_runs").map_err(db_err)?,
        benchmark_runs: row.try_get("benchmark_runs").map_err(db_err)?,
        running_runs: row.try_get("running_runs").map_err(db_err)?,
        last_run_at: row.try_get("last_run_at").map_err(db_err)?,
    })
}

/// Lists persisted evaluation runs ordered newest-first, alongside aggregate counts.
pub async fn list_eval_runs(
    conn: &mut SqliteConnection,
    kind: Option<EvalKind>,
    limit: i64,
) -> Result<(EvalRunSummary, Vec<EvalRunRecord>)> {
    if !has_eval_runs_table(conn).await? {
        return Ok((EvalRunSummary::default(), Vec::new()));
    }
    let summary = summarize_eval_runs(conn).await?;
    let mut query = run_select(has_suite_identity(conn).await?);
    if let Some(kind) = kind {
        query.push(" WHERE kind = ").push_bind(kind.as_str());
    }
    let rows = query
        .push(" ORDER BY created_at DESC, rowid DESC LIMIT ")
        .push_bind(limit.clamp(1, 200))
        .build()
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

    let mut runs = Vec::with_capacity(rows.len());
    for row in rows {
        runs.push(eval_run_from_row(&row)?);
    }
    Ok((summary, runs))
}

/// Fetches one persisted evaluation run together with all of its trial rows.
pub async fn eval_run_detail(
    conn: &mut SqliteConnection,
    id: &str,
) -> Result<Option<EvalRunDetail>> {
    if !has_eval_runs_table(conn).await? {
        return Ok(None);
    }
    let has_identity = has_suite_identity(conn).await?;
    let row = run_select(has_identity)
        .push(" WHERE id = ")
        .push_bind(id)
        .build()
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;

    let Some(row) = row else {
        return Ok(None);
    };
    let run = eval_run_from_row(&row)?;

    let trial_rows = sqlx::query(
        "SELECT id, eval_run_id, case_id, profile_id, provider, model, topology,
                repeat_index, outcome, passed, false_hold, defect_passed,
                expected_location_missed, elapsed_ms, input_tokens, output_tokens,
                total_tokens, advisor_calls, advisor_rescued, detail_json, created_at
         FROM eval_trials
         WHERE eval_run_id = ?
         ORDER BY repeat_index ASC, case_id ASC, profile_id ASC, id ASC",
    )
    .bind(id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut trials = Vec::with_capacity(trial_rows.len());
    for tr in trial_rows {
        trials.push(eval_trial_from_row(&tr)?);
    }
    Ok(Some(EvalRunDetail { run, trials }))
}

/// Inserts or updates an `eval_runs` record and replaces its `eval_trials` rows atomically
/// within the caller's active SQLite transaction.
pub async fn record_eval_run(
    conn: &mut SqliteConnection,
    req: &RecordEvalRunRequest,
    now: OffsetDateTime,
) -> Result<EvalRunRecord> {
    if !has_eval_runs_table(conn).await? {
        return Err(OrderUpError::InvalidData(
            "eval_runs table is missing; run `order-up migrate up --database <path>` first"
                .to_owned(),
        ));
    }

    let id = req
        .id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let suite_slug = clip_str(&req.suite_slug, MAX_SUITE_CHARS);
    if suite_slug.is_empty() {
        return Err(OrderUpError::InvalidInput(
            "eval suite_slug cannot be empty".to_owned(),
        ));
    }
    let title = clip_str(&req.title, MAX_TITLE_CHARS);
    if title.is_empty() {
        return Err(OrderUpError::InvalidInput(
            "eval title cannot be empty".to_owned(),
        ));
    }
    let trigger_source = {
        let s = clip_str(&req.trigger_source, 32);
        if s.is_empty() {
            "cli".to_owned()
        } else {
            s
        }
    };
    let created_at = req
        .created_at
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format_utc_seconds(now));
    let finished_at = req
        .finished_at
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let error_message = req
        .error_message
        .as_deref()
        .map(|s| clip_str(s, MAX_ERROR_CHARS))
        .filter(|s| !s.is_empty());
    let summary_text = sanitize_json_text(&req.summary_json)?;

    sqlx::query(
        "INSERT INTO eval_runs
         (id, kind, suite_slug, title, status, trigger_source,
          baseline_provider, baseline_model, challenger_provider, challenger_model,
          target_id, repository, repeats, total_trials, passed_trials, failed_trials,
          error_trials, false_holds, defects_passed, blocker_misses,
          total_elapsed_ms, total_tokens, summary_json, error_message,
          created_at, finished_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(id) DO UPDATE SET
            status = excluded.status,
            title = excluded.title,
            baseline_provider = excluded.baseline_provider,
            baseline_model = excluded.baseline_model,
            challenger_provider = excluded.challenger_provider,
            challenger_model = excluded.challenger_model,
            target_id = excluded.target_id,
            repository = excluded.repository,
            repeats = excluded.repeats,
            total_trials = excluded.total_trials,
            passed_trials = excluded.passed_trials,
            failed_trials = excluded.failed_trials,
            error_trials = excluded.error_trials,
            false_holds = excluded.false_holds,
            defects_passed = excluded.defects_passed,
            blocker_misses = excluded.blocker_misses,
            total_elapsed_ms = excluded.total_elapsed_ms,
            total_tokens = excluded.total_tokens,
            summary_json = excluded.summary_json,
            error_message = excluded.error_message,
            finished_at = excluded.finished_at",
    )
    .bind(&id)
    .bind(req.kind.as_str())
    .bind(&suite_slug)
    .bind(&title)
    .bind(req.status.as_str())
    .bind(&trigger_source)
    .bind(req.baseline_provider.as_deref())
    .bind(req.baseline_model.as_deref())
    .bind(req.challenger_provider.as_deref())
    .bind(req.challenger_model.as_deref())
    .bind(req.target_id.as_deref())
    .bind(req.repository.as_deref())
    .bind(req.repeats.max(1))
    .bind(req.total_trials.max(0))
    .bind(req.passed_trials.max(0))
    .bind(req.failed_trials.max(0))
    .bind(req.error_trials.max(0))
    .bind(req.false_holds.max(0))
    .bind(req.defects_passed.max(0))
    .bind(req.blocker_misses.max(0))
    .bind(req.total_elapsed_ms.max(0))
    .bind(req.total_tokens.max(0))
    .bind(&summary_text)
    .bind(error_message.as_deref())
    .bind(&created_at)
    .bind(finished_at.as_deref())
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    // The launch row records the suite identity; a later update without one keeps it.
    let has_identity = has_suite_identity(conn).await?;
    if has_identity {
        sqlx::query(
            "UPDATE eval_runs SET suite_version = COALESCE(?, suite_version),
                                  suite_hash = COALESCE(?, suite_hash)
             WHERE id = ?",
        )
        .bind(req.suite_version.as_deref().map(|s| clip_str(s, 64)))
        .bind(req.suite_hash.as_deref().map(|s| clip_str(s, 128)))
        .bind(&id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }

    if !req.trials.is_empty() {
        sqlx::query("DELETE FROM eval_trials WHERE eval_run_id = ?")
            .bind(&id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;

        for trial in &req.trials {
            let trial_id = trial
                .id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let detail_text = sanitize_json_text(&trial.detail_json)?;
            let trial_created = trial
                .created_at
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| created_at.clone());
            sqlx::query(
                "INSERT INTO eval_trials
                 (id, eval_run_id, case_id, profile_id, provider, model, topology,
                  repeat_index, outcome, passed, false_hold, defect_passed,
                  expected_location_missed, elapsed_ms, input_tokens, output_tokens,
                  total_tokens, advisor_calls, advisor_rescued, detail_json, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&trial_id)
            .bind(&id)
            .bind(clip_str(&trial.case_id, 128))
            .bind(clip_str(&trial.profile_id, 128))
            .bind(clip_str(&trial.provider, 128))
            .bind(clip_str(&trial.model, 200))
            .bind(trial.topology.as_deref().map(|s| clip_str(s, 64)))
            .bind(trial.repeat_index.max(1))
            .bind(clip_str(&trial.outcome, 64))
            .bind(i64::from(trial.passed))
            .bind(i64::from(trial.false_hold))
            .bind(i64::from(trial.defect_passed))
            .bind(trial.expected_location_missed.map(i64::from))
            .bind(trial.elapsed_ms.max(0))
            .bind(trial.input_tokens.max(0))
            .bind(trial.output_tokens.max(0))
            .bind(trial.total_tokens.max(0))
            .bind(trial.advisor_calls.max(0))
            .bind(i64::from(trial.advisor_rescued))
            .bind(&detail_text)
            .bind(&trial_created)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }
    }

    let stored = run_select(has_identity)
        .push(" WHERE id = ")
        .push_bind(&id)
        .build()
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
    eval_run_from_row(&stored)
}

/// Marks any orphaned `queued` or `running` eval runs as `cancelled` on controller startup.
pub async fn cancel_in_progress_eval_runs(
    conn: &mut SqliteConnection,
    reason: &str,
    now: OffsetDateTime,
) -> Result<u64> {
    if !has_eval_runs_table(conn).await? {
        return Ok(0);
    }
    let finished = format_utc_seconds(now);
    let msg = clip_str(reason, MAX_ERROR_CHARS);
    let res = sqlx::query(
        "UPDATE eval_runs
         SET status = 'cancelled',
             error_message = COALESCE(error_message, ?),
             finished_at = COALESCE(finished_at, ?)
         WHERE status IN ('queued', 'running')",
    )
    .bind(msg)
    .bind(finished)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected())
}

/// Persists an eval/benchmark run directly to a SQLite database file (used by standalone
/// `order-up review-eval` and `order-up benchmark run` CLI commands).
pub async fn persist_eval_run_to_sqlite_path(
    db_path: &Path,
    req: &RecordEvalRunRequest,
) -> anyhow::Result<EvalRunRecord> {
    if !db_path.is_file() {
        bail!(
            "SQLite database does not exist at {} (run `order-up migrate up --create --database {}` first)",
            db_path.display(),
            db_path.display()
        );
    }
    let opts = SqliteConnectOptions::new()
        .filename(db_path)
        .create_if_missing(false)
        .busy_timeout(Duration::from_secs(10))
        .foreign_keys(true);
    let mut conn = SqliteConnection::connect_with(&opts)
        .await
        .with_context(|| format!("opening SQLite database {}", db_path.display()))?;
    let mut tx = conn
        .begin()
        .await
        .context("starting SQLite eval persistence transaction")?;
    let record = record_eval_run(&mut tx, req, OffsetDateTime::now_utc())
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    tx.commit()
        .await
        .context("committing SQLite eval persistence transaction")?;
    Ok(record)
}

/// Live SQLite-derived model & advisor performance inputs combined with builder gate
/// telemetry by `order-up-server`'s `GET /api/v1/models/performance` handler.
#[derive(Debug, Clone, Default)]
pub struct DbModelPerformance {
    pub eval_summary: EvalRunSummary,
    pub advisor_summary: AdvisorPerformanceSummary,
    pub models: BTreeMap<(String, String), ModelPerformanceRow>,
}

fn ensure_model_row<'a>(
    map: &'a mut BTreeMap<String, BTreeMap<String, ModelPerformanceRow>>,
    provider: &str,
    model: &str,
) -> &'a mut ModelPerformanceRow {
    let p = provider.trim();
    let m = model.trim();
    if !map.contains_key(p) {
        map.insert(p.to_owned(), BTreeMap::new());
    }
    let inner = map.get_mut(p).expect("provider key inserted");
    if !inner.contains_key(m) {
        inner.insert(
            m.to_owned(),
            ModelPerformanceRow {
                provider: p.to_owned(),
                model: m.to_owned(),
                ..Default::default()
            },
        );
    }
    inner.get_mut(m).expect("model key inserted")
}

fn actor_pair_refs<'a>(
    provider: Option<&'a str>,
    model: Option<&'a str>,
) -> Option<(&'a str, &'a str)> {
    let provider = provider.map(str::trim).filter(|s| !s.is_empty())?;
    let model = model.map(str::trim).filter(|s| !s.is_empty())?;
    Some((provider, model))
}

fn extract_actor(detail: &Value, key: &str) -> Option<(String, String)> {
    let obj = detail.get(key)?;
    let provider = obj
        .get("provider")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    Some((provider.to_owned(), model.to_owned()))
}

fn pct(num: i64, den: i64) -> Option<f64> {
    if den <= 0 {
        None
    } else {
        Some(((num as f64 / den as f64) * 1000.0).round() / 10.0)
    }
}

/// Computes live coding, independent review, advisor rescue, recon, and latest persisted
/// eval/benchmark scores per `(provider, model)` in one read-only SQLite snapshot.
pub async fn model_performance_from_db(
    conn: &mut SqliteConnection,
    window_days: i64,
    now: OffsetDateTime,
) -> Result<DbModelPerformance> {
    let days = window_days.clamp(1, 365);
    let cutoff = format_utc_seconds(now - time::Duration::days(days));
    let eval_summary = summarize_eval_runs(conn).await?;

    let mut models: BTreeMap<String, BTreeMap<String, ModelPerformanceRow>> = BTreeMap::new();

    // 1. Live runs within window + their terminal/verified status.
    let run_rows = sqlx::query(
        "SELECT id, stage, updated
         FROM runs
         WHERE updated >= ?",
    )
    .bind(&cutoff)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut run_stages: BTreeMap<String, String> = BTreeMap::new();
    for r in run_rows {
        let id: String = r.try_get("id").map_err(db_err)?;
        let stage: String = r.try_get("stage").map_err(db_err)?;
        run_stages.insert(id, stage);
    }

    // 2. Coding sessions fallback + rounds in window.
    let mut coded_runs: BTreeMap<String, (String, String)> = BTreeMap::new();
    let cs_rows = sqlx::query(
        "SELECT cs.run_id, cs.provider, cs.model
         FROM coding_sessions cs
         INNER JOIN runs r ON r.id = cs.run_id
         WHERE r.updated >= ?
         ORDER BY cs.attempt ASC",
    )
    .bind(&cutoff)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for r in cs_rows {
        let run_id: String = r.try_get("run_id").map_err(db_err)?;
        let provider: String = r.try_get("provider").map_err(db_err)?;
        let model: String = r.try_get("model").map_err(db_err)?;
        if !provider.trim().is_empty() && !model.trim().is_empty() {
            coded_runs.insert(run_id, (provider, model));
        }
    }

    let round_rows = sqlx::query(
        "SELECT rd.run_id, rd.kind, rd.outcome, rd.reviewer_provider, r.stage, rd.detail
         FROM rounds rd
         INNER JOIN runs r ON r.id = rd.run_id
         WHERE r.updated >= ?
           AND rd.kind IN ('coder_assignment', 'review', 'second_review', 'advisor', 'recon', 'setup_retry', 'review_revision')
         ORDER BY rd.id ASC",
    )
    .bind(&cutoff)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut advisor_total: i64 = 0;
    let mut advisor_succeeded: i64 = 0;
    let mut advisor_errors: i64 = 0;
    let mut advisor_by_checkpoint: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    let mut advisor_consulted_runs: BTreeSet<String> = BTreeSet::new();
    let mut advisor_rescued_runs: BTreeSet<String> = BTreeSet::new();
    let mut advisor_model_consulted: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    let mut advisor_model_rescued: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();

    for r in round_rows {
        let run_id: &str = r.try_get("run_id").map_err(db_err)?;
        let kind: &str = r.try_get("kind").map_err(db_err)?;
        let outcome: Option<&str> = r.try_get("outcome").map_err(db_err)?;
        let rev_col: Option<&str> = r.try_get("reviewer_provider").map_err(db_err)?;
        let run_stage: &str = r.try_get("stage").map_err(db_err)?;
        let detail = r
            .try_get::<Option<&str>, _>("detail")
            .map_err(db_err)?
            .map(crate::autonomy::parse_round_detail_actors)
            .unwrap_or_default();

        match kind {
            "coder_assignment" => {
                let coder_provider = detail.coder.as_ref().and_then(|c| c.provider.as_deref());
                let coder_model = detail.coder.as_ref().and_then(|c| c.model.as_deref());
                if let Some((p, m)) = actor_pair_refs(coder_provider, coder_model) {
                    coded_runs.insert(run_id.to_owned(), (p.to_owned(), m.to_owned()));
                }
            }
            "review" | "second_review" => {
                let coder_provider = detail.coder.as_ref().and_then(|c| c.provider.as_deref());
                let coder_model = detail.coder.as_ref().and_then(|c| c.model.as_deref());
                if let Some((p, m)) = actor_pair_refs(coder_provider, coder_model) {
                    if !coded_runs.contains_key(run_id) {
                        coded_runs.insert(run_id.to_owned(), (p.to_owned(), m.to_owned()));
                    }
                }
                let rev_provider = detail.reviewer.as_ref().and_then(|a| a.provider.as_deref());
                let rev_model = detail.reviewer.as_ref().and_then(|a| a.model.as_deref());
                let reviewer_actor = actor_pair_refs(rev_provider, rev_model).or_else(|| {
                    rev_col
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|p| (p, "unknown"))
                });
                if let Some((provider, model)) = reviewer_actor {
                    let row = ensure_model_row(&mut models, provider, model);
                    match outcome {
                        Some("pass") => {
                            row.review_rounds += 1;
                            row.review_passed += 1;
                        }
                        Some(
                            "changes" | "escalate" | "hold" | "needs_owner" | "needs_you"
                            | "reject",
                        ) => {
                            row.review_rounds += 1;
                            row.review_held += 1;
                        }
                        Some(other) if !other.is_empty() && other != "in_progress" => {
                            row.review_rounds += 1;
                        }
                        _ => {}
                    }
                }
            }
            "advisor" => {
                let checkpoint: &str = detail.checkpoint.as_deref().unwrap_or("unspecified");
                let ok = matches!(outcome, Some("advised" | "ok"));
                let is_err = matches!(outcome, Some("error" | "failed"));
                if ok || is_err {
                    advisor_total += 1;
                    if !advisor_by_checkpoint.contains_key(checkpoint) {
                        advisor_by_checkpoint.insert(checkpoint.to_owned(), (0, 0));
                    }
                    let cp = advisor_by_checkpoint
                        .get_mut(checkpoint)
                        .expect("checkpoint key inserted");
                    cp.0 += 1;
                    if ok {
                        advisor_succeeded += 1;
                        cp.1 += 1;
                        if !advisor_consulted_runs.contains(run_id) {
                            advisor_consulted_runs.insert(run_id.to_owned());
                        }
                        if is_verified_stage(run_stage) && !advisor_rescued_runs.contains(run_id) {
                            advisor_rescued_runs.insert(run_id.to_owned());
                        }
                    } else {
                        advisor_errors += 1;
                    }
                }
                let adv_provider = detail.advisor.as_ref().and_then(|a| a.provider.as_deref());
                let adv_model = detail.advisor.as_ref().and_then(|a| a.model.as_deref());
                let advisor_actor = actor_pair_refs(adv_provider, adv_model).or_else(|| {
                    rev_col
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|p| (p, "unknown"))
                });
                if let Some((provider, model)) = advisor_actor {
                    let row = ensure_model_row(&mut models, provider, model);
                    if ok || is_err {
                        row.advisor_rounds += 1;
                    }
                    if ok {
                        row.advisor_succeeded += 1;
                        advisor_model_consulted
                            .entry((provider.to_owned(), model.to_owned()))
                            .or_default()
                            .insert(run_id.to_owned());
                        if is_verified_stage(run_stage) {
                            advisor_model_rescued
                                .entry((provider.to_owned(), model.to_owned()))
                                .or_default()
                                .insert(run_id.to_owned());
                        }
                    }
                }
            }
            "recon" => {
                let recon_provider = detail.recon.as_ref().and_then(|a| a.provider.as_deref());
                let recon_model = detail.recon.as_ref().and_then(|a| a.model.as_deref());
                let recon_actor = actor_pair_refs(recon_provider, recon_model).or_else(|| {
                    rev_col
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|p| (p, "unknown"))
                });
                if let Some((provider, model)) = recon_actor {
                    let row = ensure_model_row(&mut models, provider, model);
                    row.recon_rounds += 1;
                    if matches!(outcome, Some("ok" | "completed")) {
                        row.recon_succeeded += 1;
                    }
                }
            }
            _ => {}
        }
    }

    for (run_id, (provider, model)) in coded_runs {
        let row = ensure_model_row(&mut models, &provider, &model);
        row.coding_runs += 1;
        if let Some(stage) = run_stages.get(&run_id) {
            if is_verified_stage(stage) {
                row.coding_verified += 1;
            } else if is_failed_coding_stage(stage) {
                row.coding_failed += 1;
            }
        }
    }

    for (key, consulted) in &advisor_model_consulted {
        let rescued = advisor_model_rescued
            .get(key)
            .map(|s| s.len() as i64)
            .unwrap_or(0);
        if let Some(row) = models
            .get_mut(&key.0)
            .and_then(|inner| inner.get_mut(&key.1))
        {
            row.advisor_rescued_runs = rescued;
            row.advisor_rescue_rate_pct = pct(rescued, consulted.len() as i64);
        }
    }

    // 3. Latest persisted reviewer-eval and coding-benchmark scores per (provider, model).
    if has_eval_runs_table(conn).await? {
        let has_identity = has_suite_identity(conn).await?;
        // Reviewer eval trials grouped by (eval_run_id, profile_id, provider, model)
        // ordered newest-first so the first hit per (provider, model) is the latest run.
        let rev_eval_rows = eval_select(has_identity).push(
            "t.eval_run_id,
                r.created_at AS run_at,
                r.suite_slug,
                t.profile_id,
                t.provider,
                t.model,
                COUNT(*) AS trials,
                COALESCE(SUM(CASE WHEN t.expected_location_missed IS NULL AND t.outcome != 'error' THEN 1 ELSE 0 END), 0) AS clean_reviews,
                COALESCE(SUM(CASE WHEN t.expected_location_missed IS NOT NULL AND t.outcome != 'error' THEN 1 ELSE 0 END), 0) AS defect_reviews,
                COALESCE(SUM(t.false_hold), 0) AS false_holds,
                COALESCE(SUM(t.defect_passed), 0) AS defects_passed,
                COALESCE(SUM(CASE WHEN t.expected_location_missed = 1 THEN 1 ELSE 0 END), 0) AS location_misses,
                COALESCE(SUM(CASE WHEN t.outcome = 'error' THEN 1 ELSE 0 END), 0) AS errors,
                COALESCE(SUM(t.elapsed_ms), 0) AS sum_elapsed_ms
             FROM eval_trials t
             INNER JOIN eval_runs r ON r.id = t.eval_run_id
             WHERE r.kind = 'review_eval' AND r.status = 'completed'
             GROUP BY t.eval_run_id, t.profile_id, t.provider, t.model
             ORDER BY r.created_at DESC, r.rowid DESC"
        ).build()
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        for r in rev_eval_rows {
            let provider: &str = r.try_get("provider").map_err(db_err)?;
            let model: &str = r.try_get("model").map_err(db_err)?;
            let row = ensure_model_row(&mut models, provider, model);
            if row.latest_review_eval.is_some() {
                continue;
            }
            let trials: i64 = r.try_get("trials").map_err(db_err)?;
            let sum_elapsed_ms: i64 = r.try_get("sum_elapsed_ms").map_err(db_err)?;
            row.latest_review_eval = Some(ModelReviewEvalScore {
                eval_run_id: r.try_get("eval_run_id").map_err(db_err)?,
                at: r.try_get("run_at").map_err(db_err)?,
                role: r.try_get("profile_id").map_err(db_err)?,
                basis: SYNTHETIC_BASIS.to_owned(),
                suite_version: r.try_get("suite_version").map_err(db_err)?,
                suite_hash: r.try_get("suite_hash").map_err(db_err)?,
                trials,
                clean_reviews: r.try_get("clean_reviews").map_err(db_err)?,
                defect_reviews: r.try_get("defect_reviews").map_err(db_err)?,
                false_holds: r.try_get("false_holds").map_err(db_err)?,
                defects_passed: r.try_get("defects_passed").map_err(db_err)?,
                location_misses: r.try_get("location_misses").map_err(db_err)?,
                errors: r.try_get("errors").map_err(db_err)?,
                avg_elapsed_ms: if trials > 0 {
                    sum_elapsed_ms / trials
                } else {
                    0
                },
            });
        }

        // Coding benchmark trials grouped by (eval_run_id, profile_id, provider, model).
        let bench_rows = eval_select(has_identity)
            .push(
                "t.eval_run_id,
                r.created_at AS run_at,
                r.suite_slug,
                t.profile_id,
                t.provider,
                t.model,
                MAX(t.topology) AS topology,
                COUNT(*) AS trials,
                COALESCE(SUM(t.passed), 0) AS passed,
                COALESCE(SUM(t.elapsed_ms), 0) AS sum_elapsed_ms,
                COALESCE(SUM(t.total_tokens), 0) AS total_tokens,
                COALESCE(SUM(t.advisor_calls), 0) AS advisor_calls,
                COALESCE(SUM(t.advisor_rescued), 0) AS advisor_rescued
             FROM eval_trials t
             INNER JOIN eval_runs r ON r.id = t.eval_run_id
             WHERE r.kind = 'benchmark' AND r.status = 'completed'
             GROUP BY t.eval_run_id, t.profile_id, t.provider, t.model
             ORDER BY r.created_at DESC, r.rowid DESC",
            )
            .build()
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;

        for r in bench_rows {
            let provider: &str = r.try_get("provider").map_err(db_err)?;
            let model: &str = r.try_get("model").map_err(db_err)?;
            let suite_slug: String = r.try_get("suite_slug").map_err(db_err)?;
            let profile_id: String = r.try_get("profile_id").map_err(db_err)?;
            let row = ensure_model_row(&mut models, provider, model);
            if row.benchmark_profiles.iter().any(|existing| {
                existing.suite_slug == suite_slug && existing.profile_id == profile_id
            }) {
                continue;
            }
            let trials: i64 = r.try_get("trials").map_err(db_err)?;
            let passed: i64 = r.try_get("passed").map_err(db_err)?;
            let sum_elapsed_ms: i64 = r.try_get("sum_elapsed_ms").map_err(db_err)?;
            let score = ModelBenchmarkScore {
                eval_run_id: r.try_get("eval_run_id").map_err(db_err)?,
                at: r.try_get("run_at").map_err(db_err)?,
                suite_slug,
                basis: SYNTHETIC_BASIS.to_owned(),
                suite_version: r.try_get("suite_version").map_err(db_err)?,
                suite_hash: r.try_get("suite_hash").map_err(db_err)?,
                profile_id,
                topology: r.try_get("topology").map_err(db_err)?,
                trials,
                passed,
                pass_rate_pct: pct(passed, trials).unwrap_or(0.0),
                avg_elapsed_ms: if trials > 0 {
                    sum_elapsed_ms / trials
                } else {
                    0
                },
                total_tokens: r.try_get("total_tokens").map_err(db_err)?,
                advisor_calls: r.try_get("advisor_calls").map_err(db_err)?,
                advisor_rescued: r.try_get("advisor_rescued").map_err(db_err)?,
            };
            if row.latest_benchmark.is_none() {
                row.latest_benchmark = Some(score.clone());
            }
            row.benchmark_profiles.push(score);
        }
    }

    let mut flat_models: BTreeMap<(String, String), ModelPerformanceRow> = BTreeMap::new();
    for (provider, inner) in models {
        for (model, mut row) in inner {
            let coding_decided = row.coding_verified + row.coding_failed;
            row.coding_pass_rate_pct = pct(row.coding_verified, coding_decided);
            let review_decided = row.review_passed + row.review_held;
            row.review_pass_rate_pct = pct(row.review_passed, review_decided);
            flat_models.insert((provider.clone(), model), row);
        }
    }

    let consulted_runs = advisor_consulted_runs.len() as i64;
    let rescued_runs = advisor_rescued_runs.len() as i64;
    let advisor_summary = AdvisorPerformanceSummary {
        total_rounds: advisor_total,
        succeeded_rounds: advisor_succeeded,
        error_rounds: advisor_errors,
        consulted_runs,
        rescued_runs,
        rescue_rate_pct: pct(rescued_runs, consulted_runs),
        by_checkpoint: advisor_by_checkpoint
            .into_iter()
            .map(|(checkpoint, (total, succeeded))| AdvisorCheckpointCount {
                checkpoint,
                total,
                succeeded,
            })
            .collect(),
    };

    Ok(DbModelPerformance {
        eval_summary,
        advisor_summary,
        models: flat_models,
    })
}

/// Fast SQLite-only bounded list of active + recent runs with coder/reviewer/advisor
/// attribution and work-lesson counts (zero Lific or Paseo calls).
pub async fn recent_runs_fast(
    conn: &mut SqliteConnection,
    limit: i64,
    stage_filter: Option<&str>,
    now: OffsetDateTime,
    limits: order_up_core::config::Limits,
) -> Result<FastRunsResponse> {
    let clamped = limit.clamp(1, 200);
    let active_list = ACTIVE_STAGES
        .iter()
        .map(|s| format!("'{s}'"))
        .collect::<Vec<_>>()
        .join(", ");

    let counts_sql = format!(
        "SELECT
            COUNT(*) AS total_runs,
            COALESCE(SUM(CASE WHEN stage IN ({active_list}) THEN 1 ELSE 0 END), 0) AS active_runs
         FROM runs"
    );
    let count_row = sqlx::query(sqlx::AssertSqlSafe(counts_sql))
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
    let total_runs: i64 = count_row.try_get("total_runs").map_err(db_err)?;
    let active_runs: i64 = count_row.try_get("active_runs").map_err(db_err)?;

    let stage_clean = stage_filter.map(str::trim).filter(|s| !s.is_empty());
    let run_rows = if let Some(stage) = stage_clean {
        sqlx::query(
            "SELECT *
             FROM runs
             WHERE stage = ?
             ORDER BY updated DESC, rowid DESC
             LIMIT ?",
        )
        .bind(stage)
        .bind(clamped)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?
    } else {
        let query_sql = format!(
            "SELECT *
             FROM runs
             ORDER BY CASE WHEN stage IN ({active_list}) THEN 0 ELSE 1 END,
                      updated DESC, rowid DESC
             LIMIT ?"
        );
        sqlx::query(sqlx::AssertSqlSafe(query_sql))
            .bind(clamped)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
    };

    let mut run_ids: Vec<String> = Vec::with_capacity(run_rows.len());
    let mut out: Vec<FastRunSummary> = Vec::with_capacity(run_rows.len());
    let mut budgets = order_up_core::model::RetryBudgets {
        limits,
        ..Default::default()
    };
    let runs: Vec<_> = run_rows
        .iter()
        .map(crate::controller_store::try_run_from_row)
        .collect::<Result<Vec<_>>>()?;
    for run in &runs {
        let task_spec = &run.task_spec;
        let task_kind = task_spec
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|v| v.get("kind").and_then(Value::as_str).map(ToOwned::to_owned));
        run_ids.push(run.id.clone());
        out.push(FastRunSummary {
            can_retry: false,
            attempt_label: String::new(),
            fix_round: 0,
            id: run.id.clone(),
            issue_id: run.issue_id,
            identifier: run.identifier.clone(),
            title: run.title.clone(),
            target_id: run.target_id.clone(),
            active: is_active_stage(&run.stage),
            stage: run.stage.clone(),
            attempt: run.attempt,
            created: run.created.clone(),
            updated: run.updated.clone(),
            head: run.head.clone(),
            agent_id: run.agent_id.clone(),
            summary: Some(run.summary.clone()),
            pr_url: run.pr_url.clone(),
            order_id: run.order_id.clone(),
            task_kind,
            coder_provider: None,
            coder_model: None,
            reviewer_provider: None,
            reviewer_model: None,
            advisor_rounds: 0,
            recon_rounds: 0,
            lessons_count: 0,
        });
    }

    if !run_ids.is_empty() {
        let placeholders = vec!["?"; run_ids.len()].join(", ");

        // Coding sessions attribution for the returned runs only.
        let cs_sql = format!(
            "SELECT run_id, attempt, provider, model
             FROM coding_sessions
             WHERE run_id IN ({placeholders})
             ORDER BY attempt ASC"
        );
        let mut cs_q = sqlx::query(sqlx::AssertSqlSafe(cs_sql));
        for id in &run_ids {
            cs_q = cs_q.bind(id);
        }
        let mut coder_by_run: BTreeMap<String, (String, String)> = BTreeMap::new();
        for r in cs_q.fetch_all(&mut *conn).await.map_err(db_err)? {
            let run_id: String = r.try_get("run_id").map_err(db_err)?;
            let provider: String = r.try_get("provider").map_err(db_err)?;
            let model: String = r.try_get("model").map_err(db_err)?;
            if !provider.trim().is_empty() {
                coder_by_run.insert(run_id, (provider, model));
            }
        }

        // Round attribution (coder_assignment, review, advisor, recon) for the returned runs only.
        let rd_sql = format!(
            "SELECT run_id, kind, reviewer_provider, detail
             FROM rounds
             WHERE run_id IN ({placeholders})
               AND kind IN ('coder_assignment', 'review', 'second_review', 'advisor', 'recon', 'setup_retry', 'review_revision')
             ORDER BY id ASC"
        );
        let mut rd_q = sqlx::query(sqlx::AssertSqlSafe(rd_sql));
        for id in &run_ids {
            rd_q = rd_q.bind(id);
        }
        let mut reviewer_by_run: BTreeMap<String, (String, Option<String>)> = BTreeMap::new();
        let mut advisor_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut recon_counts: BTreeMap<String, i64> = BTreeMap::new();
        for r in rd_q.fetch_all(&mut *conn).await.map_err(db_err)? {
            let run_id: String = r.try_get("run_id").map_err(db_err)?;
            let kind: String = r.try_get("kind").map_err(db_err)?;
            let rev_col: Option<String> = r.try_get("reviewer_provider").map_err(db_err)?;
            let detail_str: Option<String> = r.try_get("detail").map_err(db_err)?;
            let detail = detail_str
                .as_deref()
                .and_then(|s| serde_json::from_str::<Value>(s).ok());
            match kind.as_str() {
                "setup_retry" => budgets.counts.entry(run_id).or_default().setup += 1,
                "review_revision" => budgets.counts.entry(run_id).or_default().revisions += 1,
                "coder_assignment" => {
                    if let Some((p, m)) = detail.as_ref().and_then(|d| extract_actor(d, "coder")) {
                        coder_by_run.insert(run_id, (p, m));
                    }
                }
                "review" | "second_review" => {
                    if let Some((p, m)) = detail.as_ref().and_then(|d| extract_actor(d, "reviewer"))
                    {
                        reviewer_by_run.insert(run_id, (p, Some(m)));
                    } else if let Some(p) = rev_col.filter(|s| !s.trim().is_empty()) {
                        reviewer_by_run.insert(run_id, (p, None));
                    }
                }
                "advisor" => {
                    *advisor_counts.entry(run_id).or_insert(0) += 1;
                }
                "recon" => {
                    *recon_counts.entry(run_id).or_insert(0) += 1;
                }
                _ => {}
            }
        }

        // Work lessons count per run (if migration 0007 is present).
        let mut lesson_counts: BTreeMap<String, i64> = BTreeMap::new();
        if has_work_lessons_table(conn).await? {
            let wl_sql = format!(
                "SELECT run_id, COUNT(*) AS cnt
                 FROM work_lessons
                 WHERE run_id IN ({placeholders})
                 GROUP BY run_id"
            );
            let mut wl_q = sqlx::query(sqlx::AssertSqlSafe(wl_sql));
            for id in &run_ids {
                wl_q = wl_q.bind(id);
            }
            for r in wl_q.fetch_all(&mut *conn).await.map_err(db_err)? {
                if let Some(run_id) = r.try_get::<Option<String>, _>("run_id").map_err(db_err)? {
                    let cnt: i64 = r.try_get("cnt").map_err(db_err)?;
                    lesson_counts.insert(run_id, cnt);
                }
            }
        }

        for (row, run) in out.iter_mut().zip(&runs) {
            row.can_retry = budgets.can_retry(run);
            row.attempt_label = budgets.label(run);
            row.fix_round = budgets.for_run(&run.id).revisions;
            if let Some((p, m)) = coder_by_run.get(&row.id) {
                row.coder_provider = Some(p.clone());
                if !m.is_empty() {
                    row.coder_model = Some(m.clone());
                }
            }
            if let Some((p, m)) = reviewer_by_run.get(&row.id) {
                row.reviewer_provider = Some(p.clone());
                row.reviewer_model = m.clone();
            }
            row.advisor_rounds = advisor_counts.get(&row.id).copied().unwrap_or(0);
            row.recon_rounds = recon_counts.get(&row.id).copied().unwrap_or(0);
            row.lessons_count = lesson_counts.get(&row.id).copied().unwrap_or(0);
        }
    }

    Ok(FastRunsResponse {
        observed_at: format_utc_seconds(now),
        total_runs,
        active_runs,
        runs: out,
    })
}

/// Canonical `builder_watcher.config` for a database with no persisted watcher row.
///
/// Mirrors `order_up_controller::builder_watcher::BuilderWatcherConfig::default()` field for
/// field (this crate cannot depend on the controller), and satisfies the plugin's
/// `builderWatcherState` schema in `plugin/shared/contracts.ts`.
fn default_builder_watcher_config() -> serde_json::Map<String, Value> {
    let mut config = serde_json::Map::new();
    config.insert("enabled".to_owned(), json!(false));
    config.insert("mode".to_owned(), json!("shadow"));
    config.insert("tripwire_interval_secs".to_owned(), json!(300));
    config.insert("audit_interval_secs".to_owned(), json!(14_400));
    config.insert("anomaly_cooldown_secs".to_owned(), json!(1_800));
    config.insert("provider".to_owned(), Value::Null);
    config.insert("model".to_owned(), Value::Null);
    config.insert("max_remediations_per_hour".to_owned(), json!(3));
    config.insert("max_issues_per_day".to_owned(), json!(4));
    config
}

/// Returns the persisted `builder_watcher` state with every missing (or null) canonical
/// config field filled from [`default_builder_watcher_config`], so fresh databases and rows
/// written before newer watcher fields existed both yield the complete contract.
fn builder_watcher_with_defaults(stored: Option<Value>) -> Value {
    let mut state = match stored {
        Some(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    };
    let mut config = match state.remove("config") {
        Some(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    };
    for (key, default) in default_builder_watcher_config() {
        if config.get(&key).is_none_or(Value::is_null) {
            config.insert(key, default);
        }
    }
    state.insert("config".to_owned(), Value::Object(config));
    for key in ["active_escalations", "recent_runs"] {
        if !state.get(key).is_some_and(Value::is_array) {
            state.insert(key.to_owned(), json!([]));
        }
    }
    Value::Object(state)
}

/// Fast SQLite-only snapshot of weekday triage schedule, builder watcher state,
/// `skill-consolidate` backlog/latest run, and controller heartbeat (zero Lific/Paseo calls).
pub async fn schedule_snapshot_fast(
    conn: &mut SqliteConnection,
    now: OffsetDateTime,
) -> Result<ScheduleSnapshotResponse> {
    let setting_rows = sqlx::query(
        "SELECT key, value
         FROM settings
         WHERE key IN ('schedule', 'builder_watcher', 'heartbeat', 'execution_hold', 'dreams_sweep_state', 'workstream_expediter')",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut settings: BTreeMap<String, Value> = BTreeMap::new();
    let mut expediter_raw: Option<String> = None;
    for r in setting_rows {
        let key: String = r.try_get("key").map_err(db_err)?;
        let raw: String = r.try_get("value").map_err(db_err)?;
        if key == order_up_core::expediter::WORKSTREAM_EXPEDITER_SETTING_KEY {
            expediter_raw = Some(raw);
            continue;
        }
        if let Ok(parsed) = serde_json::from_str::<Value>(&raw) {
            settings.insert(key, parsed);
        }
    }

    let now_unix = now.unix_timestamp() as f64;
    let hb = settings.get("heartbeat").and_then(Value::as_f64);
    let controller_live = hb.is_some_and(|t| now_unix - t < 90.0);
    let hold_enabled = settings
        .get("execution_hold")
        .and_then(|v| v.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let hold_reason = settings
        .get("execution_hold")
        .and_then(|v| v.get("reason"))
        .and_then(Value::as_str)
        .unwrap_or("The builder is reserved.");
    let health_message = if controller_live && hold_enabled {
        format!("Execution on hold: {hold_reason}")
    } else if controller_live {
        "order up is ready. Coding and verification have separate queues.".to_owned()
    } else {
        "The order up controller is offline. Queued tasks are retained.".to_owned()
    };

    let schedule = settings.remove("schedule").unwrap_or_else(|| {
        json!({
            "enabled": false,
            "hour": 9,
            "minute": 0,
            "last": null,
        })
    });
    let builder_watcher = builder_watcher_with_defaults(settings.remove("builder_watcher"));
    let expediter = expediter_raw.map(|raw| {
        let fixed_corrupt = || {
            json!({
                "corrupt": true,
                "error": order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE,
            })
        };
        match order_up_core::expediter::ExpediterState::try_parse_str(Some(&raw), None) {
            Ok(state) => serde_json::to_value(state.to_status_projection())
                .unwrap_or_else(|_| fixed_corrupt()),
            Err(_) => fixed_corrupt(),
        }
    });

    let mut skill_consolidate = SkillConsolidateSummary {
        batches: crate::dream_batches::summaries(conn, now).await?,
        ..Default::default()
    };
    let dreams_state = order_up_core::dreams::DreamsSweepState::from_setting(
        settings.remove(order_up_core::dreams::DREAMS_SWEEP_SETTING_KEY),
    );
    skill_consolidate.last_auto_checked_unix = dreams_state.last_checked_unix();
    skill_consolidate.scheduled_targets = dreams_state.targets.keys().cloned().collect();
    if has_work_lessons_table(conn).await? {
        let row = sqlx::query(
            "SELECT
                COALESCE(SUM(CASE WHEN consolidated_at IS NULL THEN 1 ELSE 0 END), 0) AS unconsolidated,
                COALESCE(SUM(CASE WHEN consolidated_at IS NULL AND repeat_violation = 1 THEN 1 ELSE 0 END), 0) AS repeats,
                COALESCE(SUM(CASE WHEN consolidated_at IS NULL AND deterministic_check_candidate = 1 THEN 1 ELSE 0 END), 0) AS det_candidates
             FROM work_lessons",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        skill_consolidate.unconsolidated_lessons = row.try_get("unconsolidated").map_err(db_err)?;
        skill_consolidate.repeat_violations = row.try_get("repeats").map_err(db_err)?;
        skill_consolidate.deterministic_candidates =
            row.try_get("det_candidates").map_err(db_err)?;
    }

    let latest_sc = sqlx::query(
        "SELECT id, stage, target_id, updated, pr_url
         FROM runs
         WHERE task_spec LIKE '%\"skill-consolidate\"%'
            OR identifier LIKE 'skill-consolidate%'
         ORDER BY updated DESC, rowid DESC
         LIMIT 1",
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if let Some(row) = latest_sc {
        skill_consolidate.latest_run_id = Some(row.try_get("id").map_err(db_err)?);
        skill_consolidate.latest_run_stage = Some(row.try_get("stage").map_err(db_err)?);
        skill_consolidate.latest_run_target = Some(row.try_get("target_id").map_err(db_err)?);
        skill_consolidate.latest_run_updated = Some(row.try_get("updated").map_err(db_err)?);
        skill_consolidate.latest_run_pr_url = row.try_get("pr_url").map_err(db_err)?;
    }

    Ok(ScheduleSnapshotResponse {
        observed_at: format_utc_seconds(now),
        read_only: true,
        controller_live,
        worker_ready: None,
        health_message,
        schedule,
        builder_watcher,
        skill_consolidate,
        expediter,
    })
}

#[cfg(test)]
mod builder_watcher_default_tests {
    use super::*;

    #[test]
    fn missing_row_yields_complete_canonical_config() {
        let state = builder_watcher_with_defaults(None);
        assert_eq!(
            state["config"],
            Value::Object(default_builder_watcher_config())
        );
        assert_eq!(state["active_escalations"], json!([]));
        assert_eq!(state["recent_runs"], json!([]));
    }

    #[test]
    fn partial_row_keeps_stored_values_and_fills_missing_fields() {
        let stored = json!({
            "config": {
                "enabled": true,
                "mode": "remediate",
                "tripwire_interval_secs": 600,
                "audit_interval_secs": 7200,
                "anomaly_cooldown_secs": null
            },
            "last_status": "clean",
            "recent_runs": [{ "run_id": "r1" }]
        });
        let state = builder_watcher_with_defaults(Some(stored));
        let config = &state["config"];
        assert_eq!(config["enabled"], true);
        assert_eq!(config["mode"], "remediate");
        assert_eq!(config["tripwire_interval_secs"], 600);
        assert_eq!(config["audit_interval_secs"], 7200);
        assert_eq!(config["anomaly_cooldown_secs"], 1_800);
        assert_eq!(config["max_remediations_per_hour"], 3);
        assert_eq!(config["max_issues_per_day"], 4);
        assert!(config["provider"].is_null());
        assert_eq!(state["last_status"], "clean");
        assert_eq!(state["recent_runs"][0]["run_id"], "r1");
        assert_eq!(state["active_escalations"], json!([]));
    }

    #[test]
    fn non_object_row_falls_back_to_defaults() {
        let state = builder_watcher_with_defaults(Some(json!("corrupt")));
        assert_eq!(
            state["config"],
            Value::Object(default_builder_watcher_config())
        );
    }
}
