//! SQLite persistence for Order Up's replayable agent harness (`LAB-173`):
//! - [`attempt_events`](RecordAttemptEventRequest): bounded, deduplicated structured
//!   event log per `(run_id, attempt)`.
//! - [`run_checkpoints`](RecordRunCheckpointRequest): multi-backend workspace and
//!   milestone snapshots (`local_patch`, `buzz_sandbox`, `remote_git_ref`,
//!   `metadata_only`) with deterministic verification state.
//! - [`verifier_stage_receipts`](RecordVerifierStageReceiptRequest): intra-run
//!   phase/stage replay cache keyed by `(run_id, head, tree, stage_hash, phase, stage_name)`.
//!
//! Every function degrades gracefully (no-op / empty result) on pre-0013 databases
//! so rolling upgrades remain forward- and backward-compatible.

use order_up_core::{format_utc_seconds, OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;
use uuid::Uuid;

/// Initial coding window, renewed on successful tool activity for hosted sessions.
pub const CODING_WINDOW_SECONDS: i64 = 45 * 60;

/// Maximum UTF-8 character length persisted in `attempt_events.summary`.
pub const MAX_EVENT_SUMMARY_CHARS: usize = 2048;
/// Maximum UTF-8 character length persisted in `attempt_events.target`.
pub const MAX_EVENT_TARGET_CHARS: usize = 512;
/// Maximum UTF-8 character length persisted in `attempt_events.source_event_id`.
pub const MAX_EVENT_SOURCE_ID_CHARS: usize = 256;
/// Maximum UTF-8 character length persisted in `run_checkpoints.diffstat`.
pub const MAX_CHECKPOINT_DIFFSTAT_CHARS: usize = 4096;

pub const ALLOWED_EVENT_SOURCES: &[&str] = &[
    "paseo_tool",
    "paseo_text",
    "buzz_thread",
    "lab_job",
    "verifier",
    "mcp_checkpoint",
    "sandbox",
    "controller",
];

pub const ALLOWED_EVENT_KINDS: &[&str] = &[
    "tool_call",
    "tool_result",
    "checkpoint",
    "stage_pass",
    "stage_fail",
    "error",
    "note",
];

pub const ALLOWED_CHECKPOINT_TRIGGERS: &[&str] = &[
    "periodic",
    "mcp",
    "coder_error",
    "coder_timeout",
    "sandbox_ended",
    "verify_fail",
    "review_revision",
];

pub const ALLOWED_CHECKPOINT_STORAGE_KINDS: &[&str] = &[
    "local_patch",
    "buzz_sandbox",
    "remote_git_ref",
    "metadata_only",
];

pub const ALLOWED_CHECKPOINT_VERIFICATION_STATUSES: &[&str] =
    &["pending", "valid", "invalidated", "quarantined"];

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

fn clamp_chars(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    trimmed.chars().take(max_chars).collect()
}

fn clamp_opt(raw: Option<&str>, max_chars: usize) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| clamp_chars(s, max_chars))
}

async fn has_table(conn: &mut SqliteConnection, name: &str) -> Result<bool> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
    )
    .bind(name)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(exists)
}

/// Input payload for appending one normalized event to `attempt_events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordAttemptEventRequest {
    pub ts: Option<String>,
    pub source: String,
    pub kind: String,
    pub tool_name: Option<String>,
    pub target: Option<String>,
    pub status: Option<String>,
    pub summary: String,
    pub digest: Option<String>,
    pub source_event_id: String,
}

/// Persisted row from `attempt_events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptEventRow {
    pub run_id: String,
    pub attempt: i64,
    pub seq: i64,
    pub ts: String,
    pub source: String,
    pub kind: String,
    pub tool_name: Option<String>,
    pub target: Option<String>,
    pub status: Option<String>,
    pub summary: String,
    pub digest: Option<String>,
    pub source_event_id: String,
}

/// Input payload for inserting one row into `run_checkpoints`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordRunCheckpointRequest {
    pub id: Option<String>,
    pub run_id: String,
    pub attempt: i64,
    pub created_at: Option<String>,
    pub trigger: String,
    pub storage_kind: String,
    pub base_sha: String,
    pub head_sha: Option<String>,
    pub tree_sha: Option<String>,
    pub patch_path: Option<String>,
    pub remote_branch: Option<String>,
    pub buzz_channel_id: Option<String>,
    pub buzz_thread_root: Option<String>,
    pub buzz_agent_pubkey: Option<String>,
    pub buzz_sandbox_name: Option<String>,
    pub buzz_checkpoint_key: Option<String>,
    pub buzz_checkpoint_src: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub profile_hash: String,
    pub stage_hash: Option<String>,
    pub fingerprint: String,
    pub changed_paths: Vec<String>,
    pub diffstat: Option<String>,
    pub progress_json: String,
    pub verification_status: String,
    pub invalidation_reason: Option<String>,
    pub verified_at: Option<String>,
}

/// Persisted row from `run_checkpoints`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunCheckpointRow {
    pub id: String,
    pub run_id: String,
    pub attempt: i64,
    pub seq: i64,
    pub created_at: String,
    pub trigger: String,
    pub storage_kind: String,
    pub base_sha: String,
    pub head_sha: Option<String>,
    pub tree_sha: Option<String>,
    pub patch_path: Option<String>,
    pub remote_branch: Option<String>,
    pub buzz_channel_id: Option<String>,
    pub buzz_thread_root: Option<String>,
    pub buzz_agent_pubkey: Option<String>,
    pub buzz_sandbox_name: Option<String>,
    pub buzz_checkpoint_key: Option<String>,
    pub buzz_checkpoint_src: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub profile_hash: String,
    pub stage_hash: Option<String>,
    pub fingerprint: String,
    pub changed_paths: Vec<String>,
    pub diffstat: Option<String>,
    pub progress_json: String,
    pub verification_status: String,
    pub invalidation_reason: Option<String>,
    pub verified_at: Option<String>,
}

/// Input payload for upserting one stage replay receipt in `verifier_stage_receipts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordVerifierStageReceiptRequest {
    pub run_id: String,
    pub head: String,
    pub tree: String,
    pub stage_hash: String,
    pub phase: String,
    pub stage_name: String,
    pub inputs_digest: String,
    pub outcome: String,
    pub duration_ms: Option<i64>,
    pub attempt: i64,
    /// Only present for an actual full verification, never a replay.
    #[serde(default)]
    pub execution_id: Option<String>,
    pub recorded_at: Option<String>,
}

/// Persisted row from `verifier_stage_receipts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifierStageReceiptRow {
    pub run_id: String,
    pub head: String,
    pub tree: String,
    pub stage_hash: String,
    pub phase: String,
    pub stage_name: String,
    pub inputs_digest: String,
    pub outcome: String,
    pub duration_ms: Option<i64>,
    pub attempt: i64,
    pub recorded_at: String,
}

/// Appends a batch of normalized events for `(run_id, attempt)` with monotonic
/// `seq` assignment and idempotent deduplication on `(run_id, attempt, source_event_id)`.
/// Returns the number of newly inserted rows (`0` on pre-0013 databases).
pub async fn append_attempt_events(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    events: &[RecordAttemptEventRequest],
    now: OffsetDateTime,
) -> Result<usize> {
    append_coder_events(conn, run_id, attempt, events, now, None).await
}

// Only a live hosted poll supplies an agent. Terminal snapshots and imports
// share the event log but must never keep the coding session alive.
pub(crate) async fn append_coder_events(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    events: &[RecordAttemptEventRequest],
    now: OffsetDateTime,
    live_agent: Option<&str>,
) -> Result<usize> {
    let run_id = run_id.trim();
    if run_id.is_empty() {
        return Err(OrderUpError::InvalidInput(
            "attempt_events.run_id must not be empty".to_owned(),
        ));
    }
    if attempt <= 0 {
        return Err(OrderUpError::InvalidInput(
            "attempt_events.attempt must be positive".to_owned(),
        ));
    }
    if events.is_empty() || !has_table(conn, "attempt_events").await? {
        return Ok(0);
    }

    let max_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) FROM attempt_events WHERE run_id = ? AND attempt = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    let mut next_seq = max_seq.saturating_add(1);
    let default_ts = format_utc_seconds(now);
    let mut inserted = 0usize;
    let mut latest_progress = None;

    for ev in events {
        if !ALLOWED_EVENT_SOURCES.contains(&ev.source.as_str()) {
            return Err(OrderUpError::InvalidInput(format!(
                "invalid attempt_events.source `{}`",
                ev.source
            )));
        }
        if !ALLOWED_EVENT_KINDS.contains(&ev.kind.as_str()) {
            return Err(OrderUpError::InvalidInput(format!(
                "invalid attempt_events.kind `{}`",
                ev.kind
            )));
        }
        let source_event_id = clamp_chars(&ev.source_event_id, MAX_EVENT_SOURCE_ID_CHARS);
        if source_event_id.is_empty() {
            return Err(OrderUpError::InvalidInput(
                "attempt_events.source_event_id must not be empty".to_owned(),
            ));
        }
        let ts = ev
            .ts
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| default_ts.clone());
        let tool_name = clamp_opt(ev.tool_name.as_deref(), 128);
        let target = clamp_opt(ev.target.as_deref(), MAX_EVENT_TARGET_CHARS);
        let status = clamp_opt(ev.status.as_deref(), 64);
        let summary = clamp_chars(&ev.summary, MAX_EVENT_SUMMARY_CHARS);
        let digest = clamp_opt(ev.digest.as_deref(), 128);

        // A long call may first arrive as running and later complete with the
        // same Paseo ID. Accept that transition once, keeping its original seq.
        let seq: Option<i64> = sqlx::query_scalar(
            "INSERT INTO attempt_events
             (run_id, attempt, seq, ts, source, kind, tool_name, target, status, summary, digest, source_event_id)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(run_id, attempt, source_event_id) DO UPDATE SET
                status = excluded.status, summary = excluded.summary, digest = excluded.digest, ts = excluded.ts
             WHERE ? AND attempt_events.source = 'paseo_tool' AND excluded.source = 'paseo_tool'
               AND attempt_events.kind = 'tool_call' AND excluded.kind = 'tool_call'
               AND attempt_events.status IN ('running', 'pending', 'in_progress')
               AND excluded.status IN ('ok', 'fail')
             RETURNING seq",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(next_seq)
        .bind(&ts)
        .bind(&ev.source)
        .bind(&ev.kind)
        .bind(tool_name)
        .bind(target)
        .bind(status)
        .bind(&summary)
        .bind(digest)
        .bind(&source_event_id)
        .bind(live_agent.is_some())
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;

        if seq == Some(next_seq) {
            next_seq = next_seq.saturating_add(1);
            inserted += 1;
        }
        if live_agent.is_some()
            && seq.is_some()
            && ev.source == "paseo_tool"
            && ev.kind == "tool_call"
            && ev.status.as_deref() == Some("ok")
        {
            // Never let a future timestamp buy more time than the writer clock allows.
            if let Ok(at) =
                OffsetDateTime::parse(&ts, &time::format_description::well_known::Rfc3339)
            {
                latest_progress = latest_progress.max(Some(at.min(now).unix_timestamp()));
            }
        }
    }

    if let (Some(agent), Some(progress)) = (live_agent, latest_progress) {
        sqlx::query(
            "UPDATE coding_sessions SET deadline = MAX(deadline, ?)
             WHERE run_id = ? AND attempt = ? AND agent_id = ? AND deadline > ?
               AND EXISTS (SELECT 1 FROM runs WHERE id = coding_sessions.run_id
                 AND attempt = coding_sessions.attempt AND stage = 'coding' AND cancel = 0)",
        )
        .bind((progress + CODING_WINDOW_SECONDS) as f64)
        .bind(run_id)
        .bind(attempt)
        .bind(agent)
        .bind(now.unix_timestamp() as f64)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }

    Ok(inserted)
}

/// Lists up to `limit` most-recent events for `run_id` (optionally filtered to one
/// `attempt`), returned in chronological `(attempt ASC, seq ASC)` order.
pub async fn list_attempt_events(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: Option<i64>,
    limit: i64,
) -> Result<Vec<AttemptEventRow>> {
    event_window(conn, run_id, attempt, limit, EventView::History).await
}

/// Exclude inspection notes before applying the limit. Otherwise a diagnostic
/// can displace the only checkpoint, report, or loop evidence in the window.
pub(crate) async fn list_worker_evidence_events(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: Option<i64>,
    limit: i64,
) -> Result<Vec<AttemptEventRow>> {
    event_window(conn, run_id, attempt, limit, EventView::WorkerEvidence).await
}

enum EventView {
    History,
    WorkerEvidence,
}

async fn event_window(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: Option<i64>,
    limit: i64,
    view: EventView,
) -> Result<Vec<AttemptEventRow>> {
    if !has_table(conn, "attempt_events").await? {
        return Ok(Vec::new());
    }
    let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
        "SELECT run_id, attempt, seq, ts, source, kind, tool_name, target, status, summary, digest, source_event_id
         FROM attempt_events WHERE run_id = ",
    );
    query.push_bind(run_id);
    if let Some(attempt) = attempt {
        query.push(" AND attempt = ").push_bind(attempt);
    }
    if matches!(view, EventView::WorkerEvidence) {
        query
            .push(" AND NOT (source = 'controller' AND tool_name IS ")
            .push_bind(order_up_core::expediter::EXPEDITER_STALL_INSPECT_TOOL_NAME)
            .push(")");
    }
    query
        .push(" ORDER BY attempt DESC, seq DESC LIMIT ")
        .push_bind(limit.clamp(1, 2000));
    let rows = query.build().fetch_all(&mut *conn).await.map_err(db_err)?;
    Ok(chronological_events(rows))
}

fn chronological_events(rows: Vec<sqlx::sqlite::SqliteRow>) -> Vec<AttemptEventRow> {
    let mut out: Vec<AttemptEventRow> = rows
        .into_iter()
        .map(|r| AttemptEventRow {
            run_id: r.get("run_id"),
            attempt: r.get("attempt"),
            seq: r.get("seq"),
            ts: r.get("ts"),
            source: r.get("source"),
            kind: r.get("kind"),
            tool_name: r.get("tool_name"),
            target: r.get("target"),
            status: r.get("status"),
            summary: r.get("summary"),
            digest: r.get("digest"),
            source_event_id: r.get("source_event_id"),
        })
        .collect();
    out.reverse();
    out
}

/// Returns the latest controller recovery checkpoint event (`kind = 'checkpoint'`,
/// `tool_name = 'recover'`) recorded for `(run_id, attempt)`, independent of how
/// many subsequent tool events occurred in the attempt (`OUOSS-40`).
pub async fn latest_attempt_recover_event(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
) -> Result<Option<AttemptEventRow>> {
    if !has_table(conn, "attempt_events").await? {
        return Ok(None);
    }
    let row = sqlx::query(
        "SELECT run_id, attempt, seq, ts, source, kind, tool_name, target, status, summary, digest, source_event_id
         FROM attempt_events
         WHERE run_id = ? AND attempt = ? AND source = 'controller' AND kind = 'checkpoint' AND tool_name = 'recover'
         ORDER BY seq DESC
         LIMIT 1",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(row.map(|r| AttemptEventRow {
        run_id: r.get("run_id"),
        attempt: r.get("attempt"),
        seq: r.get("seq"),
        ts: r.get("ts"),
        source: r.get("source"),
        kind: r.get("kind"),
        tool_name: r.get("tool_name"),
        target: r.get("target"),
        status: r.get("status"),
        summary: r.get("summary"),
        digest: r.get("digest"),
        source_event_id: r.get("source_event_id"),
    }))
}

/// Inserts a new checkpoint row for `(run_id, attempt)` with monotonic `seq`.
/// Returns `Ok(None)` on pre-0013 databases.
pub async fn record_run_checkpoint(
    conn: &mut SqliteConnection,
    req: &RecordRunCheckpointRequest,
    now: OffsetDateTime,
) -> Result<Option<String>> {
    let run_id = req.run_id.trim();
    if run_id.is_empty() {
        return Err(OrderUpError::InvalidInput(
            "run_checkpoints.run_id must not be empty".to_owned(),
        ));
    }
    if req.attempt <= 0 {
        return Err(OrderUpError::InvalidInput(
            "run_checkpoints.attempt must be positive".to_owned(),
        ));
    }
    if !ALLOWED_CHECKPOINT_TRIGGERS.contains(&req.trigger.as_str()) {
        return Err(OrderUpError::InvalidInput(format!(
            "invalid run_checkpoints.trigger `{}`",
            req.trigger
        )));
    }
    if !ALLOWED_CHECKPOINT_STORAGE_KINDS.contains(&req.storage_kind.as_str()) {
        return Err(OrderUpError::InvalidInput(format!(
            "invalid run_checkpoints.storage_kind `{}`",
            req.storage_kind
        )));
    }
    if !ALLOWED_CHECKPOINT_VERIFICATION_STATUSES.contains(&req.verification_status.as_str()) {
        return Err(OrderUpError::InvalidInput(format!(
            "invalid run_checkpoints.verification_status `{}`",
            req.verification_status
        )));
    }
    if !has_table(conn, "run_checkpoints").await? {
        return Ok(None);
    }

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
    let next_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM run_checkpoints WHERE run_id = ? AND attempt = ?",
    )
    .bind(run_id)
    .bind(req.attempt)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;

    let changed_paths_json = serde_json::to_string(&req.changed_paths)
        .map_err(|e| OrderUpError::InvalidInput(e.to_string()))?;
    let diffstat = clamp_opt(req.diffstat.as_deref(), MAX_CHECKPOINT_DIFFSTAT_CHARS);
    let progress_json = if req.progress_json.trim().is_empty() {
        "{}".to_owned()
    } else {
        req.progress_json.clone()
    };

    sqlx::query(
        "INSERT INTO run_checkpoints
         (id, run_id, attempt, seq, created_at, trigger, storage_kind,
          base_sha, head_sha, tree_sha, patch_path, remote_branch,
          buzz_channel_id, buzz_thread_root, buzz_agent_pubkey,
          buzz_sandbox_name, buzz_checkpoint_key, buzz_checkpoint_src,
          provider, model, profile_hash, stage_hash, fingerprint,
          changed_paths_json, diffstat, progress_json,
          verification_status, invalidation_reason, verified_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&id)
    .bind(run_id)
    .bind(req.attempt)
    .bind(next_seq)
    .bind(&created_at)
    .bind(&req.trigger)
    .bind(&req.storage_kind)
    .bind(req.base_sha.trim())
    .bind(clamp_opt(req.head_sha.as_deref(), 128))
    .bind(clamp_opt(req.tree_sha.as_deref(), 128))
    .bind(clamp_opt(req.patch_path.as_deref(), 1024))
    .bind(clamp_opt(req.remote_branch.as_deref(), 256))
    .bind(clamp_opt(req.buzz_channel_id.as_deref(), 128))
    .bind(clamp_opt(req.buzz_thread_root.as_deref(), 128))
    .bind(clamp_opt(req.buzz_agent_pubkey.as_deref(), 128))
    .bind(clamp_opt(req.buzz_sandbox_name.as_deref(), 256))
    .bind(clamp_opt(req.buzz_checkpoint_key.as_deref(), 1024))
    .bind(clamp_opt(req.buzz_checkpoint_src.as_deref(), 64))
    .bind(clamp_opt(req.provider.as_deref(), 128))
    .bind(clamp_opt(req.model.as_deref(), 128))
    .bind(req.profile_hash.trim())
    .bind(clamp_opt(req.stage_hash.as_deref(), 128))
    .bind(req.fingerprint.trim())
    .bind(&changed_paths_json)
    .bind(diffstat)
    .bind(&progress_json)
    .bind(&req.verification_status)
    .bind(clamp_opt(req.invalidation_reason.as_deref(), 1024))
    .bind(clamp_opt(req.verified_at.as_deref(), 64))
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(Some(id))
}

/// Updates the verification verdict on an existing `run_checkpoints` row.
pub async fn update_checkpoint_verification(
    conn: &mut SqliteConnection,
    checkpoint_id: &str,
    verification_status: &str,
    invalidation_reason: Option<&str>,
    now: OffsetDateTime,
) -> Result<bool> {
    if !ALLOWED_CHECKPOINT_VERIFICATION_STATUSES.contains(&verification_status) {
        return Err(OrderUpError::InvalidInput(format!(
            "invalid run_checkpoints.verification_status `{verification_status}`"
        )));
    }
    if !has_table(conn, "run_checkpoints").await? {
        return Ok(false);
    }
    let verified_at = format_utc_seconds(now);
    let reason = clamp_opt(invalidation_reason, 1024);
    let res = sqlx::query(
        "UPDATE run_checkpoints
         SET verification_status = ?, invalidation_reason = ?, verified_at = ?
         WHERE id = ?",
    )
    .bind(verification_status)
    .bind(reason)
    .bind(&verified_at)
    .bind(checkpoint_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() > 0)
}

fn checkpoint_from_row(r: &sqlx::sqlite::SqliteRow) -> RunCheckpointRow {
    let paths_raw: String = r.get("changed_paths_json");
    let changed_paths: Vec<String> = serde_json::from_str(&paths_raw).unwrap_or_default();
    RunCheckpointRow {
        id: r.get("id"),
        run_id: r.get("run_id"),
        attempt: r.get("attempt"),
        seq: r.get("seq"),
        created_at: r.get("created_at"),
        trigger: r.get("trigger"),
        storage_kind: r.get("storage_kind"),
        base_sha: r.get("base_sha"),
        head_sha: r.get("head_sha"),
        tree_sha: r.get("tree_sha"),
        patch_path: r.get("patch_path"),
        remote_branch: r.get("remote_branch"),
        buzz_channel_id: r.get("buzz_channel_id"),
        buzz_thread_root: r.get("buzz_thread_root"),
        buzz_agent_pubkey: r.get("buzz_agent_pubkey"),
        buzz_sandbox_name: r.get("buzz_sandbox_name"),
        buzz_checkpoint_key: r.get("buzz_checkpoint_key"),
        buzz_checkpoint_src: r.get("buzz_checkpoint_src"),
        provider: r.get("provider"),
        model: r.get("model"),
        profile_hash: r.get("profile_hash"),
        stage_hash: r.get("stage_hash"),
        fingerprint: r.get("fingerprint"),
        changed_paths,
        diffstat: r.get("diffstat"),
        progress_json: r.get("progress_json"),
        verification_status: r.get("verification_status"),
        invalidation_reason: r.get("invalidation_reason"),
        verified_at: r.get("verified_at"),
    }
}

/// Returns the latest checkpoint for `run_id` (optionally bounded to `attempt <= max_attempt`).
pub async fn latest_run_checkpoint(
    conn: &mut SqliteConnection,
    run_id: &str,
    max_attempt: Option<i64>,
) -> Result<Option<RunCheckpointRow>> {
    if !has_table(conn, "run_checkpoints").await? {
        return Ok(None);
    }
    let row = if let Some(max_att) = max_attempt {
        sqlx::query(
            "SELECT id, run_id, attempt, seq, created_at, trigger, storage_kind,
                    base_sha, head_sha, tree_sha, patch_path, remote_branch,
                    buzz_channel_id, buzz_thread_root, buzz_agent_pubkey,
                    buzz_sandbox_name, buzz_checkpoint_key, buzz_checkpoint_src,
                    provider, model, profile_hash, stage_hash, fingerprint,
                    changed_paths_json, diffstat, progress_json,
                    verification_status, invalidation_reason, verified_at
             FROM run_checkpoints
             WHERE run_id = ? AND attempt <= ?
             ORDER BY attempt DESC, seq DESC
             LIMIT 1",
        )
        .bind(run_id)
        .bind(max_att)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
    } else {
        sqlx::query(
            "SELECT id, run_id, attempt, seq, created_at, trigger, storage_kind,
                    base_sha, head_sha, tree_sha, patch_path, remote_branch,
                    buzz_channel_id, buzz_thread_root, buzz_agent_pubkey,
                    buzz_sandbox_name, buzz_checkpoint_key, buzz_checkpoint_src,
                    provider, model, profile_hash, stage_hash, fingerprint,
                    changed_paths_json, diffstat, progress_json,
                    verification_status, invalidation_reason, verified_at
             FROM run_checkpoints
             WHERE run_id = ?
             ORDER BY attempt DESC, seq DESC
             LIMIT 1",
        )
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
    };
    Ok(row.as_ref().map(checkpoint_from_row))
}

/// Lists checkpoints for `run_id`, newest first.
pub async fn list_run_checkpoints(
    conn: &mut SqliteConnection,
    run_id: &str,
    limit: i64,
) -> Result<Vec<RunCheckpointRow>> {
    if !has_table(conn, "run_checkpoints").await? {
        return Ok(Vec::new());
    }
    let limit = limit.clamp(1, 500);
    let rows = sqlx::query(
        "SELECT id, run_id, attempt, seq, created_at, trigger, storage_kind,
                base_sha, head_sha, tree_sha, patch_path, remote_branch,
                buzz_channel_id, buzz_thread_root, buzz_agent_pubkey,
                buzz_sandbox_name, buzz_checkpoint_key, buzz_checkpoint_src,
                provider, model, profile_hash, stage_hash, fingerprint,
                changed_paths_json, diffstat, progress_json,
                verification_status, invalidation_reason, verified_at
         FROM run_checkpoints
         WHERE run_id = ?
         ORDER BY attempt DESC, seq DESC
         LIMIT ?",
    )
    .bind(run_id)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(rows.iter().map(checkpoint_from_row).collect())
}

/// Upserts one stage replay receipt into `verifier_stage_receipts`.
/// No-op on pre-0013 databases.
pub async fn record_verifier_stage_receipt(
    conn: &mut SqliteConnection,
    req: &RecordVerifierStageReceiptRequest,
    now: OffsetDateTime,
) -> Result<()> {
    if !matches!(req.outcome.as_str(), "pass" | "fail") {
        return Err(OrderUpError::InvalidInput(format!(
            "invalid verifier_stage_receipts.outcome `{}`",
            req.outcome
        )));
    }
    let supports_execution: Option<bool> = sqlx::query_scalar(
        "SELECT MAX(name='execution_id') FROM pragma_table_info('verifier_stage_receipts')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(supports_execution) = supports_execution else {
        return Ok(());
    };
    let recorded_at = req
        .recorded_at
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format_utc_seconds(now));

    let query = if supports_execution {
        sqlx::query(
            "INSERT OR REPLACE INTO verifier_stage_receipts
             (execution_id, run_id, head, tree, stage_hash, phase, stage_name, inputs_digest, outcome, duration_ms, attempt, recorded_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ).bind(&req.execution_id)
    } else {
        sqlx::query(
            "INSERT OR REPLACE INTO verifier_stage_receipts
             (run_id, head, tree, stage_hash, phase, stage_name, inputs_digest, outcome, duration_ms, attempt, recorded_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
    };
    query
        .bind(req.run_id.trim())
        .bind(req.head.trim())
        .bind(req.tree.trim())
        .bind(req.stage_hash.trim())
        .bind(req.phase.trim())
        .bind(req.stage_name.trim())
        .bind(req.inputs_digest.trim())
        .bind(&req.outcome)
        .bind(req.duration_ms)
        .bind(req.attempt)
        .bind(&recorded_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    Ok(())
}

/// Input payload for atomically queueing one bounded automatic coder recovery
/// round on transient failures (`provider_cooldown`, `sandbox_lost`, `coder_error`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueAutoRecoveryRequest {
    pub setup_limit: Option<u32>,
    pub run_id: String,
    pub from_attempt: i64,
    pub max_attempts: i64,
    pub max_auto_recoveries: i64,
    pub detail_json: String,
    pub summary: String,
    #[serde(default)]
    pub ceiling: order_up_core::model::AttemptCeiling,
}

/// Atomically transitions a `coding` run into `queued` (`attempt + 1`) when
/// auto-recovery caps and preconditions hold. Returns `Ok(true)` if queued,
/// or `Ok(false)` if caps/preconditions prevent automatic recovery.
pub async fn queue_auto_recovery(
    conn: &mut SqliteConnection,
    req: &QueueAutoRecoveryRequest,
    now: OffsetDateTime,
) -> Result<bool> {
    if req.max_auto_recoveries <= 0 {
        return Ok(false);
    }
    let row = sqlx::query(
        "SELECT stage, attempt, cancel, feedback_parent, stage_id, head
         FROM runs
         WHERE id = ?",
    )
    .bind(&req.run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(row) = row else {
        return Ok(false);
    };
    let stage: String = row.get("stage");
    let attempt: i64 = row.get("attempt");
    let cancel: i64 = row.get("cancel");
    let feedback_parent: Option<String> = row.get("feedback_parent");
    let stage_id: String = row.get("stage_id");
    let setup = req.setup_limit.is_some()
        && row.get::<Option<String>, _>("head").is_none()
        && !crate::controller_store::has_coder_activity(&mut *conn, &req.run_id, attempt).await?;
    let counts = crate::controller_store::retry_counts(&mut *conn, &req.run_id).await?;
    if stage != "coding"
        || attempt != req.from_attempt
        || cancel != 0
        || feedback_parent.is_some()
        || !stage_id.is_empty()
        || !req.ceiling.admits_next(attempt)
        || !counts.allows(
            attempt,
            setup,
            req.max_attempts,
            req.setup_limit.unwrap_or_default(),
        )
    {
        return Ok(false);
    }

    let prior: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM rounds WHERE run_id = ? AND kind = 'auto_recovery'",
    )
    .bind(&req.run_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if prior >= req.max_auto_recoveries {
        return Ok(false);
    }

    let stamp = format_utc_seconds(now);
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, head, started, finished, outcome, detail, reviewer_provider)
         VALUES (?, ?, 1, 'auto_recovery', NULL, ?, ?, 'queued', ?, NULL)",
    )
    .bind(&req.run_id)
    .bind(req.from_attempt)
    .bind(&stamp)
    .bind(&stamp)
    .bind(&req.detail_json)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    // Failover spends one automatic recovery even when no coding took place.
    if setup {
        sqlx::query(
            "INSERT INTO rounds (run_id,attempt,round,kind,started,finished,outcome)
                     VALUES (?, ?, ?, 'setup_retry', ?, ?, 'queued')",
        )
        .bind(&req.run_id)
        .bind(attempt)
        .bind(counts.setup + 1)
        .bind(&stamp)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }

    let updated = sqlx::query(
        "UPDATE runs
         SET stage = 'queued', attempt = attempt + 1, cancel = 0,
             head = NULL, tree = NULL, agent_id = NULL,
             summary = ?, updated = ?
         WHERE id = ? AND stage = 'coding' AND attempt = ?",
    )
    .bind(&req.summary)
    .bind(&stamp)
    .bind(&req.run_id)
    .bind(req.from_attempt)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    let changed = updated.rows_affected() > 0;
    if changed {
        let _ =
            crate::paseo_threads::supersede_pending_questions(conn, &req.run_id, "superseded", now)
                .await?;
        crate::paseo_threads::maybe_record_bound_stage_event(
            conn,
            &req.run_id,
            req.from_attempt + 1,
            "queued",
            &req.summary,
            Some("retry"),
            now,
        )
        .await?;
    }
    Ok(changed)
}

/// Reads recorded stage receipts for one `(run_id, head, tree, stage_hash, phase)` tuple.
pub async fn list_verifier_stage_receipts(
    conn: &mut SqliteConnection,
    run_id: &str,
    head: &str,
    tree: &str,
    stage_hash: &str,
    phase: &str,
) -> Result<Vec<VerifierStageReceiptRow>> {
    if !has_table(conn, "verifier_stage_receipts").await? {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT run_id, head, tree, stage_hash, phase, stage_name, inputs_digest, outcome, duration_ms, attempt, recorded_at
         FROM verifier_stage_receipts
         WHERE run_id = ? AND head = ? AND tree = ? AND stage_hash = ? AND phase = ?
         ORDER BY stage_name ASC",
    )
    .bind(run_id)
    .bind(head)
    .bind(tree)
    .bind(stage_hash)
    .bind(phase)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(rows
        .into_iter()
        .map(|r| VerifierStageReceiptRow {
            run_id: r.get("run_id"),
            head: r.get("head"),
            tree: r.get("tree"),
            stage_hash: r.get("stage_hash"),
            phase: r.get("phase"),
            stage_name: r.get("stage_name"),
            inputs_digest: r.get("inputs_digest"),
            outcome: r.get("outcome"),
            duration_ms: r.get("duration_ms"),
            attempt: r.get("attempt"),
            recorded_at: r.get("recorded_at"),
        })
        .collect())
}

/// Aggregate counters of intra-attempt coder loop-guard detections recorded in `attempt_events`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoopGuardMetricsSummary {
    pub detected_total: u64,
    pub broken_total: u64,
    pub observed_total: u64,
}

/// Summarizes recorded `loop_guard` events in `attempt_events` (gracefully returns zeros on
/// pre-0013 databases where `attempt_events` does not yet exist).
pub async fn summarize_loop_guard_events(
    conn: &mut SqliteConnection,
) -> Result<LoopGuardMetricsSummary> {
    if !has_table(conn, "attempt_events").await? {
        return Ok(LoopGuardMetricsSummary::default());
    }
    let row = sqlx::query(
        "SELECT
            COUNT(*) AS detected_total,
            COALESCE(SUM(CASE WHEN status = 'broken' THEN 1 ELSE 0 END), 0) AS broken_total,
            COALESCE(SUM(CASE WHEN status = 'observed' THEN 1 ELSE 0 END), 0) AS observed_total
         FROM attempt_events
         WHERE source = 'controller' AND tool_name = 'loop_guard'",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(LoopGuardMetricsSummary {
        detected_total: row.get::<i64, _>("detected_total").max(0) as u64,
        broken_total: row.get::<i64, _>("broken_total").max(0) as u64,
        observed_total: row.get::<i64, _>("observed_total").max(0) as u64,
    })
}

/// Lists all rounds of `kind` (e.g. `"recon"`, `"replan"`, `"advisor"`) for `run_id`
/// in chronological `id ASC` order inside a read-only SQLite snapshot.
pub async fn list_rounds_for_run_kind(
    conn: &mut SqliteConnection,
    run_id: &str,
    kind: &str,
) -> Result<Vec<crate::controller_store::RoundRow>> {
    if !has_table(conn, "rounds").await? {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT id, run_id, attempt, round, kind, head, started, finished, outcome, detail, reviewer_provider
         FROM rounds
         WHERE run_id = ? AND kind = ?
         ORDER BY id ASC",
    )
    .bind(run_id)
    .bind(kind)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(rows
        .into_iter()
        .map(|row| crate::controller_store::RoundRow {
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
