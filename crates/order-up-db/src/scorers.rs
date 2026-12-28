//! SQLite persistence and read-only queries for non-blocking post-run quality
//! scorers (`post_run_quality_scores`, `LAB-114`).

#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

use std::collections::{BTreeMap, BTreeSet};

use order_up_core::forge::RepoPath;
use order_up_core::scorers::{
    optional_pr_url_agrees, sanitize_bounded, EvidenceState, JudgeUsage, QualityEvidenceRef,
    QualityScoreRecord, QualityScoreStatus, QualityScoreSummary, QualityScorerTrendRow,
    RecordQualityScoreRequest, TargetQualityScoreSummary, MAX_SCORE_EVIDENCE_REFS,
    MAX_SCORE_REASON_CHARS, QUALITY_SCORE_SCHEMA_VERSION,
};
use order_up_core::{format_utc_seconds, OrderUpError, Result};
use sqlx::{QueryBuilder, Row, Sqlite, SqliteConnection};
use time::OffsetDateTime;

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

pub(crate) async fn has_table(conn: &mut SqliteConnection, table: &str) -> Result<bool> {
    let row = sqlx::query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1")
        .bind(table)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
    Ok(row.is_some())
}

/// Outcome of an idempotent [`record_quality_score_sql`] write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordQualityScoreOutcome {
    pub inserted: bool,
    pub id: String,
}

/// Request to atomically claim a 7-field scorer key and reserve daily run + spend
/// budget against the claim's UTC day before launching an external judge turn.
#[derive(Debug, Clone)]
pub struct ClaimQualityScoreDispatchRequest {
    pub base: RecordQualityScoreRequest,
    pub max_runs_per_day: u32,
    pub max_spend_usd_per_day: Option<f64>,
    pub max_cost_per_turn_usd: f64,
    pub judge_run_uuid: String,
    pub judge_session_id: String,
    /// Unique identifier of the active sweep owning this dispatch lease.
    pub lease_owner: String,
    /// Lease duration (seconds) fencing active dispatches from overlapping cleanup sweeps.
    pub lease_ttl_secs: i64,
    /// Session-specific schema file path recorded for crash recovery cleanup.
    pub schema_path: Option<String>,
}

/// Outcome of an atomic pre-dispatch claim.
#[derive(Debug, Clone, PartialEq)]
pub enum ClaimQualityScoreOutcome {
    /// Key was already recorded or claimed by another sweep/attempt.
    AlreadyRecorded,
    /// Daily invocation or spend cap prevented launch; a `skipped` row was persisted.
    Skipped { id: String, reason: String },
    /// Claimed and reserved in SQLite (`dispatched = 1`, `cleanup_pending = 1`, leased);
    /// caller may launch judge enforcing `reserved_cost_usd` at the execution boundary.
    Claimed {
        id: String,
        dispatch_utc_day: String,
        reserved_cost_usd: Option<f64>,
    },
}

/// Outcome of finalizing a pre-claimed scorer dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalizeQualityScoreOutcome {
    /// Active lease matched `lease_owner` and the row was finalized.
    Updated,
    /// Lease was already revoked/recovered by another owner or already finalized;
    /// persisted state was left untouched.
    StaleOwner,
}

/// Finalization payload updating a pre-claimed dispatch row once the judge finishes,
/// times out, errors, or is cancelled.
#[derive(Debug, Clone)]
pub struct FinalizeQualityScoreDispatchRequest {
    pub id: String,
    pub lease_owner: String,
    pub status: QualityScoreStatus,
    pub label: Option<String>,
    pub score: Option<f64>,
    pub passing_score: f64,
    pub passed: Option<bool>,
    pub reason: Option<String>,
    pub evidence_refs: Vec<QualityEvidenceRef>,
    pub judge_usage: JudgeUsage,
    pub cleanup_pending: bool,
    pub cleanup_attempts: u32,
    /// Optional delay (seconds from `now`) before the next cleanup reconciliation retry
    /// (e.g. after an ambiguous empty lookup so overlapping sweeps cannot exhaust retries
    /// within one visibility gap).
    pub next_cleanup_at_delay_secs: Option<i64>,
}

/// Claimed scorer dispatch whose ephemeral Paseo judge agent still needs stop/archive cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingScorerCleanup {
    pub id: String,
    pub judge_run_uuid: String,
    pub judge_session_id: String,
    pub reason: Option<String>,
    pub cleanup_attempts: u32,
    pub schema_path: Option<String>,
}

/// Filter parameters shared by [`list_quality_scores_sql`] and [`quality_score_summary_sql`].
#[derive(Debug, Clone, Default)]
pub struct ListQualityScoresFilter {
    pub since_iso: Option<String>,
    pub target_id: Option<String>,
    pub run_id: Option<String>,
    pub scorer_id: Option<String>,
    pub status: Option<QualityScoreStatus>,
    pub allowed_repos: Option<BTreeSet<String>>,
    /// Forge-qualified `(repository, forge_authority)` allowlist resolved from the
    /// active registry. When `Some`, supersedes `allowed_repos` and fails closed on empty.
    pub allowed_repo_identities: Option<BTreeSet<(String, String)>>,
    pub limit: i64,
}

/// Observed UTC-day judge usage for one target across `dispatched = 1` rows.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct DailyScorerUsage {
    pub judge_invocations: u32,
    pub reported_cost_usd: f64,
    pub effective_spend_usd: f64,
    pub unpriced_unreserved_dispatches: u32,
}

/// Sanitized, attempt-scoped candidate run evidence bundle collected from SQLite
/// for read-only post-run quality scoring.
#[derive(Debug, Clone, PartialEq)]
pub struct QualityScorerCandidate {
    pub run_id: String,
    pub target_id: String,
    pub identifier: String,
    pub title: String,
    pub stage: String,
    pub attempt: i64,
    pub pr_url: Option<String>,
    pub head_sha: Option<String>,
    pub summary: String,
    pub created: String,
    pub updated: String,
    pub coder_session_id: Option<String>,
    pub coder_provider: Option<String>,
    pub coder_model: Option<String>,
    pub files_changed: Option<u64>,
    pub insertions: Option<u64>,
    pub deletions: Option<u64>,
    pub tool_calls: Option<u64>,
    pub tool_errors: Option<u64>,
    pub repeated_file_reads: Option<u64>,
    pub needs_owner_transitions: u64,
    pub review_round_count: u64,
    pub verifier_round_count: u64,
    pub verifier_fail_count: u64,
    pub evidence_refs: Vec<QualityEvidenceRef>,
    /// Existing `(scorer_id, scorer_version)` pairs already recorded for this
    /// `(target_id, run_id, attempt, role, source_event)` key.
    pub existing_scorers: BTreeSet<(String, String)>,
    /// Run-time repository provenance observed across SQLite tables (`run_provenance`,
    /// `land_queue`, `verification_phase_telemetry`, or prior `post_run_quality_scores`).
    pub provenance_repositories: BTreeSet<String>,
    /// Creation-time forge authorities recorded in `run_provenance` (empty string for
    /// local/non-web remotes with no trusted web authority).
    pub provenance_forge_authorities: BTreeSet<String>,
}

impl QualityScorerCandidate {
    /// Stable source event token for this candidate run's terminal/settled stage.
    pub fn source_event(&self) -> String {
        format!("terminal:{}", self.stage)
    }

    /// Classifies how complete the attempt-scoped local SQLite evidence is for judging this run.
    pub fn evidence_state(&self) -> EvidenceState {
        let has_diff =
            self.files_changed.is_some() || self.insertions.is_some() || self.deletions.is_some();
        let has_rounds = self.review_round_count > 0 || self.verifier_round_count > 0;
        let has_session = self.coder_session_id.is_some();
        if has_diff && (has_rounds || has_session) {
            EvidenceState::Complete
        } else if has_diff || has_rounds || has_session || !self.summary.trim().is_empty() {
            EvidenceState::Partial
        } else {
            EvidenceState::Missing
        }
    }
}

/// Loads immutable creation-time `(repository, forge_authority)` provenance ONLY for
/// candidate digest runs (in-window by `updated`/`created`, or in an active/`needs_you`
/// stage matching `order_up_core::digest::{is_active_stage, is_needs_you_stage}`)
/// via a `run_id` primary-key join so out-of-window terminal history is never scanned.
pub async fn load_digest_run_provenance_sql(
    conn: &mut SqliteConnection,
    cutoff_iso: &str,
) -> Result<BTreeMap<String, (String, String)>> {
    if !has_table(conn, "run_provenance").await? || !has_table(conn, "runs").await? {
        return Ok(BTreeMap::new());
    }
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT rp.run_id, rp.repository, rp.forge_authority
         FROM runs r
         INNER JOIN run_provenance rp ON rp.run_id = r.id
         WHERE r.updated >= ?
            OR r.created >= ?
            OR r.stage IN (
                'claiming', 'queued', 'preparing', 'coding', 'packaging',
                'verification_queued', 'checking', 'review_queued', 'reviewing',
                'publish_queued', 'publishing', 'publication_retry',
                'ready', 'needs_you', 'publication_attention', 'interrupted'
            )",
    )
    .bind(cutoff_iso)
    .bind(cutoff_iso)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    let mut map = BTreeMap::new();
    for (run_id, repo, auth) in rows {
        let r = repo.trim().to_ascii_lowercase();
        if !r.is_empty() {
            map.insert(run_id, (r, auth.trim().to_ascii_lowercase()));
        }
    }
    Ok(map)
}

/// Persists immutable creation-time repository & forge authority provenance for a run in
/// `run_provenance` (no-op if `run_provenance` table does not yet exist on a pre-0031 database).
pub async fn record_run_repository_sql(
    conn: &mut SqliteConnection,
    run_id: &str,
    target_id: &str,
    repository: &str,
    forge_authority: Option<&str>,
    now: OffsetDateTime,
) -> Result<()> {
    let repo = repository.trim();
    if repo.is_empty() || !has_table(conn, "run_provenance").await? {
        return Ok(());
    }
    let auth = forge_authority
        .map(|a| a.trim().to_ascii_lowercase())
        .unwrap_or_default();
    let created_at = format_utc_seconds(now);
    sqlx::query(
        "INSERT OR IGNORE INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(run_id.trim())
    .bind(target_id.trim())
    .bind(repo)
    .bind(&auth)
    .bind(&created_at)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

/// Inserts one non-dispatched (preflight/external) post-run quality score row
/// idempotently on `(target_id, run_id, attempt, role, source_event, scorer_id, scorer_version)`.
pub async fn record_quality_score_sql(
    conn: &mut SqliteConnection,
    req: &RecordQualityScoreRequest,
    now: OffsetDateTime,
) -> Result<RecordQualityScoreOutcome> {
    req.validate()?;
    let created_at = format_utc_seconds(now);
    let dispatch_utc_day = created_at[..10].to_owned();
    let reason = req
        .reason
        .as_deref()
        .map(|r| sanitize_bounded(r, MAX_SCORE_REASON_CHARS))
        .filter(|r| !r.is_empty());
    let clean_refs: Vec<QualityEvidenceRef> = req
        .evidence_refs
        .iter()
        .filter_map(QualityEvidenceRef::sanitized)
        .take(MAX_SCORE_EVIDENCE_REFS)
        .collect();
    let evidence_refs_json = serde_json::to_string(&clean_refs).unwrap_or_else(|_| "[]".to_owned());
    let passed_int: Option<i64> = req.passed.map(i64::from);

    let forge_authority = req.forge_authority.trim().to_ascii_lowercase();
    let res = sqlx::query(
        "INSERT OR IGNORE INTO post_run_quality_scores (
            id, target_id, repository, forge_authority, run_id, attempt, role, source_event,
            scorer_id, scorer_version, status, label, score, passing_score, passed,
            reason, evidence_state, evidence_refs_json,
            run_stage, work_type, coder_provider, coder_model,
            judge_provider, judge_model, prompt_version, checkout_sha,
            config_digest, worker_revision,
            judge_input_tokens, judge_output_tokens, judge_total_tokens,
            judge_cost_usd, judge_duration_ms,
            dispatched, dispatch_utc_day, judge_run_uuid, judge_session_id,
            reserved_cost_usd, cleanup_pending, created_at
         ) VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?,
            ?, ?, ?,
            ?, ?,
            0, ?, NULL, NULL,
            NULL, 0, ?
         )",
    )
    .bind(&req.id)
    .bind(req.target_id.trim())
    .bind(req.repository.trim())
    .bind(&forge_authority)
    .bind(req.run_id.trim())
    .bind(req.attempt)
    .bind(req.role.trim())
    .bind(req.source_event.trim())
    .bind(req.scorer_id.trim())
    .bind(req.scorer_version.trim())
    .bind(req.status.as_str())
    .bind(req.label.as_deref())
    .bind(req.score)
    .bind(req.passing_score)
    .bind(passed_int)
    .bind(reason.as_deref())
    .bind(req.evidence_state.as_str())
    .bind(&evidence_refs_json)
    .bind(req.run_stage.trim())
    .bind(req.work_type.as_deref())
    .bind(req.coder_provider.as_deref())
    .bind(req.coder_model.as_deref())
    .bind(req.judge_provider.as_deref())
    .bind(req.judge_model.as_deref())
    .bind(req.prompt_version.as_deref())
    .bind(req.checkout_sha.as_deref())
    .bind(req.config_digest.as_deref())
    .bind(req.worker_revision.as_deref())
    .bind(
        req.judge_usage
            .input_tokens
            .map(|v| v.min(i64::MAX as u64) as i64),
    )
    .bind(
        req.judge_usage
            .output_tokens
            .map(|v| v.min(i64::MAX as u64) as i64),
    )
    .bind(
        req.judge_usage
            .total_tokens
            .map(|v| v.min(i64::MAX as u64) as i64),
    )
    .bind(req.judge_usage.cost_usd)
    .bind(
        req.judge_usage
            .duration_ms
            .map(|v| v.min(i64::MAX as u64) as i64),
    )
    .bind(&dispatch_utc_day)
    .bind(&created_at)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(RecordQualityScoreOutcome {
        inserted: res.rows_affected() > 0,
        id: req.id.clone(),
    })
}

/// Atomically claims the 7-field scorer key and checks/reserves daily invocation
/// and USD spend caps against the claim's UTC day (`now`) inside one sole-writer
/// transaction, preventing duplicate paid dispatches across overlapping sweeps or
/// restarts and enforcing hard spend bounds even when telemetry is missing.
pub async fn claim_quality_score_dispatch_sql(
    conn: &mut SqliteConnection,
    claim: &ClaimQualityScoreDispatchRequest,
    now: OffsetDateTime,
) -> Result<ClaimQualityScoreOutcome> {
    let req = &claim.base;
    if !claim.max_cost_per_turn_usd.is_finite() || claim.max_cost_per_turn_usd <= 0.0 {
        return Err(OrderUpError::Config(
            "claim.max_cost_per_turn_usd must be finite and > 0.0".to_owned(),
        ));
    }
    if let Some(cap) = claim.max_spend_usd_per_day {
        if !cap.is_finite() || cap < 0.0 {
            return Err(OrderUpError::Config(
                "claim.max_spend_usd_per_day must be finite and >= 0.0".to_owned(),
            ));
        }
    }
    let created_at = format_utc_seconds(now);
    let dispatch_utc_day = created_at[..10].to_owned();

    // 1. Check whether this 7-field key was already recorded or claimed.
    let exists = sqlx::query(
        "SELECT 1 FROM post_run_quality_scores
         WHERE target_id = ?
           AND run_id = ?
           AND attempt = ?
           AND role = ?
           AND source_event = ?
           AND scorer_id = ?
           AND scorer_version = ?
         LIMIT 1",
    )
    .bind(req.target_id.trim())
    .bind(req.run_id.trim())
    .bind(req.attempt)
    .bind(req.role.trim())
    .bind(req.source_event.trim())
    .bind(req.scorer_id.trim())
    .bind(req.scorer_version.trim())
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if exists.is_some() {
        return Ok(ClaimQualityScoreOutcome::AlreadyRecorded);
    }

    // 2. Compute today's dispatched count and effective reserved/reported spend atomically.
    let usage =
        daily_quality_scorer_usage_sql(conn, req.target_id.trim(), &dispatch_utc_day).await?;
    let skip_reason: Option<&'static str> = if usage.judge_invocations >= claim.max_runs_per_day {
        Some("daily_run_cap_reached")
    } else if let Some(cap) = claim.max_spend_usd_per_day {
        if usage.unpriced_unreserved_dispatches > 0 {
            Some("daily_budget_unverifiable")
        } else if usage.effective_spend_usd + claim.max_cost_per_turn_usd > cap + 1e-9 {
            Some("daily_budget_exhausted")
        } else {
            None
        }
    } else {
        None
    };

    let clean_refs: Vec<QualityEvidenceRef> = req
        .evidence_refs
        .iter()
        .filter_map(QualityEvidenceRef::sanitized)
        .take(MAX_SCORE_EVIDENCE_REFS)
        .collect();
    let evidence_refs_json = serde_json::to_string(&clean_refs).unwrap_or_else(|_| "[]".to_owned());

    let forge_authority = req.forge_authority.trim().to_ascii_lowercase();
    if let Some(reason_str) = skip_reason {
        let res = sqlx::query(
            "INSERT OR IGNORE INTO post_run_quality_scores (
                id, target_id, repository, forge_authority, run_id, attempt, role, source_event,
                scorer_id, scorer_version, status, label, score, passing_score, passed,
                reason, evidence_state, evidence_refs_json,
                run_stage, work_type, coder_provider, coder_model,
                judge_provider, judge_model, prompt_version, checkout_sha,
                config_digest, worker_revision,
                judge_input_tokens, judge_output_tokens, judge_total_tokens,
                judge_cost_usd, judge_duration_ms,
                dispatched, dispatch_utc_day, judge_run_uuid, judge_session_id,
                reserved_cost_usd, cleanup_pending, created_at
             ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, 'skipped', NULL, NULL, ?, NULL,
                ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?,
                NULL, NULL, NULL,
                NULL, NULL,
                0, ?, NULL, NULL,
                NULL, 0, ?
             )",
        )
        .bind(&req.id)
        .bind(req.target_id.trim())
        .bind(req.repository.trim())
        .bind(&forge_authority)
        .bind(req.run_id.trim())
        .bind(req.attempt)
        .bind(req.role.trim())
        .bind(req.source_event.trim())
        .bind(req.scorer_id.trim())
        .bind(req.scorer_version.trim())
        .bind(req.passing_score)
        .bind(reason_str)
        .bind(req.evidence_state.as_str())
        .bind(&evidence_refs_json)
        .bind(req.run_stage.trim())
        .bind(req.work_type.as_deref())
        .bind(req.coder_provider.as_deref())
        .bind(req.coder_model.as_deref())
        .bind(req.judge_provider.as_deref())
        .bind(req.judge_model.as_deref())
        .bind(req.prompt_version.as_deref())
        .bind(req.checkout_sha.as_deref())
        .bind(req.config_digest.as_deref())
        .bind(req.worker_revision.as_deref())
        .bind(&dispatch_utc_day)
        .bind(&created_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Ok(ClaimQualityScoreOutcome::AlreadyRecorded);
        }
        return Ok(ClaimQualityScoreOutcome::Skipped {
            id: req.id.clone(),
            reason: reason_str.to_owned(),
        });
    }

    // 3. Reserve invocation + enforceable turn-max USD and persist session IDs + owner lease BEFORE launch.
    let reserved_cost = claim
        .max_spend_usd_per_day
        .map(|_| claim.max_cost_per_turn_usd);
    let lease_expires_at = format_utc_seconds(now + time::Duration::seconds(claim.lease_ttl_secs));
    let res = sqlx::query(
        "INSERT OR IGNORE INTO post_run_quality_scores (
            id, target_id, repository, forge_authority, run_id, attempt, role, source_event,
            scorer_id, scorer_version, status, label, score, passing_score, passed,
            reason, evidence_state, evidence_refs_json,
            run_stage, work_type, coder_provider, coder_model,
            judge_provider, judge_model, prompt_version, checkout_sha,
            config_digest, worker_revision,
            judge_input_tokens, judge_output_tokens, judge_total_tokens,
            judge_cost_usd, judge_duration_ms,
            dispatched, dispatch_utc_day, judge_run_uuid, judge_session_id,
            reserved_cost_usd, cleanup_pending,
            lease_owner, lease_expires_at, cleanup_attempts, schema_path,
            created_at
         ) VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, 'unavailable', NULL, NULL, ?, NULL,
            'dispatch_in_progress', ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?,
            NULL, NULL, NULL,
            NULL, NULL,
            1, ?, ?, ?,
            ?, 1,
            ?, ?, 0, ?,
            ?
         )",
    )
    .bind(&req.id)
    .bind(req.target_id.trim())
    .bind(req.repository.trim())
    .bind(&forge_authority)
    .bind(req.run_id.trim())
    .bind(req.attempt)
    .bind(req.role.trim())
    .bind(req.source_event.trim())
    .bind(req.scorer_id.trim())
    .bind(req.scorer_version.trim())
    .bind(req.passing_score)
    .bind(req.evidence_state.as_str())
    .bind(&evidence_refs_json)
    .bind(req.run_stage.trim())
    .bind(req.work_type.as_deref())
    .bind(req.coder_provider.as_deref())
    .bind(req.coder_model.as_deref())
    .bind(req.judge_provider.as_deref())
    .bind(req.judge_model.as_deref())
    .bind(req.prompt_version.as_deref())
    .bind(req.checkout_sha.as_deref())
    .bind(req.config_digest.as_deref())
    .bind(req.worker_revision.as_deref())
    .bind(&dispatch_utc_day)
    .bind(claim.judge_run_uuid.trim())
    .bind(claim.judge_session_id.trim())
    .bind(reserved_cost)
    .bind(claim.lease_owner.trim())
    .bind(&lease_expires_at)
    .bind(claim.schema_path.as_deref())
    .bind(&created_at)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    if res.rows_affected() == 0 {
        return Ok(ClaimQualityScoreOutcome::AlreadyRecorded);
    }
    Ok(ClaimQualityScoreOutcome::Claimed {
        id: req.id.clone(),
        dispatch_utc_day,
        reserved_cost_usd: reserved_cost,
    })
}

/// Finalizes a pre-claimed scorer dispatch row with its validated outcome, observed
/// separate usage (preserving `NULL` when cost is unobserved), and cleanup state.
///
/// Requires an exact match on the active `lease_owner` so a paused owner resuming after
/// recovery has revoked its lease can never overwrite the recovered outcome.
pub async fn finalize_quality_score_dispatch_sql(
    conn: &mut SqliteConnection,
    req: &FinalizeQualityScoreDispatchRequest,
    now: OffsetDateTime,
) -> Result<FinalizeQualityScoreOutcome> {
    if req.lease_owner.trim().is_empty() {
        return Err(OrderUpError::Config(
            "finalized quality record requires non-empty lease_owner".to_owned(),
        ));
    }
    match req.status {
        QualityScoreStatus::Scored => {
            if req
                .score
                .is_none_or(|s| !s.is_finite() || !(0.0..=1.0).contains(&s))
                || req.label.as_deref().is_none_or(|l| l.trim().is_empty())
                || req.passed.is_none()
            {
                return Err(OrderUpError::Config(
                    "finalized scored quality record requires label, valid score, and passed"
                        .to_owned(),
                ));
            }
        }
        QualityScoreStatus::Skipped
        | QualityScoreStatus::Invalid
        | QualityScoreStatus::Unavailable => {
            if req.score.is_some() || req.passed.is_some() {
                return Err(OrderUpError::Config(
                    "finalized non-scored quality record must not carry score or passed".to_owned(),
                ));
            }
        }
    }
    if let Some(cost) = req.judge_usage.cost_usd {
        if !cost.is_finite() || cost < 0.0 {
            return Err(OrderUpError::Config(
                "judge_usage.cost_usd must be finite and >= 0.0".to_owned(),
            ));
        }
    }
    let reason = req
        .reason
        .as_deref()
        .map(|r| sanitize_bounded(r, MAX_SCORE_REASON_CHARS))
        .filter(|r| !r.is_empty());
    let clean_refs: Vec<QualityEvidenceRef> = req
        .evidence_refs
        .iter()
        .filter_map(QualityEvidenceRef::sanitized)
        .take(MAX_SCORE_EVIDENCE_REFS)
        .collect();
    let evidence_refs_json = serde_json::to_string(&clean_refs).unwrap_or_else(|_| "[]".to_owned());
    let passed_int: Option<i64> = req.passed.map(i64::from);
    let cleanup_int: i64 = i64::from(req.cleanup_pending);
    let cleanup_attempts_int: i64 = i64::from(req.cleanup_attempts);
    let next_cleanup_at = if req.cleanup_pending {
        req.next_cleanup_at_delay_secs
            .filter(|&s| s > 0)
            .map(|s| format_utc_seconds(now + time::Duration::seconds(s)))
    } else {
        None
    };

    let res = sqlx::query(
        "UPDATE post_run_quality_scores
         SET status = ?,
             label = ?,
             score = ?,
             passing_score = ?,
             passed = ?,
             reason = ?,
             evidence_refs_json = ?,
             judge_input_tokens = ?,
             judge_output_tokens = ?,
             judge_total_tokens = ?,
             judge_cost_usd = ?,
             judge_duration_ms = ?,
             cleanup_pending = ?,
             cleanup_attempts = ?,
             next_cleanup_at = ?,
             lease_owner = NULL,
             lease_expires_at = NULL
         WHERE id = ?
           AND lease_owner = ?",
    )
    .bind(req.status.as_str())
    .bind(req.label.as_deref())
    .bind(req.score)
    .bind(req.passing_score)
    .bind(passed_int)
    .bind(reason.as_deref())
    .bind(&evidence_refs_json)
    .bind(
        req.judge_usage
            .input_tokens
            .map(|v| v.min(i64::MAX as u64) as i64),
    )
    .bind(
        req.judge_usage
            .output_tokens
            .map(|v| v.min(i64::MAX as u64) as i64),
    )
    .bind(
        req.judge_usage
            .total_tokens
            .map(|v| v.min(i64::MAX as u64) as i64),
    )
    .bind(req.judge_usage.cost_usd)
    .bind(
        req.judge_usage
            .duration_ms
            .map(|v| v.min(i64::MAX as u64) as i64),
    )
    .bind(cleanup_int)
    .bind(cleanup_attempts_int)
    .bind(next_cleanup_at.as_deref())
    .bind(&req.id)
    .bind(req.lease_owner.trim())
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    if res.rows_affected() > 0 {
        Ok(FinalizeQualityScoreOutcome::Updated)
    } else {
        Ok(FinalizeQualityScoreOutcome::StaleOwner)
    }
}

/// Lists claimed quality-scorer dispatches whose ephemeral Paseo agents are currently due
/// for stop/archive reconciliation (released or expired lease and due `next_cleanup_at`).
pub async fn list_pending_scorer_cleanups_sql(
    conn: &mut SqliteConnection,
    now: OffsetDateTime,
    limit: i64,
) -> Result<Vec<PendingScorerCleanup>> {
    if !has_table(conn, "post_run_quality_scores").await? {
        return Ok(Vec::new());
    }
    let limit = limit.clamp(1, 100);
    let now_iso = format_utc_seconds(now);
    let rows = sqlx::query(
        "SELECT id, judge_run_uuid, judge_session_id, reason, cleanup_attempts, schema_path
         FROM post_run_quality_scores
         WHERE cleanup_pending = 1
           AND judge_run_uuid IS NOT NULL
           AND judge_session_id IS NOT NULL
           AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
           AND (next_cleanup_at IS NULL OR next_cleanup_at <= ?)
         ORDER BY COALESCE(next_cleanup_at, '') ASC, created_at ASC, id ASC
         LIMIT ?",
    )
    .bind(&now_iso)
    .bind(&now_iso)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let attempts_raw: i64 = row.try_get("cleanup_attempts").map_err(db_err)?;
        out.push(PendingScorerCleanup {
            id: row.try_get("id").map_err(db_err)?,
            judge_run_uuid: row.try_get("judge_run_uuid").map_err(db_err)?,
            judge_session_id: row.try_get("judge_session_id").map_err(db_err)?,
            reason: row.try_get("reason").map_err(db_err)?,
            cleanup_attempts: attempts_raw.max(0) as u32,
            schema_path: row.try_get("schema_path").map_err(db_err)?,
        });
    }
    Ok(out)
}

/// Atomically claims the next due pending scorer cleanup row for `reconciler_owner`,
/// revoking any expired owner lease so neither the old owner nor a concurrent reconciler
/// can race on the same row.
pub async fn claim_next_pending_scorer_cleanup_sql(
    conn: &mut SqliteConnection,
    reconciler_owner: &str,
    now: OffsetDateTime,
    claim_ttl_secs: i64,
) -> Result<Option<PendingScorerCleanup>> {
    if !has_table(conn, "post_run_quality_scores").await? {
        return Ok(None);
    }
    let owner = reconciler_owner.trim();
    if owner.is_empty() {
        return Err(OrderUpError::Config(
            "reconciler_owner must not be empty".to_owned(),
        ));
    }
    let now_iso = format_utc_seconds(now);
    let expires_iso = format_utc_seconds(now + time::Duration::seconds(claim_ttl_secs.max(5)));
    let row = sqlx::query(
        "SELECT id, judge_run_uuid, judge_session_id, reason, cleanup_attempts, schema_path
         FROM post_run_quality_scores
         WHERE cleanup_pending = 1
           AND judge_run_uuid IS NOT NULL
           AND judge_session_id IS NOT NULL
           AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
           AND (next_cleanup_at IS NULL OR next_cleanup_at <= ?)
         ORDER BY COALESCE(next_cleanup_at, '') ASC, created_at ASC, id ASC
         LIMIT 1",
    )
    .bind(&now_iso)
    .bind(&now_iso)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;

    let Some(row) = row else {
        return Ok(None);
    };
    let id: String = row.try_get("id").map_err(db_err)?;
    let judge_run_uuid: String = row.try_get("judge_run_uuid").map_err(db_err)?;
    let judge_session_id: String = row.try_get("judge_session_id").map_err(db_err)?;
    let reason: Option<String> = row.try_get("reason").map_err(db_err)?;
    let attempts_raw: i64 = row.try_get("cleanup_attempts").map_err(db_err)?;
    let schema_path: Option<String> = row.try_get("schema_path").map_err(db_err)?;

    sqlx::query(
        "UPDATE post_run_quality_scores
         SET lease_owner = ?,
             lease_expires_at = ?,
             reason = CASE
                 WHEN reason = 'dispatch_in_progress' THEN 'interrupted_before_completion'
                 ELSE reason
             END
         WHERE id = ?",
    )
    .bind(owner)
    .bind(&expires_iso)
    .bind(&id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(Some(PendingScorerCleanup {
        id,
        judge_run_uuid,
        judge_session_id,
        reason,
        cleanup_attempts: attempts_raw.max(0) as u32,
        schema_path,
    }))
}

/// Marks a claimed pending scorer agent cleanup complete, fenced on `lease_owner`.
pub async fn mark_scorer_cleanup_complete_sql(
    conn: &mut SqliteConnection,
    id: &str,
    lease_owner: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE post_run_quality_scores
         SET cleanup_pending = 0,
             lease_owner = NULL,
             lease_expires_at = NULL,
             next_cleanup_at = NULL,
             reason = CASE
                 WHEN reason = 'dispatch_in_progress' THEN 'interrupted_before_completion'
                 ELSE reason
             END
         WHERE id = ?
           AND lease_owner = ?",
    )
    .bind(id)
    .bind(lease_owner.trim())
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() > 0)
}

/// Records one clean empty-session lookup attempt for a claimed ambiguous scorer dispatch,
/// scheduling `next_cleanup_at` so concurrent sweeps cannot exhaust retries within a single
/// visibility gap. Returns `Ok(true)` once `cleanup_attempts + 1 >= max_empty_attempts`.
pub async fn record_empty_scorer_cleanup_lookup_sql(
    conn: &mut SqliteConnection,
    id: &str,
    lease_owner: &str,
    now: OffsetDateTime,
    retry_delay_secs: i64,
    max_empty_attempts: u32,
) -> Result<bool> {
    let max_attempts = i64::from(max_empty_attempts.max(1));
    let next_at = format_utc_seconds(now + time::Duration::seconds(retry_delay_secs.max(1)));
    let row = sqlx::query(
        "UPDATE post_run_quality_scores
         SET cleanup_attempts = cleanup_attempts + 1,
             lease_owner = NULL,
             lease_expires_at = NULL,
             next_cleanup_at = CASE
                 WHEN cleanup_attempts + 1 >= ? THEN NULL
                 ELSE ?
             END,
             cleanup_pending = CASE
                 WHEN cleanup_attempts + 1 >= ? THEN 0
                 ELSE 1
             END,
             reason = CASE
                 WHEN reason = 'dispatch_in_progress' THEN 'interrupted_before_completion'
                 ELSE reason
             END
         WHERE id = ?
           AND lease_owner = ?
         RETURNING cleanup_pending",
    )
    .bind(max_attempts)
    .bind(&next_at)
    .bind(max_attempts)
    .bind(id)
    .bind(lease_owner.trim())
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let cleared = row
        .and_then(|r| r.try_get::<i64, _>("cleanup_pending").ok())
        .is_some_and(|pending| pending == 0);
    Ok(cleared)
}

/// Defers a failing cleanup row with backoff (`next_cleanup_at`) and releases its reconciler
/// lease so persistent failures cannot starve newer recoverable orphaned agents.
pub async fn defer_failed_scorer_cleanup_sql(
    conn: &mut SqliteConnection,
    id: &str,
    lease_owner: &str,
    now: OffsetDateTime,
    backoff_secs: i64,
) -> Result<()> {
    let next_at = format_utc_seconds(now + time::Duration::seconds(backoff_secs.max(1)));
    sqlx::query(
        "UPDATE post_run_quality_scores
         SET lease_owner = NULL,
             lease_expires_at = NULL,
             next_cleanup_at = ?,
             cleanup_pending = 1
         WHERE id = ?
           AND lease_owner = ?",
    )
    .bind(&next_at)
    .bind(id)
    .bind(lease_owner.trim())
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

/// Releases a reconciler's claim without advancing `next_cleanup_at` (used when shutdown
/// cancels reconciliation mid-item so the next sweep can recover it immediately).
pub async fn release_scorer_cleanup_claim_sql(
    conn: &mut SqliteConnection,
    id: &str,
    lease_owner: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE post_run_quality_scores
         SET lease_owner = NULL,
             lease_expires_at = NULL
         WHERE id = ?
           AND lease_owner = ?",
    )
    .bind(id)
    .bind(lease_owner.trim())
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

/// Lists up to `limit` tracked `schema_path` strings currently referenced by active or
/// pending scorer rows (`cleanup_pending = 1`). Returns `(paths, truncated)` so callers
/// can fail safe and avoid deleting untracked files when the pending table exceeds `limit`.
pub async fn list_active_scorer_schema_paths_sql(
    conn: &mut SqliteConnection,
    limit: i64,
) -> Result<(BTreeSet<String>, bool)> {
    if !has_table(conn, "post_run_quality_scores").await? {
        return Ok((BTreeSet::new(), false));
    }
    let cap = limit.clamp(1, 5000);
    let rows = sqlx::query(
        "SELECT schema_path
         FROM post_run_quality_scores
         WHERE cleanup_pending = 1
           AND schema_path IS NOT NULL
         ORDER BY created_at ASC, id ASC
         LIMIT ?",
    )
    .bind(cap + 1)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    let truncated = rows.len() as i64 > cap;
    let mut out = BTreeSet::new();
    for row in rows.into_iter().take(cap as usize) {
        let p: String = row.try_get("schema_path").map_err(db_err)?;
        if !p.trim().is_empty() {
            out.insert(p);
        }
    }
    Ok((out, truncated))
}

/// Counts all rows with `cleanup_pending = 1` regardless of `next_cleanup_at` scheduling.
pub async fn count_all_pending_scorer_cleanups_sql(conn: &mut SqliteConnection) -> Result<usize> {
    if !has_table(conn, "post_run_quality_scores").await? {
        return Ok(0);
    }
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM post_run_quality_scores WHERE cleanup_pending = 1",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(count.max(0) as usize)
}

fn parse_record_row(row: &sqlx::sqlite::SqliteRow) -> Result<QualityScoreRecord> {
    let status_raw: String = row.try_get("status").map_err(db_err)?;
    let status = QualityScoreStatus::parse(&status_raw).unwrap_or(QualityScoreStatus::Invalid);
    let evidence_raw: String = row.try_get("evidence_state").map_err(db_err)?;
    let evidence_state = EvidenceState::parse(&evidence_raw).unwrap_or(EvidenceState::Missing);
    let refs_raw: String = row.try_get("evidence_refs_json").map_err(db_err)?;
    let evidence_refs: Vec<QualityEvidenceRef> =
        serde_json::from_str(&refs_raw).unwrap_or_default();
    let passed_int: Option<i64> = row.try_get("passed").map_err(db_err)?;
    let opt_u64 = |col: &str| -> Result<Option<u64>> {
        let v: Option<i64> = row.try_get(col).map_err(db_err)?;
        Ok(v.filter(|n| *n >= 0).map(|n| n as u64))
    };

    Ok(QualityScoreRecord {
        id: row.try_get("id").map_err(db_err)?,
        target_id: row.try_get("target_id").map_err(db_err)?,
        repository: row.try_get("repository").map_err(db_err)?,
        forge_authority: row.try_get("forge_authority").unwrap_or_default(),
        run_id: row.try_get("run_id").map_err(db_err)?,
        attempt: row.try_get("attempt").map_err(db_err)?,
        role: row.try_get("role").map_err(db_err)?,
        source_event: row.try_get("source_event").map_err(db_err)?,
        scorer_id: row.try_get("scorer_id").map_err(db_err)?,
        scorer_version: row.try_get("scorer_version").map_err(db_err)?,
        status,
        label: row.try_get("label").map_err(db_err)?,
        score: row.try_get("score").map_err(db_err)?,
        passing_score: row.try_get("passing_score").map_err(db_err)?,
        passed: passed_int.map(|v| v != 0),
        reason: row.try_get("reason").map_err(db_err)?,
        evidence_state,
        evidence_refs,
        run_stage: row.try_get("run_stage").map_err(db_err)?,
        work_type: row.try_get("work_type").map_err(db_err)?,
        coder_provider: row.try_get("coder_provider").map_err(db_err)?,
        coder_model: row.try_get("coder_model").map_err(db_err)?,
        judge_provider: row.try_get("judge_provider").map_err(db_err)?,
        judge_model: row.try_get("judge_model").map_err(db_err)?,
        prompt_version: row.try_get("prompt_version").map_err(db_err)?,
        checkout_sha: row.try_get("checkout_sha").map_err(db_err)?,
        config_digest: row.try_get("config_digest").map_err(db_err)?,
        worker_revision: row.try_get("worker_revision").map_err(db_err)?,
        judge_usage: JudgeUsage {
            input_tokens: opt_u64("judge_input_tokens")?,
            output_tokens: opt_u64("judge_output_tokens")?,
            total_tokens: opt_u64("judge_total_tokens")?,
            cost_usd: row.try_get("judge_cost_usd").map_err(db_err)?,
            duration_ms: opt_u64("judge_duration_ms")?,
        },
        created_at: row.try_get("created_at").map_err(db_err)?,
    })
}

enum ResolvedRepoScope {
    Unrestricted,
    Slugs(Vec<String>),
    Identities(Vec<(String, String)>),
}

/// Returns `None` when a scoped allowlist is empty (fail-closed deny all).
fn resolve_filter_repo_scope(filter: &ListQualityScoresFilter) -> Option<ResolvedRepoScope> {
    if let Some(ref ids) = filter.allowed_repo_identities {
        let clean: Vec<(String, String)> = ids
            .iter()
            .filter_map(|(repo, auth)| {
                let r = repo.trim().to_ascii_lowercase();
                if r.is_empty() {
                    return None;
                }
                Some((r, auth.trim().to_ascii_lowercase()))
            })
            .collect();
        return if clean.is_empty() {
            None
        } else {
            Some(ResolvedRepoScope::Identities(clean))
        };
    }
    match filter.allowed_repos.as_ref() {
        None => Some(ResolvedRepoScope::Unrestricted),
        Some(set) => {
            let clean: Vec<String> = set
                .iter()
                .map(|r| r.trim().to_ascii_lowercase())
                .filter(|r| !r.is_empty())
                .collect();
            if clean.is_empty() {
                None
            } else {
                Some(ResolvedRepoScope::Slugs(clean))
            }
        }
    }
}

fn push_filter_where(
    qb: &mut QueryBuilder<Sqlite>,
    filter: &ListQualityScoresFilter,
    repo_scope: &ResolvedRepoScope,
) {
    qb.push(" WHERE 1 = 1");
    if let Some(ref since) = filter.since_iso {
        qb.push(" AND created_at >= ").push_bind(since.clone());
    }
    if let Some(ref target_id) = filter.target_id {
        qb.push(" AND target_id = ").push_bind(target_id.clone());
    }
    if let Some(ref run_id) = filter.run_id {
        qb.push(" AND run_id = ").push_bind(run_id.clone());
    }
    if let Some(ref scorer_id) = filter.scorer_id {
        qb.push(" AND scorer_id = ").push_bind(scorer_id.clone());
    }
    if let Some(status) = filter.status {
        qb.push(" AND status = ")
            .push_bind(status.as_str().to_owned());
    }
    match repo_scope {
        ResolvedRepoScope::Unrestricted => {}
        ResolvedRepoScope::Slugs(repos) => {
            qb.push(" AND TRIM(repository) != '' AND LOWER(TRIM(repository)) IN (");
            let mut separated = qb.separated(", ");
            for repo in repos {
                separated.push_bind(repo.clone());
            }
            separated.push_unseparated(")");
        }
        ResolvedRepoScope::Identities(ids) => {
            qb.push(" AND TRIM(repository) != '' AND (");
            for (idx, (repo, auth)) in ids.iter().enumerate() {
                if idx > 0 {
                    qb.push(" OR ");
                }
                qb.push("(LOWER(TRIM(repository)) = ")
                    .push_bind(repo.clone())
                    .push(" AND LOWER(TRIM(forge_authority)) = ")
                    .push_bind(auth.clone())
                    .push(")");
            }
            qb.push(")");
        }
    }
}

/// Lists persisted post-run quality score records with fail-closed SQL repository
/// ACLs applied BEFORE `LIMIT`.
pub async fn list_quality_scores_sql(
    conn: &mut SqliteConnection,
    filter: &ListQualityScoresFilter,
) -> Result<Vec<QualityScoreRecord>> {
    if !has_table(conn, "post_run_quality_scores").await? {
        return Ok(Vec::new());
    }
    let Some(allowed_lower) = resolve_filter_repo_scope(filter) else {
        return Ok(Vec::new());
    };
    let limit = if filter.limit <= 0 {
        100
    } else {
        filter.limit.clamp(1, 500)
    };

    let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
        "SELECT id, target_id, repository, forge_authority, run_id, attempt, role, source_event,
                scorer_id, scorer_version, status, label, score, passing_score, passed,
                reason, evidence_state, evidence_refs_json,
                run_stage, work_type, coder_provider, coder_model,
                judge_provider, judge_model, prompt_version, checkout_sha,
                config_digest, worker_revision,
                judge_input_tokens, judge_output_tokens, judge_total_tokens,
                judge_cost_usd, judge_duration_ms, created_at
         FROM post_run_quality_scores",
    );
    push_filter_where(&mut qb, filter, &allowed_lower);
    qb.push(" ORDER BY created_at DESC, id DESC LIMIT ")
        .push_bind(limit);

    let rows = qb.build().fetch_all(&mut *conn).await.map_err(db_err)?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(parse_record_row(row)?);
    }
    Ok(out)
}

/// Computes an exact SQL-aggregated [`QualityScoreSummary`] over the entire matching
/// window (zero truncation limit, zero loading of `reason`/`evidence_refs_json`),
/// applying every predicate in `filter` including fail-closed `allowed_repos` /
/// forge-qualified `allowed_repo_identities`.
pub async fn quality_score_summary_filtered_sql(
    conn: &mut SqliteConnection,
    filter: &ListQualityScoresFilter,
) -> Result<Option<QualityScoreSummary>> {
    if !has_table(conn, "post_run_quality_scores").await? {
        return Ok(None);
    }
    let Some(allowed_lower) = resolve_filter_repo_scope(filter) else {
        return Ok(None);
    };

    let mut qb_overall: QueryBuilder<Sqlite> = QueryBuilder::new(
        "SELECT COUNT(*) AS total_evaluated,
                COALESCE(SUM(CASE WHEN status = 'scored' THEN 1 ELSE 0 END), 0) AS scored_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND passed = 1 THEN 1 ELSE 0 END), 0) AS passed_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND COALESCE(passed, 0) = 0 THEN 1 ELSE 0 END), 0) AS failed_count,
                COALESCE(SUM(CASE WHEN status = 'invalid' THEN 1 ELSE 0 END), 0) AS invalid_count,
                COALESCE(SUM(CASE WHEN status = 'unavailable' THEN 1 ELSE 0 END), 0) AS unavailable_count,
                COALESCE(SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END), 0) AS skipped_count,
                COALESCE(SUM(CASE WHEN evidence_state = 'missing' THEN 1 ELSE 0 END), 0) AS missing_evidence_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND score IS NOT NULL THEN score ELSE 0.0 END), 0.0) AS score_sum,
                COALESCE(SUM(CASE WHEN judge_total_tokens > 0 THEN judge_total_tokens ELSE 0 END), 0) AS judge_total_tokens,
                COALESCE(SUM(CASE WHEN judge_cost_usd > 0 THEN judge_cost_usd ELSE 0.0 END), 0.0) AS judge_reported_cost_usd,
                COALESCE(SUM(CASE WHEN judge_cost_usd > 0 THEN 1 ELSE 0 END), 0) AS scores_with_reported_cost
         FROM post_run_quality_scores",
    );
    push_filter_where(&mut qb_overall, filter, &allowed_lower);
    let overall_row = qb_overall
        .build()
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;

    let total_evaluated = overall_row
        .try_get::<i64, _>("total_evaluated")
        .map_err(db_err)?
        .max(0) as u64;
    if total_evaluated == 0 {
        return Ok(None);
    }
    let scored_count = overall_row
        .try_get::<i64, _>("scored_count")
        .map_err(db_err)?
        .max(0) as u64;
    let passed_count = overall_row
        .try_get::<i64, _>("passed_count")
        .map_err(db_err)?
        .max(0) as u64;
    let failed_count = overall_row
        .try_get::<i64, _>("failed_count")
        .map_err(db_err)?
        .max(0) as u64;
    let invalid_count = overall_row
        .try_get::<i64, _>("invalid_count")
        .map_err(db_err)?
        .max(0) as u64;
    let unavailable_count = overall_row
        .try_get::<i64, _>("unavailable_count")
        .map_err(db_err)?
        .max(0) as u64;
    let skipped_count = overall_row
        .try_get::<i64, _>("skipped_count")
        .map_err(db_err)?
        .max(0) as u64;
    let missing_evidence_count = overall_row
        .try_get::<i64, _>("missing_evidence_count")
        .map_err(db_err)?
        .max(0) as u64;
    let score_sum: f64 = overall_row.try_get("score_sum").map_err(db_err)?;
    let judge_total_tokens = overall_row
        .try_get::<i64, _>("judge_total_tokens")
        .map_err(db_err)?
        .max(0) as u64;
    let judge_reported_cost_usd: f64 = overall_row
        .try_get("judge_reported_cost_usd")
        .map_err(db_err)?;
    let scores_with_reported_cost = overall_row
        .try_get::<i64, _>("scores_with_reported_cost")
        .map_err(db_err)?
        .max(0) as u64;

    let mut qb_scorer: QueryBuilder<Sqlite> = QueryBuilder::new(
        "SELECT scorer_id, scorer_version,
                COUNT(*) AS total_evaluated,
                COALESCE(SUM(CASE WHEN status = 'scored' THEN 1 ELSE 0 END), 0) AS scored_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND passed = 1 THEN 1 ELSE 0 END), 0) AS passed_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND COALESCE(passed, 0) = 0 THEN 1 ELSE 0 END), 0) AS failed_count,
                COALESCE(SUM(CASE WHEN status = 'invalid' THEN 1 ELSE 0 END), 0) AS invalid_count,
                COALESCE(SUM(CASE WHEN status = 'unavailable' THEN 1 ELSE 0 END), 0) AS unavailable_count,
                COALESCE(SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END), 0) AS skipped_count,
                COALESCE(SUM(CASE WHEN evidence_state = 'missing' THEN 1 ELSE 0 END), 0) AS missing_evidence_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND score IS NOT NULL THEN score ELSE 0.0 END), 0.0) AS score_sum,
                COALESCE(SUM(CASE WHEN judge_total_tokens > 0 THEN judge_total_tokens ELSE 0 END), 0) AS judge_total_tokens,
                COALESCE(SUM(CASE WHEN judge_cost_usd > 0 THEN judge_cost_usd ELSE 0.0 END), 0.0) AS judge_reported_cost_usd,
                COALESCE(SUM(CASE WHEN judge_cost_usd > 0 THEN 1 ELSE 0 END), 0) AS scores_with_reported_cost
         FROM post_run_quality_scores",
    );
    push_filter_where(&mut qb_scorer, filter, &allowed_lower);
    qb_scorer
        .push(" GROUP BY scorer_id, scorer_version ORDER BY scorer_id ASC, scorer_version ASC");
    let scorer_rows = qb_scorer
        .build()
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    let mut by_scorer = Vec::with_capacity(scorer_rows.len());
    for row in scorer_rows {
        let sc = row
            .try_get::<i64, _>("scored_count")
            .map_err(db_err)?
            .max(0) as u64;
        let pc = row
            .try_get::<i64, _>("passed_count")
            .map_err(db_err)?
            .max(0) as u64;
        let ssum: f64 = row.try_get("score_sum").map_err(db_err)?;
        by_scorer.push(QualityScorerTrendRow {
            scorer_id: row.try_get("scorer_id").map_err(db_err)?,
            scorer_version: row.try_get("scorer_version").map_err(db_err)?,
            total_evaluated: row
                .try_get::<i64, _>("total_evaluated")
                .map_err(db_err)?
                .max(0) as u64,
            scored_count: sc,
            passed_count: pc,
            failed_count: row
                .try_get::<i64, _>("failed_count")
                .map_err(db_err)?
                .max(0) as u64,
            invalid_count: row
                .try_get::<i64, _>("invalid_count")
                .map_err(db_err)?
                .max(0) as u64,
            unavailable_count: row
                .try_get::<i64, _>("unavailable_count")
                .map_err(db_err)?
                .max(0) as u64,
            skipped_count: row
                .try_get::<i64, _>("skipped_count")
                .map_err(db_err)?
                .max(0) as u64,
            missing_evidence_count: row
                .try_get::<i64, _>("missing_evidence_count")
                .map_err(db_err)?
                .max(0) as u64,
            pass_rate: (sc > 0).then(|| pc as f64 / sc as f64),
            mean_score: (sc > 0).then(|| ssum / sc as f64),
            judge_total_tokens: row
                .try_get::<i64, _>("judge_total_tokens")
                .map_err(db_err)?
                .max(0) as u64,
            judge_reported_cost_usd: row.try_get("judge_reported_cost_usd").map_err(db_err)?,
            scores_with_reported_cost: row
                .try_get::<i64, _>("scores_with_reported_cost")
                .map_err(db_err)?
                .max(0) as u64,
        });
    }

    let mut qb_target: QueryBuilder<Sqlite> = QueryBuilder::new(
        "SELECT target_id, repository,
                COALESCE(SUM(CASE WHEN status = 'scored' THEN 1 ELSE 0 END), 0) AS scored_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND passed = 1 THEN 1 ELSE 0 END), 0) AS passed_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND COALESCE(passed, 0) = 0 THEN 1 ELSE 0 END), 0) AS failed_count,
                COALESCE(SUM(CASE WHEN status = 'invalid' THEN 1 ELSE 0 END), 0) AS invalid_count,
                COALESCE(SUM(CASE WHEN status = 'unavailable' THEN 1 ELSE 0 END), 0) AS unavailable_count,
                COALESCE(SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END), 0) AS skipped_count,
                COALESCE(SUM(CASE WHEN status = 'scored' AND score IS NOT NULL THEN score ELSE 0.0 END), 0.0) AS score_sum
         FROM post_run_quality_scores",
    );
    push_filter_where(&mut qb_target, filter, &allowed_lower);
    qb_target.push(" GROUP BY target_id, repository ORDER BY target_id ASC, repository ASC");
    let target_rows = qb_target
        .build()
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    let mut by_target = Vec::with_capacity(target_rows.len());
    for row in target_rows {
        let sc = row
            .try_get::<i64, _>("scored_count")
            .map_err(db_err)?
            .max(0) as u64;
        let pc = row
            .try_get::<i64, _>("passed_count")
            .map_err(db_err)?
            .max(0) as u64;
        let ssum: f64 = row.try_get("score_sum").map_err(db_err)?;
        by_target.push(TargetQualityScoreSummary {
            target_id: row.try_get("target_id").map_err(db_err)?,
            repository: row.try_get("repository").map_err(db_err)?,
            scored_count: sc,
            passed_count: pc,
            failed_count: row
                .try_get::<i64, _>("failed_count")
                .map_err(db_err)?
                .max(0) as u64,
            invalid_count: row
                .try_get::<i64, _>("invalid_count")
                .map_err(db_err)?
                .max(0) as u64,
            unavailable_count: row
                .try_get::<i64, _>("unavailable_count")
                .map_err(db_err)?
                .max(0) as u64,
            skipped_count: row
                .try_get::<i64, _>("skipped_count")
                .map_err(db_err)?
                .max(0) as u64,
            pass_rate: (sc > 0).then(|| pc as f64 / sc as f64),
            mean_score: (sc > 0).then(|| ssum / sc as f64),
        });
    }

    Ok(Some(QualityScoreSummary {
        schema_version: QUALITY_SCORE_SCHEMA_VERSION,
        total_evaluated,
        scored_count,
        passed_count,
        failed_count,
        invalid_count,
        unavailable_count,
        skipped_count,
        missing_evidence_count,
        pass_rate: (scored_count > 0).then(|| passed_count as f64 / scored_count as f64),
        mean_score: (scored_count > 0).then(|| score_sum / scored_count as f64),
        judge_total_tokens,
        judge_reported_cost_usd,
        scores_with_reported_cost,
        by_scorer,
        by_target,
    }))
}

/// Convenience wrapper for `/api/v1/digest` and `/api/v1/autonomy` window summaries.
pub async fn quality_score_summary_sql(
    conn: &mut SqliteConnection,
    since_iso: Option<&str>,
    target_id: Option<&str>,
    allowed_repos: Option<&BTreeSet<String>>,
) -> Result<Option<QualityScoreSummary>> {
    let filter = ListQualityScoresFilter {
        since_iso: since_iso.map(ToOwned::to_owned),
        target_id: target_id.map(ToOwned::to_owned),
        allowed_repos: allowed_repos.cloned(),
        ..Default::default()
    };
    quality_score_summary_filtered_sql(conn, &filter).await
}

/// Forge-qualified convenience wrapper for `/api/v1/digest` and `/api/v1/autonomy`.
pub async fn quality_score_summary_scoped_sql(
    conn: &mut SqliteConnection,
    since_iso: Option<&str>,
    target_id: Option<&str>,
    allowed_repos: Option<&BTreeSet<String>>,
    allowed_repo_identities: Option<&BTreeSet<(String, String)>>,
) -> Result<Option<QualityScoreSummary>> {
    let filter = ListQualityScoresFilter {
        since_iso: since_iso.map(ToOwned::to_owned),
        target_id: target_id.map(ToOwned::to_owned),
        allowed_repos: allowed_repos.cloned(),
        allowed_repo_identities: allowed_repo_identities.cloned(),
        ..Default::default()
    };
    quality_score_summary_filtered_sql(conn, &filter).await
}

/// Counts `dispatch_utc_day` judge dispatches (`dispatched = 1`), reported USD spend,
/// effective reserved+reported spend, and any unpriced+unreserved dispatches.
pub async fn daily_quality_scorer_usage_sql(
    conn: &mut SqliteConnection,
    target_id: &str,
    utc_day_prefix: &str,
) -> Result<DailyScorerUsage> {
    if !has_table(conn, "post_run_quality_scores").await? {
        return Ok(DailyScorerUsage::default());
    }
    let row = sqlx::query(
        "SELECT COUNT(*) AS cnt,
                COALESCE(SUM(CASE WHEN judge_cost_usd > 0 THEN judge_cost_usd ELSE 0.0 END), 0.0) AS reported_cost_usd,
                COALESCE(SUM(COALESCE(
                    CASE WHEN judge_cost_usd > 0 THEN judge_cost_usd ELSE NULL END,
                    CASE WHEN reserved_cost_usd > 0 THEN reserved_cost_usd ELSE NULL END,
                    0.0
                )), 0.0) AS effective_spend_usd,
                COALESCE(SUM(CASE WHEN judge_cost_usd IS NULL AND reserved_cost_usd IS NULL THEN 1 ELSE 0 END), 0) AS unpriced_unreserved
         FROM post_run_quality_scores
         WHERE target_id = ?
           AND dispatch_utc_day = ?
           AND dispatched = 1",
    )
    .bind(target_id.trim())
    .bind(utc_day_prefix.trim())
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    let cnt: i64 = row.try_get("cnt").map_err(db_err)?;
    let reported_cost_usd: f64 = row.try_get("reported_cost_usd").map_err(db_err)?;
    let effective_spend_usd: f64 = row.try_get("effective_spend_usd").map_err(db_err)?;
    let unpriced_unreserved: i64 = row.try_get("unpriced_unreserved").map_err(db_err)?;
    Ok(DailyScorerUsage {
        judge_invocations: cnt.max(0).min(u32::MAX as i64) as u32,
        reported_cost_usd: if reported_cost_usd.is_finite() && reported_cost_usd > 0.0 {
            reported_cost_usd
        } else {
            0.0
        },
        effective_spend_usd: if effective_spend_usd.is_finite() && effective_spend_usd > 0.0 {
            effective_spend_usd
        } else {
            0.0
        },
        unpriced_unreserved_dispatches: unpriced_unreserved.max(0).min(u32::MAX as i64) as u32,
    })
}

fn redact_unverified_url(text: &str, raw_url: &str) -> String {
    let needle = raw_url.trim();
    if needle.is_empty() || text.is_empty() {
        return text.to_owned();
    }
    let text_lc = text.to_ascii_lowercase();
    let needle_lc = needle.to_ascii_lowercase();
    if !text_lc.contains(&needle_lc) {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    while let Some(rel) = text_lc[cursor..].find(&needle_lc) {
        let start = cursor + rel;
        out.push_str(&text[cursor..start]);
        out.push_str("[redacted-unverified-url]");
        cursor = start + needle_lc.len();
    }
    out.push_str(&text[cursor..]);
    out
}

fn is_normalized_pr_repository(repo_lc: &str) -> bool {
    RepoPath::parse(repo_lc).is_some_and(|path| path.as_str() == repo_lc)
}

/// Loads recent terminal/settled runs for `target_id` that STILL have at least one
/// pending `(scorer_id, scorer_version)` in `rubric_keys` AND verified, non-conflicting
/// repository provenance matching `expected_repository` (filtering both before `LIMIT`
/// so already-scored or mismatched runs can never starve older eligible runs).
///
/// Fails closed (returns empty) on pre-0031 databases where `post_run_quality_scores`
/// does not exist so no judge turn is ever dispatched without durable storage.
pub async fn list_quality_scorer_candidates_sql(
    conn: &mut SqliteConnection,
    target_id: &str,
    expected_repository: &str,
    expected_forge_authority: Option<&str>,
    since_iso: &str,
    rubric_keys: &[(String, String)],
    limit: i64,
) -> Result<Vec<QualityScorerCandidate>> {
    let repo_lc = expected_repository.trim().to_ascii_lowercase();
    if repo_lc.is_empty()
        || rubric_keys.is_empty()
        || !has_table(conn, "runs").await?
        || !has_table(conn, "post_run_quality_scores").await?
    {
        return Ok(Vec::new());
    }
    let auth_lc = expected_forge_authority
        .map(|a| a.trim().to_ascii_lowercase())
        .filter(|a| {
            !a.is_empty()
                && !a.contains('@')
                && !a.contains('\0')
                && !a
                    .bytes()
                    .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        });
    let limit = limit.clamp(1, 200);
    let rubric_count = rubric_keys.len() as i64;
    let has_run_provenance = has_table(conn, "run_provenance").await?;
    let has_verification_phase_telemetry = has_table(conn, "verification_phase_telemetry").await?;
    let has_land_queue = has_table(conn, "land_queue").await?;
    let expected_rp_auth = auth_lc.clone().unwrap_or_default();

    // Only web targets use URL evidence before LIMIT. Local targets still need
    // the raw URL to redact it from the title and summary after selection.
    let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
        "WITH base_runs AS (
             SELECT r.id, r.target_id, r.identifier, r.title, r.stage, r.attempt,
                    r.pr_url, r.head, r.summary, r.created, r.updated",
    );
    if auth_lc.is_some() {
        qb.push(
            ",
                    CASE
                        WHEN r.pr_url IS NOT NULL
                             AND instr(CAST(r.pr_url AS BLOB), X'00') > 0
                        THEN 1
                        ELSE 0
                    END AS pr_has_nul,
                    trim(coalesce(r.pr_url, ''), ' ' || char(9, 10, 11, 12, 13)) AS pr_trim",
        );
    }
    qb.push(" FROM runs r WHERE r.target_id = ")
        .push_bind(target_id.trim().to_owned())
        .push(" AND r.updated >= ")
        .push_bind(since_iso.to_owned())
        .push(" AND r.stage IN ('merged', 'done', 'pr_open', 'failed', 'closed', 'interrupted', 'cancelled'))");
    let candidate_source = if let Some(authority) = auth_lc.as_deref() {
        let repo_char_len = repo_lc.chars().count() as i64;
        qb.push(",
         pr_stripped AS (
             SELECT b.*,
                    CASE
                        WHEN substr(b.pr_trim, 1, 8) = 'https://' THEN substr(b.pr_trim, 9)
                        WHEN substr(b.pr_trim, 1, 7) = 'http://' THEN substr(b.pr_trim, 8)
                        ELSE NULL
                    END AS without_scheme
             FROM base_runs b
         ),
         pr_before_qf AS (
             SELECT s.*,
                    CASE
                        WHEN s.without_scheme IS NULL THEN NULL
                        WHEN instr(s.without_scheme, '?') > 0 AND instr(s.without_scheme, '#') > 0
                        THEN substr(s.without_scheme, 1, min(instr(s.without_scheme, '?'), instr(s.without_scheme, '#')) - 1)
                        WHEN instr(s.without_scheme, '?') > 0
                        THEN substr(s.without_scheme, 1, instr(s.without_scheme, '?') - 1)
                        WHEN instr(s.without_scheme, '#') > 0
                        THEN substr(s.without_scheme, 1, instr(s.without_scheme, '#') - 1)
                        ELSE s.without_scheme
                    END AS before_qf
             FROM pr_stripped s
         ),
         pr_path AS (
             SELECT q.*,
                    CASE
                        WHEN q.before_qf IS NOT NULL AND instr(q.before_qf, '/') > 1
                        THEN lower(substr(q.before_qf, 1, instr(q.before_qf, '/') - 1))
                        ELSE NULL
                    END AS url_authority,
                    CASE
                        WHEN q.before_qf IS NOT NULL AND instr(q.before_qf, '/') > 1
                        THEN substr(q.before_qf, instr(q.before_qf, '/') + 1)
                        ELSE NULL
                    END AS url_path
             FROM pr_before_qf q
         ),
         pr_tail AS (
             SELECT p.*,
                    CASE
                        WHEN ")
            .push_bind(i64::from(is_normalized_pr_repository(&repo_lc)))
            .push(" = 0 OR p.url_path IS NULL OR p.url_authority IS NULL OR p.url_authority != ")
            .push_bind(authority)
            .push(" THEN NULL
                        WHEN lower(substr(p.url_path, 1, ")
            .push_bind(repo_char_len)
            .push(")) = ")
            .push_bind(repo_lc.clone())
            .push(" AND substr(p.url_path, ")
            .push_bind(repo_char_len + 1)
            .push(", 18) = '/-/merge_requests/'
                        THEN substr(p.url_path, ")
            .push_bind(repo_char_len + 19)
            .push(")
                        WHEN lower(substr(p.url_path, 1, ")
            .push_bind(repo_char_len)
            .push(")) = ")
            .push_bind(repo_lc.clone())
            .push(" AND substr(p.url_path, ")
            .push_bind(repo_char_len + 1)
            .push(", 7) = '/pulls/'
                        THEN substr(p.url_path, ")
            .push_bind(repo_char_len + 8)
            .push(")
                        WHEN lower(substr(p.url_path, 1, ")
            .push_bind(repo_char_len)
            .push(")) = ")
            .push_bind(repo_lc.clone())
            .push(" AND substr(p.url_path, ")
            .push_bind(repo_char_len + 1)
            .push(", 6) = '/pull/'
                        THEN substr(p.url_path, ")
            .push_bind(repo_char_len + 7)
            .push(")
                        ELSE NULL
                    END AS url_tail
             FROM pr_path p
         ),
         pr_num AS (
             SELECT t.*,
                    CASE
                        WHEN t.url_tail IS NULL THEN NULL
                        WHEN instr(t.url_tail, '/') > 0
                        THEN substr(t.url_tail, 1, instr(t.url_tail, '/') - 1)
                        ELSE t.url_tail
                    END AS pr_number_seg
             FROM pr_tail t
         ),
         pr_eval AS (
             SELECT n.*,
                    CASE
                        WHEN n.pr_has_nul = 0
                             AND n.pr_number_seg IS NOT NULL
                             AND n.pr_number_seg GLOB '[1-9]*'
                             AND NOT (n.pr_number_seg GLOB '*[^0-9]*')
                        THEN 1
                        ELSE 0
                    END AS pr_url_matches_repo
             FROM pr_num n
         )");
        "pr_eval"
    } else {
        "base_runs"
    };
    qb.push(
        " SELECT r.id, r.target_id, r.identifier, r.title, r.stage, r.attempt,
                r.pr_url, r.head, r.summary, r.created, r.updated FROM ",
    )
    .push(candidate_source)
    .push(" r WHERE ");

    // Require at least one positive provenance source BEFORE LIMIT:
    // - For web-forge targets, require forge-qualified evidence
    //   (`run_provenance` matching `(repository, forge_authority)` OR a verified matching PR URL)
    //   so slug-only legacy telemetry/land_queue/prior scores can never cross a same-slug
    //   forge reassignment.
    // - For local/non-web remotes, durable repository provenance
    //   authorizes the run while unverified PR URLs never qualify as positive provenance.
    if auth_lc.is_some() {
        qb.push("(");
        if has_run_provenance {
            qb.push("EXISTS (SELECT 1 FROM run_provenance rp WHERE rp.run_id = r.id AND lower(trim(rp.repository)) = ")
                .push_bind(repo_lc.clone())
                .push(" AND lower(trim(rp.forge_authority)) = ")
                .push_bind(expected_rp_auth.clone())
                .push(") OR ");
        }
        qb.push("r.pr_url_matches_repo = 1)");
    } else {
        qb.push("(");
        let mut wrote_pos = false;
        if has_run_provenance {
            qb.push("EXISTS (SELECT 1 FROM run_provenance rp WHERE rp.run_id = r.id AND lower(trim(rp.repository)) = ")
                .push_bind(repo_lc.clone())
                .push(" AND lower(trim(rp.forge_authority)) = ")
                .push_bind(expected_rp_auth.clone())
                .push(")");
            wrote_pos = true;
        }
        if has_verification_phase_telemetry {
            if wrote_pos {
                qb.push(" OR ");
            }
            qb.push("EXISTS (SELECT 1 FROM verification_phase_telemetry pt WHERE pt.run_id = r.id AND lower(trim(pt.repository)) = ")
                .push_bind(repo_lc.clone())
                .push(")");
            wrote_pos = true;
        }
        if has_land_queue {
            if wrote_pos {
                qb.push(" OR ");
            }
            qb.push("EXISTS (SELECT 1 FROM land_queue lq WHERE lq.run_id = r.id AND lower(trim(lq.repository)) = ")
                .push_bind(repo_lc.clone())
                .push(")");
            wrote_pos = true;
        }
        if wrote_pos {
            qb.push(" OR ");
        }
        qb.push("EXISTS (SELECT 1 FROM post_run_quality_scores pq WHERE pq.run_id = r.id AND lower(trim(pq.repository)) = ")
            .push_bind(repo_lc.clone())
            .push("))");
    }

    // Reject any run with disagreeing provenance in any durable table (including a
    // disagreeing creation-time forge authority). When a trusted web forge authority
    // is configured, also reject any non-empty PR URL that fails exact authority+repo
    // matching.
    if has_run_provenance {
        qb.push(" AND NOT EXISTS (SELECT 1 FROM run_provenance rp WHERE rp.run_id = r.id AND ((trim(rp.repository) != '' AND lower(trim(rp.repository)) != ")
            .push_bind(repo_lc.clone())
            .push(") OR lower(trim(rp.forge_authority)) != ")
            .push_bind(expected_rp_auth.clone())
            .push("))");
    }
    if has_verification_phase_telemetry {
        qb.push(" AND NOT EXISTS (SELECT 1 FROM verification_phase_telemetry pt WHERE pt.run_id = r.id AND pt.repository IS NOT NULL AND trim(pt.repository) != '' AND lower(trim(pt.repository)) != ")
            .push_bind(repo_lc.clone())
            .push(")");
    }
    if has_land_queue {
        qb.push(" AND NOT EXISTS (SELECT 1 FROM land_queue lq WHERE lq.run_id = r.id AND lq.repository IS NOT NULL AND trim(lq.repository) != '' AND lower(trim(lq.repository)) != ")
            .push_bind(repo_lc.clone())
            .push(")");
    }
    qb.push(" AND NOT EXISTS (SELECT 1 FROM post_run_quality_scores pq WHERE pq.run_id = r.id AND pq.repository IS NOT NULL AND trim(pq.repository) != '' AND lower(trim(pq.repository)) != ")
        .push_bind(repo_lc.clone())
        .push(")");
    if auth_lc.is_some() {
        qb.push(" AND r.pr_has_nul = 0 AND (r.pr_trim = '' OR r.pr_url_matches_repo = 1)");
    }

    // Filter runs that still have pending rubrics BEFORE applying LIMIT.
    qb.push(
        " AND (SELECT COUNT(*) FROM post_run_quality_scores q
               WHERE q.target_id = r.target_id
                 AND q.run_id = r.id
                 AND q.attempt = r.attempt
                 AND q.role = 'implement'
                 AND q.source_event = ('terminal:' || r.stage)
                 AND (",
    );
    for (idx, (sid, ver)) in rubric_keys.iter().enumerate() {
        if idx > 0 {
            qb.push(" OR ");
        }
        qb.push("(q.scorer_id = ")
            .push_bind(sid.clone())
            .push(" AND q.scorer_version = ")
            .push_bind(ver.clone())
            .push(")");
    }
    qb.push(")) < ")
        .push_bind(rubric_count)
        .push(" ORDER BY r.updated DESC, r.id DESC LIMIT ")
        .push_bind(limit);

    let rows = qb.build().fetch_all(&mut *conn).await.map_err(db_err)?;
    let mut accepted_rows = Vec::with_capacity(rows.len());
    for row in rows {
        if let Some(ref expected_auth) = auth_lc {
            let pr_url: Option<String> = row.try_get("pr_url").map_err(db_err)?;
            if !optional_pr_url_agrees(pr_url.as_deref(), &repo_lc, expected_auth) {
                continue;
            }
        }
        accepted_rows.push(row);
    }

    if accepted_rows.is_empty() {
        return Ok(Vec::new());
    }

    let has_coding_sessions = has_table(conn, "coding_sessions").await?;
    let has_session_usage = has_table(conn, "session_usage").await?;
    let has_rounds = has_table(conn, "rounds").await?;
    let has_transitions = has_table(conn, "run_transitions").await?;

    let mut candidates = Vec::with_capacity(accepted_rows.len());
    for row in accepted_rows {
        let run_id: String = row.try_get("id").map_err(db_err)?;
        let stage: String = row.try_get("stage").map_err(db_err)?;
        let attempt: i64 = row.try_get("attempt").map_err(db_err)?;
        let raw_pr_url: Option<String> = row.try_get("pr_url").map_err(db_err)?;
        let raw_title: String = row.try_get("title").map_err(db_err)?;
        let raw_summary: String = row.try_get("summary").map_err(db_err)?;
        // Exclude unverified PR URLs when the target has no trusted web forge authority
        // and redact any copy of that URL from prompt-bound title/summary text (such as
        // terminal PR settlement summaries) before discarding the field.
        let (pr_url, title, summary) = if auth_lc.is_some() {
            (raw_pr_url, raw_title, raw_summary)
        } else if let Some(ref unverified) = raw_pr_url {
            (
                None,
                redact_unverified_url(&raw_title, unverified),
                redact_unverified_url(&raw_summary, unverified),
            )
        } else {
            (None, raw_title, raw_summary)
        };
        let head_sha: Option<String> = row.try_get("head").map_err(db_err)?;
        let mut evidence_refs = vec![QualityEvidenceRef {
            kind: "run".to_owned(),
            ref_id: run_id.clone(),
            attempt: Some(attempt),
            role: Some("implement".to_owned()),
            turn_id: None,
            note: Some(format!("stage={stage}")),
        }];
        if let Some(ref url) = pr_url {
            if !url.trim().is_empty() {
                evidence_refs.push(QualityEvidenceRef {
                    kind: "pr".to_owned(),
                    ref_id: url.clone(),
                    attempt: Some(attempt),
                    role: None,
                    turn_id: None,
                    note: None,
                });
            }
        }
        candidates.push(QualityScorerCandidate {
            run_id,
            target_id: row.try_get("target_id").map_err(db_err)?,
            identifier: row.try_get("identifier").map_err(db_err)?,
            title,
            stage,
            attempt,
            pr_url,
            head_sha,
            summary,
            created: row.try_get("created").map_err(db_err)?,
            updated: row.try_get("updated").map_err(db_err)?,
            coder_session_id: None,
            coder_provider: None,
            coder_model: None,
            files_changed: None,
            insertions: None,
            deletions: None,
            tool_calls: None,
            tool_errors: None,
            repeated_file_reads: None,
            needs_owner_transitions: 0,
            review_round_count: 0,
            verifier_round_count: 0,
            verifier_fail_count: 0,
            evidence_refs,
            existing_scorers: BTreeSet::new(),
            provenance_repositories: BTreeSet::new(),
            provenance_forge_authorities: BTreeSet::new(),
        });
    }

    for candidate in &mut candidates {
        // Collect run-time repository & forge provenance from durable tables so
        // reassigning a target to a different repository or forge never exposes
        // historical run evidence under the new target's ACL.
        if has_run_provenance {
            let rp_rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT repository, forge_authority FROM run_provenance WHERE run_id = ? AND repository IS NOT NULL LIMIT 8",
            )
            .bind(&candidate.run_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for (repo, auth) in rp_rows {
                let clean = repo.trim();
                if !clean.is_empty() {
                    candidate.provenance_repositories.insert(clean.to_owned());
                }
                candidate
                    .provenance_forge_authorities
                    .insert(auth.trim().to_ascii_lowercase());
            }
        }
        if has_land_queue {
            let lq_repos: Vec<String> = sqlx::query_scalar(
                "SELECT DISTINCT repository FROM land_queue WHERE run_id = ? AND repository IS NOT NULL LIMIT 8",
            )
            .bind(&candidate.run_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for repo in lq_repos {
                let clean = repo.trim();
                if !clean.is_empty() {
                    candidate.provenance_repositories.insert(clean.to_owned());
                }
            }
        }
        if has_verification_phase_telemetry {
            let pt_repos: Vec<String> = sqlx::query_scalar(
                "SELECT DISTINCT repository FROM verification_phase_telemetry WHERE run_id = ? AND repository IS NOT NULL LIMIT 8",
            )
            .bind(&candidate.run_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for repo in pt_repos {
                let clean = repo.trim();
                if !clean.is_empty() {
                    candidate.provenance_repositories.insert(clean.to_owned());
                }
            }
        }
        let prior_score_repos: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT repository FROM post_run_quality_scores WHERE run_id = ? AND repository IS NOT NULL LIMIT 8",
        )
        .bind(&candidate.run_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for repo in prior_score_repos {
            let clean = repo.trim();
            if !clean.is_empty() {
                candidate.provenance_repositories.insert(clean.to_owned());
            }
        }

        // Strictly attempt-scoped coding_sessions lookup (never leak attempt 1 into attempt 2).
        if has_coding_sessions {
            if let Some(cs) = sqlx::query(
                "SELECT session, provider, model
                 FROM coding_sessions
                 WHERE run_id = ? AND attempt = ?
                 LIMIT 1",
            )
            .bind(&candidate.run_id)
            .bind(candidate.attempt)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?
            {
                let session: String = cs.try_get("session").map_err(db_err)?;
                let provider: String = cs.try_get("provider").map_err(db_err)?;
                let model: String = cs.try_get("model").map_err(db_err)?;
                if !session.trim().is_empty() {
                    candidate.evidence_refs.push(QualityEvidenceRef {
                        kind: "coding_session".to_owned(),
                        ref_id: session.clone(),
                        attempt: Some(candidate.attempt),
                        role: Some("implement".to_owned()),
                        turn_id: None,
                        note: None,
                    });
                    candidate.coder_session_id = Some(session);
                }
                if !provider.trim().is_empty() {
                    candidate.coder_provider = Some(provider);
                }
                if !model.trim().is_empty() {
                    candidate.coder_model = Some(model);
                }
            }
        }

        // Strictly attempt-scoped session_usage lookup.
        if has_session_usage {
            if let Some(su) = sqlx::query(
                "SELECT files_changed, insertions, deletions, tool_calls, tool_errors, repeated_file_reads
                 FROM session_usage
                 WHERE run_id = ? AND attempt = ? AND role = 'implement'
                 ORDER BY created_at DESC, id DESC
                 LIMIT 1",
            )
            .bind(&candidate.run_id)
            .bind(candidate.attempt)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?
            {
                candidate.files_changed = Some(
                    su.try_get::<i64, _>("files_changed")
                        .map_err(db_err)?
                        .max(0) as u64,
                );
                candidate.insertions = Some(
                    su.try_get::<i64, _>("insertions")
                        .map_err(db_err)?
                        .max(0) as u64,
                );
                candidate.deletions = Some(
                    su.try_get::<i64, _>("deletions")
                        .map_err(db_err)?
                        .max(0) as u64,
                );
                candidate.tool_calls = Some(
                    su.try_get::<i64, _>("tool_calls")
                        .map_err(db_err)?
                        .max(0) as u64,
                );
                candidate.tool_errors = Some(
                    su.try_get::<i64, _>("tool_errors")
                        .map_err(db_err)?
                        .max(0) as u64,
                );
                candidate.repeated_file_reads = Some(
                    su.try_get::<i64, _>("repeated_file_reads")
                        .map_err(db_err)?
                        .max(0) as u64,
                );
            }
        }

        // Uncapped attempt-scoped round counts, separate from the bounded citation list.
        if has_rounds {
            let counts = sqlx::query(
                "SELECT COALESCE(SUM(CASE WHEN kind LIKE '%review%' THEN 1 ELSE 0 END), 0) AS review_cnt,
                        COALESCE(SUM(CASE WHEN kind NOT LIKE '%review%' THEN 1 ELSE 0 END), 0) AS verifier_cnt,
                        COALESCE(SUM(CASE WHEN kind NOT LIKE '%review%' AND outcome IS NOT NULL AND outcome != 'pass' THEN 1 ELSE 0 END), 0) AS verifier_fail_cnt
                 FROM rounds
                 WHERE run_id = ? AND attempt = ?",
            )
            .bind(&candidate.run_id)
            .bind(candidate.attempt)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
            candidate.review_round_count = counts
                .try_get::<i64, _>("review_cnt")
                .map_err(db_err)?
                .max(0) as u64;
            candidate.verifier_round_count = counts
                .try_get::<i64, _>("verifier_cnt")
                .map_err(db_err)?
                .max(0) as u64;
            candidate.verifier_fail_count = counts
                .try_get::<i64, _>("verifier_fail_cnt")
                .map_err(db_err)?
                .max(0) as u64;

            let round_rows = sqlx::query(
                "SELECT id, attempt, kind, outcome
                 FROM rounds
                 WHERE run_id = ? AND attempt = ?
                 ORDER BY id DESC
                 LIMIT 16",
            )
            .bind(&candidate.run_id)
            .bind(candidate.attempt)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for rr in round_rows {
                let id: i64 = rr.try_get("id").map_err(db_err)?;
                let attempt: i64 = rr.try_get("attempt").map_err(db_err)?;
                let kind: String = rr.try_get("kind").map_err(db_err)?;
                let outcome: Option<String> = rr.try_get("outcome").map_err(db_err)?;
                if candidate.evidence_refs.len() < MAX_SCORE_EVIDENCE_REFS {
                    candidate.evidence_refs.push(QualityEvidenceRef {
                        kind: "round".to_owned(),
                        ref_id: format!("round-{id}"),
                        attempt: Some(attempt),
                        role: Some(kind),
                        turn_id: None,
                        note: outcome,
                    });
                }
            }
        }

        if has_transitions {
            let row = sqlx::query(
                "SELECT COUNT(*) AS cnt
                 FROM run_transitions
                 WHERE run_id = ?
                   AND stage IN ('needs_you', 'ready', 'publication_attention')",
            )
            .bind(&candidate.run_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
            let cnt: i64 = row.try_get("cnt").map_err(db_err)?;
            candidate.needs_owner_transitions = cnt.max(0) as u64;
        }

        let source_event = candidate.source_event();
        let existing = sqlx::query(
            "SELECT scorer_id, scorer_version
             FROM post_run_quality_scores
             WHERE target_id = ?
               AND run_id = ?
               AND attempt = ?
               AND role = 'implement'
               AND source_event = ?",
        )
        .bind(&candidate.target_id)
        .bind(&candidate.run_id)
        .bind(candidate.attempt)
        .bind(&source_event)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in existing {
            let sid: String = row.try_get("scorer_id").map_err(db_err)?;
            let ver: String = row.try_get("scorer_version").map_err(db_err)?;
            candidate.existing_scorers.insert((sid, ver));
        }
    }

    Ok(candidates)
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::forge::PrRef;
    use sqlx::Connection;

    #[test]
    fn normalized_pr_repository_matches_synthetic_url_gate() {
        for (raw, expected) in [
            (" \u{2003}Acme/ALPHA\t", true),
            ("org_1/repo.v2-3", true),
            ("acme/pulls", true),
            ("./..", true),
            ("", false),
            ("acme", false),
            ("/alpha", false),
            ("acme/", false),
            ("acme//alpha", false),
            ("acme/alpha/", false),
            ("acme/alpha/pull/2", false),
            ("acme/alpha/-/merge_requests/3", false),
            ("acme/alpha?x", false),
            ("acme/alpha#y", false),
            ("acme/a b", false),
            ("acme/a\0b", false),
            ("acme/café", false),
        ] {
            let repo_lc = raw.trim().to_ascii_lowercase();
            // Keep the old synthetic URL round trip independent of the direct slug check.
            let previous = PrRef::parse(&format!("https://example.com/{repo_lc}/pull/1"))
                .is_some_and(|pr| pr.repo().path().as_str() == repo_lc.as_str());
            assert_eq!(previous, expected, "synthetic URL for {raw:?}");
            assert_eq!(is_normalized_pr_repository(&repo_lc), previous, "{raw:?}");
        }
        assert!(!is_normalized_pr_repository("Acme/Alpha"));
    }

    async fn setup_db() -> sqlx::SqliteConnection {
        let mut conn = sqlx::SqliteConnection::connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        crate::MIGRATOR
            .run(&mut conn)
            .await
            .expect("run migrations");
        conn
    }

    fn base_req(id: &str, repo: &str, run_id: &str, scorer_id: &str) -> RecordQualityScoreRequest {
        RecordQualityScoreRequest {
            id: id.to_owned(),
            target_id: if repo.contains("beta") {
                "beta".to_owned()
            } else {
                "alpha".to_owned()
            },
            repository: repo.to_owned(),
            forge_authority: "github.com".to_owned(),
            run_id: run_id.to_owned(),
            attempt: 1,
            role: "implement".to_owned(),
            source_event: "terminal:merged".to_owned(),
            scorer_id: scorer_id.to_owned(),
            scorer_version: "v1".to_owned(),
            status: QualityScoreStatus::Scored,
            label: Some("good".to_owned()),
            score: Some(0.75),
            passing_score: 0.7,
            passed: Some(true),
            reason: Some("Minimal diff".to_owned()),
            evidence_state: EvidenceState::Complete,
            evidence_refs: vec![QualityEvidenceRef {
                kind: "run".to_owned(),
                ref_id: run_id.to_owned(),
                attempt: Some(1),
                role: Some("implement".to_owned()),
                turn_id: None,
                note: None,
            }],
            run_stage: "merged".to_owned(),
            work_type: Some("implement".to_owned()),
            coder_provider: Some("codex".to_owned()),
            coder_model: Some("gpt-5.4".to_owned()),
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            prompt_version: Some("v1".to_owned()),
            checkout_sha: Some("abc123".to_owned()),
            config_digest: None,
            worker_revision: None,
            judge_usage: JudgeUsage {
                input_tokens: Some(400),
                output_tokens: Some(80),
                total_tokens: Some(480),
                cost_usd: Some(0.012),
                duration_ms: Some(1500),
            },
        }
    }

    #[tokio::test]
    async fn atomic_claim_enforces_idempotency_spend_reservation_and_midnight_day_boundary() {
        let mut conn = setup_db().await;
        let day1 = OffsetDateTime::from_unix_timestamp(1_797_551_990).unwrap(); // 23:59:50Z
        let day2 = day1 + time::Duration::seconds(20); // next UTC day 00:00:10Z

        let c1 = claim_quality_score_dispatch_sql(
            &mut conn,
            &ClaimQualityScoreDispatchRequest {
                base: base_req("qs-c1", "acme/alpha", "run-1", "efficiency"),
                max_runs_per_day: 5,
                max_spend_usd_per_day: Some(0.40),
                max_cost_per_turn_usd: 0.25,
                judge_run_uuid: "00000000-0000-0000-0000-000000000001".to_owned(),
                judge_session_id: "00000000-0000-0000-0000-000000000011".to_owned(),
                lease_owner: "sweep-a".to_owned(),
                lease_ttl_secs: 120,
                schema_path: None,
            },
            day1,
        )
        .await
        .unwrap();
        assert!(matches!(
            c1,
            ClaimQualityScoreOutcome::Claimed {
                reserved_cost_usd: Some(c),
                ..
            } if (c - 0.25).abs() < 1e-9
        ));

        // Active lease protects the running claim from overlapping cleanup sweeps until lease expiry.
        assert!(
            list_pending_scorer_cleanups_sql(&mut conn, day1 + time::Duration::seconds(30), 50)
                .await
                .unwrap()
                .is_empty(),
            "active lease must fence overlapping sweep from stopping a healthy judge"
        );
        let expired =
            list_pending_scorer_cleanups_sql(&mut conn, day1 + time::Duration::seconds(121), 50)
                .await
                .unwrap();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].id, "qs-c1");

        // Overlapping duplicate claim on the same 7-field key is rejected atomically.
        let dup = claim_quality_score_dispatch_sql(
            &mut conn,
            &ClaimQualityScoreDispatchRequest {
                base: base_req("qs-c1-dup", "acme/alpha", "run-1", "efficiency"),
                max_runs_per_day: 5,
                max_spend_usd_per_day: Some(0.40),
                max_cost_per_turn_usd: 0.25,
                judge_run_uuid: "00000000-0000-0000-0000-000000000001".to_owned(),
                judge_session_id: "00000000-0000-0000-0000-000000000012".to_owned(),
                lease_owner: "sweep-b".to_owned(),
                lease_ttl_secs: 120,
                schema_path: None,
            },
            day1,
        )
        .await
        .unwrap();
        assert_eq!(dup, ClaimQualityScoreOutcome::AlreadyRecorded);

        // Even with missing telemetry (judge_cost_usd = NULL), reserved 0.25 leaves 0.15 < 0.25 turn max
        // so a second paid turn on day1 is skipped with daily_budget_exhausted.
        let c2 = claim_quality_score_dispatch_sql(
            &mut conn,
            &ClaimQualityScoreDispatchRequest {
                base: base_req("qs-c2", "acme/alpha", "run-2", "efficiency"),
                max_runs_per_day: 5,
                max_spend_usd_per_day: Some(0.40),
                max_cost_per_turn_usd: 0.25,
                judge_run_uuid: "00000000-0000-0000-0000-000000000002".to_owned(),
                judge_session_id: "00000000-0000-0000-0000-000000000022".to_owned(),
                lease_owner: "sweep-a".to_owned(),
                lease_ttl_secs: 120,
                schema_path: None,
            },
            day1,
        )
        .await
        .unwrap();
        assert!(matches!(
            c2,
            ClaimQualityScoreOutcome::Skipped { ref reason, .. } if reason == "daily_budget_exhausted"
        ));

        // After UTC midnight, day2 gets a fresh daily budget and admits run-3.
        let c3 = claim_quality_score_dispatch_sql(
            &mut conn,
            &ClaimQualityScoreDispatchRequest {
                base: base_req("qs-c3", "acme/alpha", "run-3", "efficiency"),
                max_runs_per_day: 5,
                max_spend_usd_per_day: Some(0.40),
                max_cost_per_turn_usd: 0.25,
                judge_run_uuid: "00000000-0000-0000-0000-000000000003".to_owned(),
                judge_session_id: "00000000-0000-0000-0000-000000000033".to_owned(),
                lease_owner: "sweep-a".to_owned(),
                lease_ttl_secs: 120,
                schema_path: None,
            },
            day2,
        )
        .await
        .unwrap();
        assert!(matches!(c3, ClaimQualityScoreOutcome::Claimed { .. }));
    }

    #[tokio::test]
    async fn acl_precedes_limit_summary_exceeds_5000_rows_and_filters_match() {
        let mut conn = setup_db().await;
        let base_ts = OffsetDateTime::from_unix_timestamp(1_797_500_000).unwrap();

        // Older authorized row + newer denied row: with limit=1 and allowed=["acme/alpha"],
        // the older authorized row MUST still be returned (ACL precedes LIMIT).
        record_quality_score_sql(
            &mut conn,
            &base_req("qs-old-ok", "acme/alpha", "run-ok", "efficiency"),
            base_ts,
        )
        .await
        .unwrap();
        record_quality_score_sql(
            &mut conn,
            &base_req("qs-new-denied", "acme/beta", "run-denied", "efficiency"),
            base_ts + time::Duration::seconds(60),
        )
        .await
        .unwrap();

        let allowed: BTreeSet<String> = ["acme/alpha".to_owned()].into_iter().collect();
        let rows = list_quality_scores_sql(
            &mut conn,
            &ListQualityScoresFilter {
                allowed_repos: Some(allowed.clone()),
                limit: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "qs-old-ok");

        // Empty allowlist fails closed for both list and summary.
        let empty = BTreeSet::new();
        assert!(list_quality_scores_sql(
            &mut conn,
            &ListQualityScoresFilter {
                allowed_repos: Some(empty.clone()),
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .is_empty());
        assert!(quality_score_summary_filtered_sql(
            &mut conn,
            &ListQualityScoresFilter {
                allowed_repos: Some(empty),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .is_none());

        // Bulk-insert 5,050 rows in a transaction and verify SQL summary counts every row (no 5,000 truncation).
        let stamp = format_utc_seconds(base_ts + time::Duration::seconds(120));
        sqlx::query("BEGIN").execute(&mut conn).await.unwrap();
        for idx in 0..5050 {
            sqlx::query(
                "INSERT INTO post_run_quality_scores (
                    id, target_id, repository, run_id, attempt, role, source_event,
                    scorer_id, scorer_version, status, label, score, passing_score, passed,
                    reason, evidence_state, evidence_refs_json, run_stage,
                    judge_total_tokens, judge_cost_usd, dispatched, dispatch_utc_day, created_at
                 ) VALUES (
                    ?, 'alpha', 'acme/alpha', ?, 1, 'implement', 'terminal:merged',
                    'test_quality', 'v1', 'scored', 'excellent', 1.0, 0.7, 1,
                    'ok', 'complete', '[]', 'merged', 10, 0.001, 1, '2026-12-17', ?
                 )",
            )
            .bind(format!("bulk-{idx}"))
            .bind(format!("run-bulk-{idx}"))
            .bind(&stamp)
            .execute(&mut conn)
            .await
            .unwrap();
        }
        sqlx::query("COMMIT").execute(&mut conn).await.unwrap();

        let summary_all = quality_score_summary_filtered_sql(
            &mut conn,
            &ListQualityScoresFilter {
                allowed_repos: Some(allowed.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .expect("summary present");
        assert_eq!(summary_all.total_evaluated, 5051);
        assert_eq!(summary_all.scored_count, 5051);

        // Filter parity: scorer_id='efficiency' matches only the 1 efficiency row.
        let summary_eff = quality_score_summary_filtered_sql(
            &mut conn,
            &ListQualityScoresFilter {
                allowed_repos: Some(allowed),
                scorer_id: Some("efficiency".to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .expect("efficiency summary");
        assert_eq!(summary_eff.total_evaluated, 1);
        assert_eq!(summary_eff.scored_count, 1);
    }

    async fn seed_candidate(
        conn: &mut SqliteConnection,
        id: &str,
        url: Option<&str>,
        updated: i64,
    ) {
        let stamp = format_utc_seconds(OffsetDateTime::from_unix_timestamp(updated).unwrap());
        let text = url.unwrap_or_default().trim();
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage,
                               created, updated, target_id, summary, pr_url)
             VALUES (?1, 1, ?1, ?2, '', ?1, 'merged', ?3, ?3, 'alpha', ?4, ?5)",
        )
        .bind(id)
        .bind(format!("Title {text}"))
        .bind(stamp)
        .bind(format!("Summary {}", text.to_ascii_lowercase()))
        .bind(url)
        .execute(conn)
        .await
        .unwrap();
    }

    async fn candidates(
        conn: &mut SqliteConnection,
        authority: Option<&str>,
        limit: i64,
    ) -> Vec<QualityScorerCandidate> {
        list_quality_scorer_candidates_sql(
            conn,
            "alpha",
            "acme/alpha",
            authority,
            &format_utc_seconds(OffsetDateTime::UNIX_EPOCH),
            &[("efficiency".to_owned(), "v1".to_owned())],
            limit,
        )
        .await
        .unwrap()
    }

    async fn web_candidate_fixture(authority: &str) -> SqliteConnection {
        let mut conn = setup_db().await;
        // The older rows tie on updated. The id tie-break puts c before a.
        for (id, stamp) in [("a", 1), ("c", 1), ("b", 2)] {
            seed_candidate(&mut conn, id, None, stamp).await;
            record_run_repository_sql(
                &mut conn,
                id,
                "alpha",
                "Acme/Alpha",
                Some(authority),
                OffsetDateTime::UNIX_EPOCH,
            )
            .await
            .unwrap();
        }
        conn
    }

    async fn assert_web_limits(
        conn: &mut SqliteConnection,
        authority: &str,
        url: Option<&str>,
        expected: [&[&str]; 2],
    ) {
        sqlx::query("UPDATE runs SET pr_url = ? WHERE id = 'b'")
            .bind(url)
            .execute(&mut *conn)
            .await
            .unwrap();
        for (limit, ids) in [1, 2].into_iter().zip(expected) {
            let rows = candidates(conn, Some(authority), limit).await;
            let actual: Vec<_> = rows.iter().map(|row| row.run_id.as_str()).collect();
            assert_eq!(actual, ids, "{url:?}, limit {limit}");
            if let Some(row) = rows.iter().find(|row| row.run_id == "b") {
                assert_eq!(row.pr_url.as_deref(), url);
            }
        }
    }

    #[tokio::test]
    async fn candidates_distinguish_url_exclusion_from_post_limit_rejection() {
        let mut conn = web_candidate_fixture("github.com").await;
        // Observed results at limits 1 and 2. SQL trims ASCII whitespace and accepts
        // unbounded decimal digits. A later u64 parse can drop a row without refilling.
        let accepted: [&[&str]; 2] = [&["b"], &["b", "c"]];
        let excluded: [&[&str]; 2] = [&["c"], &["c", "a"]];
        let overflow: [&[&str]; 2] = [&[], &["c"]];
        assert_web_limits(&mut conn, "github.com", None, accepted).await;
        for (url, expected) in [
            ("", accepted),
            (" \t\n\u{b}\u{c}\r", accepted),
            ("\u{b}https://github.com/acme/alpha/pull/1\u{b}", accepted),
            ("\t https://GitHub.com/Acme/Alpha/pull/1 \r\n", accepted),
            (
                "https://github.com/acme/alpha/pull/18446744073709551615",
                accepted,
            ),
            (
                "https://github.com/acme/alpha/pull/18446744073709551616",
                overflow,
            ),
            (
                "http://GitHub.com/Acme/Alpha/pulls/18446744073709551616/files?x#y",
                overflow,
            ),
            ("http://github.com/acme/alpha/pulls/3/files?x#y", accepted),
            (
                "https://github.com/acme/alpha/-/merge_requests/4#note",
                accepted,
            ),
            ("https://github.com/acme/alpha/pull/5?query#note", accepted),
            ("\u{a0}https://github.com/acme/alpha/pull/1", excluded),
            ("https://github.com/acme/alpha/pull/1\u{2003}", excluded),
            ("\u{a0}", excluded),
            ("https://github.com/acme/alpha/pull/0", excluded),
            ("https://github.com/acme/alpha/pull/01", excluded),
            ("https://github.com/acme/alpha/pull/1x", excluded),
            ("https://github.com/acme/alpha/pull/1?x\0", excluded),
            ("https://github.com/acme/alpha/Pull/1", excluded),
            ("HTTPS://github.com/acme/alpha/pull/1", excluded),
            ("https://github.com/acme/other/pull/1", excluded),
            ("https://other.example/acme/alpha/pull/1", excluded),
        ] {
            assert_web_limits(&mut conn, "github.com", Some(url), expected).await;
        }
    }

    #[tokio::test]
    async fn candidates_matching_nbsp_authority_consumes_a_slot_before_rejection() {
        // The expected authority filter checks ASCII whitespace. A matching internal
        // NBSP survives SQL, then ForgeAuthority rejects it after LIMIT.
        let authority = "git\u{a0}hub.com";
        let mut conn = web_candidate_fixture(authority).await;
        let url = "https://git\u{a0}hub.com/acme/alpha/-/merge_requests/4#note";
        assert!(PrRef::parse(url).is_none());
        assert_web_limits(&mut conn, authority, Some(url), [&[], &["c"]]).await;

        // A different host is excluded before LIMIT, leaving both older rows.
        let other = "https://github.com/acme/alpha/-/merge_requests/4#note";
        assert_web_limits(&mut conn, authority, Some(other), [&["c"], &["c", "a"]]).await;
    }

    #[tokio::test]
    async fn candidates_distinguish_web_and_local_provenance_and_url_evidence() {
        let mut conn = setup_db().await;
        let raw = " https://GitHub.com/Acme/Alpha/pull/7/?X#Y\t";
        for (id, url) in [
            ("url", Some(raw)),
            ("missing", None),
            ("web", None),
            ("local", Some(raw)),
            ("other-forge", Some(raw)),
            ("queue", None),
            ("phase", None),
            ("score", None),
            ("phase-conflict", Some(raw)),
            ("queue-conflict", Some(raw)),
            ("score-conflict", Some(raw)),
        ] {
            seed_candidate(&mut conn, id, url, 1).await;
        }
        let now = OffsetDateTime::UNIX_EPOCH;
        for (id, authority) in [
            ("web", Some("github.com")),
            ("local", None),
            ("other-forge", Some("other.example")),
        ] {
            record_run_repository_sql(&mut conn, id, "alpha", "acme/alpha", authority, now)
                .await
                .unwrap();
        }
        // Each conflict has a matching web URL and a matching local source, so only
        // the disagreeing durable record can exclude it from both result sets.
        sqlx::query(
            "INSERT INTO land_queue (run_id, repository, target_id, pr_number, pr_url, branch,
                                     base_branch, queued_head, state, queued_at, updated_at)
             SELECT id, CASE WHEN id = 'queue-conflict' THEN 'acme/other' ELSE 'Acme/Alpha' END,
                    'alpha', 7, ?, 'topic', 'main', 'h', 'merged', created, updated
             FROM runs WHERE id IN ('queue', 'queue-conflict', 'phase-conflict', 'other-forge')",
        )
        .bind(raw)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO verification_phase_telemetry
                (run_id, repository, target_id, source, tier, stage_key, phase_name, outcome, recorded_at)
             SELECT id, CASE WHEN id = 'phase-conflict' THEN 'acme/other' ELSE 'acme/alpha' END,
                    'alpha', 'pipeline', 'full', 'test', 'unit', 'passed', updated
             FROM runs WHERE id IN ('phase', 'phase-conflict', 'queue-conflict', 'score-conflict')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        // A different rubric supplies legacy repository evidence without satisfying efficiency.
        for (id, repo) in [("score", "acme/alpha"), ("score-conflict", "acme/other")] {
            let prior = base_req(id, repo, id, "quality");
            record_quality_score_sql(&mut conn, &prior, now)
                .await
                .unwrap();
        }

        for (authority, expected) in [
            (Some("github.com"), &["web", "url"][..]),
            (None, &["score", "queue", "phase", "local"][..]),
        ] {
            let rows = candidates(&mut conn, authority, 20).await;
            let ids: Vec<_> = rows.iter().map(|row| row.run_id.as_str()).collect();
            assert_eq!(ids, expected, "{authority:?}");
            for row in rows {
                let urls: Vec<_> = row
                    .evidence_refs
                    .iter()
                    .filter(|reference| reference.kind == "pr")
                    .map(|reference| reference.ref_id.as_str())
                    .collect();
                if row.run_id == "url" {
                    assert_eq!(row.pr_url.as_deref(), Some(raw));
                    assert_eq!(urls, [raw]);
                    assert_eq!(row.title, format!("Title {}", raw.trim()));
                    assert_eq!(
                        row.summary,
                        format!("Summary {}", raw.trim().to_ascii_lowercase())
                    );
                } else {
                    assert_eq!(row.pr_url, None);
                    assert!(urls.is_empty());
                }
                if row.run_id == "local" {
                    assert_eq!(row.title, "Title [redacted-unverified-url]");
                    assert_eq!(row.summary, "Summary [redacted-unverified-url]");
                }
            }
        }
    }

    #[tokio::test]
    async fn candidates_filter_local_conflicts_before_limit_and_redact_unverified_urls() {
        for raw in [
            "https://GitHub.com/Acme/Alpha/pull/invalid",
            "https://GitHub.com/Acme/Alpha/pull/18446744073709551616",
        ] {
            let mut conn = setup_db().await;
            let now = OffsetDateTime::UNIX_EPOCH;
            for (id, url, stamp) in [("older", Some(raw), 1), ("newer", None, 2)] {
                seed_candidate(&mut conn, id, url, stamp).await;
                record_run_repository_sql(&mut conn, id, "alpha", "acme/alpha", None, now)
                    .await
                    .unwrap();
            }
            let initial = candidates(&mut conn, None, 1).await;
            assert_eq!(initial.len(), 1);
            assert_eq!(initial[0].run_id, "newer");

            // A different rubric conflicts with the newer run's creation provenance
            // while leaving the requested efficiency rubric pending.
            let prior = base_req("prior", "acme/other", "newer", "quality");
            record_quality_score_sql(&mut conn, &prior, now)
                .await
                .unwrap();

            let rows = candidates(&mut conn, None, 1).await;
            assert_eq!(rows.len(), 1, "{raw}");
            let row = &rows[0];
            assert_eq!(row.run_id, "older");
            assert_eq!(row.pr_url, None);
            assert_eq!(row.title, "Title [redacted-unverified-url]");
            assert_eq!(row.summary, "Summary [redacted-unverified-url]");
            assert!(row
                .evidence_refs
                .iter()
                .all(|e| e.kind != "pr" && e.ref_id != raw));
        }
    }

    #[tokio::test]
    async fn candidates_select_pending_before_limit_and_scope_evidence_to_current_attempt() {
        let mut conn = setup_db().await;
        let base_ts = OffsetDateTime::from_unix_timestamp(1_797_500_000).unwrap();
        let since_iso = format_utc_seconds(base_ts - time::Duration::hours(1));

        // Seed 41 runs; mark the newest 40 already scored for ("efficiency", "v1").
        // With limit=40, the oldest (unscored) run #0 must still be returned (no starvation).
        for idx in 0..41 {
            let stamp = format_utc_seconds(base_ts + time::Duration::seconds(idx));
            let run_id = format!("run-{idx:02}");
            sqlx::query(
                "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, summary)
                 VALUES (?, ?, ?, 'T', '', ?, 'merged', 1, ?, ?, 'alpha', '')",
            )
            .bind(&run_id)
            .bind(idx)
            .bind(format!("A-{idx}"))
            .bind(format!("fp-{idx}"))
            .bind(&stamp)
            .bind(&stamp)
            .execute(&mut conn)
            .await
            .unwrap();
            record_run_repository_sql(
                &mut conn,
                &run_id,
                "alpha",
                "acme/alpha",
                Some("github.com"),
                base_ts + time::Duration::seconds(idx),
            )
            .await
            .unwrap();
            if idx >= 1 {
                record_quality_score_sql(
                    &mut conn,
                    &base_req(&format!("qs-{idx}"), "acme/alpha", &run_id, "efficiency"),
                    base_ts + time::Duration::seconds(idx),
                )
                .await
                .unwrap();
            }
        }
        let rubrics = vec![("efficiency".to_owned(), "v1".to_owned())];
        let cands = list_quality_scorer_candidates_sql(
            &mut conn,
            "alpha",
            "acme/alpha",
            Some("github.com"),
            &since_iso,
            &rubrics,
            40,
        )
        .await
        .unwrap();
        assert_eq!(cands.len(), 1);
        assert_eq!(cands[0].run_id, "run-00");

        // Attempt-scoping & uncapped round counts:
        // Create run-retry at attempt=2 with NO telemetry on attempt 2, rich telemetry on attempt 1,
        // and 20 verifier rounds on attempt 2 (plus 3 rounds on attempt 1).
        let stamp = format_utc_seconds(base_ts + time::Duration::seconds(100));
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, summary)
             VALUES ('run-retry', 999, 'A-999', 'Retry', '', 'fp-retry', 'failed', 2, ?, ?, 'alpha', '')",
        )
        .bind(&stamp)
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        record_run_repository_sql(
            &mut conn,
            "run-retry",
            "alpha",
            "acme/alpha",
            Some("github.com"),
            base_ts + time::Duration::seconds(100),
        )
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline)
             VALUES ('run-retry', 1, 'sess-att1', 'b', '', 'codex', 'gpt-5.4', '{}', 0)",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, files_changed, insertions, deletions, created_at)
             VALUES ('su-att1', 'alpha', 'run-retry', 1, 'implement', 'codex', 'gpt-5.4', 3, 40, 10, ?)",
        )
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        for r in 1..=3 {
            sqlx::query(
                "INSERT INTO rounds (run_id, attempt, round, kind, outcome) VALUES ('run-retry', 1, ?, 'full', 'fail')",
            )
            .bind(r)
            .execute(&mut conn)
            .await
            .unwrap();
        }
        for r in 1..=20 {
            sqlx::query(
                "INSERT INTO rounds (run_id, attempt, round, kind, outcome) VALUES ('run-retry', 2, ?, 'full', 'fail')",
            )
            .bind(r)
            .execute(&mut conn)
            .await
            .unwrap();
        }

        let cands2 = list_quality_scorer_candidates_sql(
            &mut conn,
            "alpha",
            "acme/alpha",
            Some("github.com"),
            &since_iso,
            &rubrics,
            40,
        )
        .await
        .unwrap();
        let retry_cand = cands2.iter().find(|c| c.run_id == "run-retry").unwrap();
        assert_eq!(retry_cand.attempt, 2);
        assert!(
            retry_cand.coder_session_id.is_none(),
            "must not leak attempt 1 session into attempt 2"
        );
        assert!(
            retry_cand.files_changed.is_none(),
            "must not leak attempt 1 usage into attempt 2"
        );
        assert_eq!(
            retry_cand.verifier_round_count, 20,
            "must count all 20 attempt-2 rounds uncapped and exclude attempt-1 rounds"
        );
        assert_eq!(retry_cand.verifier_fail_count, 20);
        assert!(retry_cand.evidence_refs.len() <= MAX_SCORE_EVIDENCE_REFS);
    }

    #[tokio::test]
    async fn stale_owner_delayed_finalize_is_rejected_after_recovery_revokes_lease() {
        let mut conn = setup_db().await;
        let t0 = OffsetDateTime::from_unix_timestamp(1_797_600_000).unwrap();
        let t_expired = t0 + time::Duration::seconds(130);
        let t_late = t0 + time::Duration::seconds(140);

        // 1. Owner A claims a dispatch with a 120s lease.
        let claim = claim_quality_score_dispatch_sql(
            &mut conn,
            &ClaimQualityScoreDispatchRequest {
                base: base_req("qs-stale-1", "acme/alpha", "run-stale-1", "efficiency"),
                max_runs_per_day: 10,
                max_spend_usd_per_day: Some(5.0),
                max_cost_per_turn_usd: 0.25,
                judge_run_uuid: "00000000-0000-0000-0000-000000000101".to_owned(),
                judge_session_id: "00000000-0000-0000-0000-000000000201".to_owned(),
                lease_owner: "sweep-a".to_owned(),
                lease_ttl_secs: 120,
                schema_path: None,
            },
            t0,
        )
        .await
        .unwrap();
        assert!(matches!(claim, ClaimQualityScoreOutcome::Claimed { .. }));

        // 2. Lease expires; reconciler R atomically claims & revokes A's lease, then completes recovery.
        let claimed =
            claim_next_pending_scorer_cleanup_sql(&mut conn, "reconcile-r", t_expired, 30)
                .await
                .unwrap()
                .expect("expired claim must be picked up by reconciler");
        assert_eq!(claimed.id, "qs-stale-1");
        assert!(
            mark_scorer_cleanup_complete_sql(&mut conn, "qs-stale-1", "reconcile-r")
                .await
                .unwrap()
        );

        // 3. Paused owner A wakes up late and submits a Scored finalization with usage.
        // Because recovery revoked A's lease (and finalization requires exact lease_owner match,
        // never NULL), A MUST get StaleOwner and persisted status/usage/cleanup state MUST be unchanged.
        let outcome = finalize_quality_score_dispatch_sql(
            &mut conn,
            &FinalizeQualityScoreDispatchRequest {
                id: "qs-stale-1".to_owned(),
                lease_owner: "sweep-a".to_owned(),
                status: QualityScoreStatus::Scored,
                label: Some("excellent".to_owned()),
                score: Some(1.0),
                passing_score: 0.7,
                passed: Some(true),
                reason: Some("late overwrite attempt".to_owned()),
                evidence_refs: vec![],
                judge_usage: JudgeUsage {
                    input_tokens: Some(999),
                    output_tokens: Some(111),
                    total_tokens: Some(1110),
                    cost_usd: Some(0.15),
                    duration_ms: Some(5000),
                },
                cleanup_pending: true,
                cleanup_attempts: 0,
                next_cleanup_at_delay_secs: None,
            },
            t_late,
        )
        .await
        .unwrap();
        assert_eq!(outcome, FinalizeQualityScoreOutcome::StaleOwner);

        // Verify persisted state still reflects recovery, untouched by A.
        let rows = list_quality_scores_sql(
            &mut conn,
            &ListQualityScoresFilter {
                run_id: Some("run-stale-1".to_owned()),
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, QualityScoreStatus::Unavailable);
        assert_eq!(
            rows[0].reason.as_deref(),
            Some("interrupted_before_completion")
        );
        assert!(rows[0].label.is_none());
        assert!(rows[0].score.is_none());
        assert!(rows[0].judge_usage.input_tokens.is_none());
        assert!(rows[0].judge_usage.cost_usd.is_none());
        assert_eq!(
            count_all_pending_scorer_cleanups_sql(&mut conn)
                .await
                .unwrap(),
            0
        );
    }
}
