//! Schema-drift-tolerant, strictly read-only SQLite extraction via
//! [`sole_writer::ReadOnlyDatabase`].
//!
//! Enforces the privacy boundary at read time: `runs.instructions`, `runs.summary`,
//! `runs.task_spec`, `coding_sessions.bundle`, `rounds.detail`, `review_handles.reply`,
//! `eval_runs.summary_json`, `eval_runs.error_message`, `eval_trials.detail_json`,
//! `work_lessons.summary`, `work_lessons.file_path`, `work_lessons.issue_ref`,
//! raw logs, and secrets are NEVER selected from developer replicas.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::config::SourceBinding;
use anyhow::{ensure, Context, Result};
use order_up_core::digest::{build_activity_digest_from_map, ActivityDigest, FleetLandQueueItem};
use order_up_core::forge::PrRef;
use order_up_core::land_queue::LandQueueState;
use order_up_core::model::RunRow;
use order_up_core::test_health::{TestOutcome, TestOutcomeObservation};
use sole_writer::ReadOnlyDatabase;
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;

/// Sanitized non-sensitive row projected from `runs`.
#[derive(Debug, Clone)]
pub struct SanitizedRun {
    pub id: String,
    pub target_id: String,
    pub repository: Option<String>,
    pub identifier: String,
    pub title: String,
    pub stage: String,
    pub attempt: i64,
    pub created: String,
    pub updated: String,
    pub pr_url: Option<String>,
    pub cancel: i64,
    pub order_id: Option<String>,
}

/// Sanitized row projected from `run_transitions` / `delivery_events`.
#[derive(Debug, Clone)]
pub struct SanitizedTransition {
    pub run_id: String,
    pub attempt: i64,
    pub stage: String,
    pub stamp: String,
    pub pr_url: Option<String>,
    pub repository: Option<String>,
}

/// Sanitized row projected from `coding_sessions` (excludes `bundle` and `preferences`).
#[derive(Debug, Clone)]
pub struct SanitizedCodingSession {
    pub run_id: String,
    pub attempt: i64,
    pub provider: String,
    pub model: String,
    pub coder_family: Option<String>,
    pub repository: Option<String>,
}

/// Sanitized row projected from `rounds` (excludes `detail`).
#[derive(Debug, Clone)]
pub struct SanitizedRound {
    pub run_id: String,
    pub attempt: i64,
    pub round: i64,
    pub kind: String,
    pub started: Option<String>,
    pub finished: Option<String>,
    pub outcome: Option<String>,
    pub reviewer_provider: Option<String>,
    pub repository: Option<String>,
}

/// Sanitized row projected from `test_outcomes` (excludes raw logs / detail URLs if undesired;
/// keeps `detail_url` out of Parquet while retaining `TestOutcomeObservation` parity).
#[derive(Debug, Clone)]
pub struct SanitizedTestOutcome {
    pub repository: String,
    pub test_name: String,
    pub source: String,
    pub outcome: String,
    pub head: Option<String>,
    pub branch: Option<String>,
    pub run_id: Option<String>,
    pub observed_at: String,
}

/// Sanitized row projected from `land_queue`.
#[derive(Debug, Clone)]
pub struct SanitizedLandQueue {
    pub repository: String,
    pub target_id: String,
    pub pr_number: u64,
    pub pr_url: String,
    pub branch: String,
    pub base_branch: String,
    pub state: String,
    pub batch_id: Option<String>,
    pub run_id: Option<String>,
    pub queued_by: String,
    pub queued_at: String,
    pub updated_at: String,
}

/// Sanitized row projected from `delivery_rollouts`.
#[derive(Debug, Clone)]
pub struct SanitizedRollout {
    pub source: String,
    pub app: String,
    pub target: String,
    pub repository: String,
    pub branch: String,
    pub environment: String,
    pub revision: String,
    pub started: Option<f64>,
    pub finished: Option<f64>,
    pub duration: Option<f64>,
    pub observed: f64,
}

/// Sanitized row projected from `eval_runs` (excludes `summary_json` and `error_message`).
#[derive(Debug, Clone)]
pub struct SanitizedEvalRun {
    pub id: String,
    pub kind: String,
    pub suite_slug: String,
    pub title: String,
    pub status: String,
    pub trigger_source: String,
    pub baseline_provider: Option<String>,
    pub baseline_model: Option<String>,
    pub challenger_provider: Option<String>,
    pub challenger_model: Option<String>,
    pub target_id: Option<String>,
    pub repository: Option<String>,
    pub repeats: i64,
    pub total_trials: i64,
    pub passed_trials: i64,
    pub failed_trials: i64,
    pub error_trials: i64,
    pub false_holds: i64,
    pub defects_passed: i64,
    pub blocker_misses: i64,
    pub total_elapsed_ms: i64,
    pub total_tokens: i64,
    pub created_at: String,
    pub finished_at: Option<String>,
}

/// Sanitized row projected from `eval_trials` (excludes `detail_json`).
#[derive(Debug, Clone)]
pub struct SanitizedEvalTrial {
    pub id: String,
    pub eval_run_id: String,
    pub case_id: String,
    pub profile_id: String,
    pub provider: String,
    pub model: String,
    pub topology: Option<String>,
    pub repeat_index: i64,
    pub outcome: String,
    pub passed: i64,
    pub false_hold: i64,
    pub defect_passed: i64,
    pub expected_location_missed: Option<i64>,
    pub elapsed_ms: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub advisor_calls: i64,
    pub advisor_rescued: i64,
    pub created_at: String,
    pub repository: Option<String>,
}

/// Sanitized row projected from `work_lessons` (excludes `summary`, `file_path`,
/// `issue_ref`, and `pr_url`).
#[derive(Debug, Clone)]
pub struct SanitizedWorkLesson {
    pub id: String,
    pub target_id: String,
    pub repository: Option<String>,
    pub run_id: Option<String>,
    pub source_kind: String,
    pub explicitness: String,
    pub scope: String,
    pub rule_ref: Option<String>,
    pub repeat_violation: i64,
    pub deterministic_check_candidate: i64,
    pub created_at: String,
    pub consolidated_at: Option<String>,
}

/// Stage identities are local to this run. Never export command text or stage names.
#[derive(Debug, Clone)]
pub struct VerifierEvent {
    pub repository: String,
    pub run_id: String,
    pub attempt: i64,
    pub seq: i64,
    pub stamp: String,
    pub stage_key: i64,
    pub outcome: String,
}

/// Imported PR evidence omits the private issue reference.
#[derive(Debug, Clone)]
pub(crate) struct ImportedMerge {
    pub repository: String,
    pub url: String,
    pub merged_at: String,
}

/// Sanitized allowlisted usage & diff stats projected from `session_usage`
/// (excludes `efficiency_suggestions`, `efficiency_rating`, and any free text).
#[derive(Debug, Clone)]
pub struct SanitizedSessionUsage {
    pub id: String,
    pub run_id: String,
    pub attempt: i64,
    pub role: String,
    pub provider: String,
    pub model: String,
    pub total_tokens: i64,
    pub cost_usd: f64,
    pub duration_secs: f64,
    pub files_changed: i64,
    pub insertions: i64,
    pub deletions: i64,
    pub created_at: String,
    pub repository: String,
}

/// Sanitized human-intervention marker projected from `order_amendments` or
/// `pr_owner_feedback` (excludes amendment `detail`/`reason` and PR feedback text).
#[derive(Debug, Clone)]
pub struct SanitizedRunIntervention {
    pub run_id: String,
    pub kind: String,
    pub at: String,
    pub repository: String,
}

/// Sanitized non-overlapping sandbox duration (seconds) per run projected from
/// `execution_intervals`.
#[derive(Debug, Clone)]
pub struct SanitizedSandboxDuration {
    pub run_id: String,
    pub duration_secs: f64,
    pub repository: String,
}

/// Sanitized verification/review flags projected from `verification_receipts`
/// and `buzz_build_reviews` (no commit payloads or reviewer comments).
#[derive(Debug, Clone)]
pub struct SanitizedRunVerification {
    pub run_id: String,
    pub passed_expeditor: i64,
    pub review_recorded: i64,
    pub passed_sous_chef: i64,
    pub repository: String,
}

/// Live operational slice kept resident in RAM per developer for HTTP/SSE
/// digests, delivery evidence, timeline queries, and open-flake ACL checks.
#[derive(Debug, Clone)]
pub(crate) struct LiveReplicaSlice {
    pub dev_id: String,
    pub(crate) target_repositories: BTreeMap<String, String>,
    pub(crate) imported_merges: Vec<ImportedMerge>,
    pub(crate) timeline: BTreeMap<String, crate::timeline::History>,
    pub runs: Vec<SanitizedRun>,
    pub transitions: Vec<SanitizedTransition>,
    pub test_outcomes: Vec<SanitizedTestOutcome>,
    pub land_queue: Vec<SanitizedLandQueue>,
    pub rollouts: Vec<SanitizedRollout>,
    pub open_flake_issues: BTreeMap<(String, String), String>,
}

/// Historical Parquet-only analytics tables detached from [`LiveReplicaSlice`]
/// so [`crate::engine::FleetEngine`] can drop them from RAM immediately after
/// `flush_due_parquet` projects them to disk.
#[derive(Debug, Clone)]
pub(crate) struct WarehousePayload {
    pub coding_sessions: Vec<SanitizedCodingSession>,
    pub verifier_events: Vec<VerifierEvent>,
    pub rounds: Vec<SanitizedRound>,
    pub eval_runs: Vec<SanitizedEvalRun>,
    pub eval_trials: Vec<SanitizedEvalTrial>,
    pub work_lessons: Vec<SanitizedWorkLesson>,
    pub session_usage: Vec<SanitizedSessionUsage>,
    pub run_interventions: Vec<SanitizedRunIntervention>,
    pub sandbox_durations: Vec<SanitizedSandboxDuration>,
    pub run_verifications: Vec<SanitizedRunVerification>,
}

/// Complete sanitized extraction of one developer's replicated `runs.sqlite3`.
#[derive(Debug, Clone)]
pub struct ReplicaExtract {
    pub dev_id: String,
    pub(crate) target_repositories: BTreeMap<String, String>,
    pub(crate) imported_merges: Vec<ImportedMerge>,
    pub(crate) timeline: BTreeMap<String, crate::timeline::History>,
    pub runs: Vec<SanitizedRun>,
    pub transitions: Vec<SanitizedTransition>,
    pub coding_sessions: Vec<SanitizedCodingSession>,
    pub verifier_events: Vec<VerifierEvent>,
    pub rounds: Vec<SanitizedRound>,
    pub test_outcomes: Vec<SanitizedTestOutcome>,
    pub land_queue: Vec<SanitizedLandQueue>,
    pub rollouts: Vec<SanitizedRollout>,
    pub eval_runs: Vec<SanitizedEvalRun>,
    pub eval_trials: Vec<SanitizedEvalTrial>,
    pub work_lessons: Vec<SanitizedWorkLesson>,
    pub session_usage: Vec<SanitizedSessionUsage>,
    pub run_interventions: Vec<SanitizedRunIntervention>,
    pub sandbox_durations: Vec<SanitizedSandboxDuration>,
    pub run_verifications: Vec<SanitizedRunVerification>,
    pub open_flake_issues: BTreeMap<(String, String), String>,
}

impl ReplicaExtract {
    /// Splits the full extract into its resident live operational slice and its
    /// transient Parquet-only warehouse payload without cloning any rows.
    pub(crate) fn split(self) -> (LiveReplicaSlice, WarehousePayload) {
        let live = LiveReplicaSlice {
            dev_id: self.dev_id,
            target_repositories: self.target_repositories,
            imported_merges: self.imported_merges,
            timeline: self.timeline,
            runs: self.runs,
            transitions: self.transitions,
            test_outcomes: self.test_outcomes,
            land_queue: self.land_queue,
            rollouts: self.rollouts,
            open_flake_issues: self.open_flake_issues,
        };
        let warehouse = WarehousePayload {
            coding_sessions: self.coding_sessions,
            verifier_events: self.verifier_events,
            rounds: self.rounds,
            eval_runs: self.eval_runs,
            eval_trials: self.eval_trials,
            work_lessons: self.work_lessons,
            session_usage: self.session_usage,
            run_interventions: self.run_interventions,
            sandbox_durations: self.sandbox_durations,
            run_verifications: self.run_verifications,
        };
        (live, warehouse)
    }
}

impl LiveReplicaSlice {
    /// Build the live digest only from runs this viewer is authorized to see.
    pub(crate) fn build_digest(
        &self,
        now: OffsetDateTime,
        window_hours: u32,
        repos: &BTreeSet<String>,
    ) -> ActivityDigest {
        // Convert sanitized runs to non-sensitive RunRow shells (instructions/summary empty).
        let run_rows: Vec<RunRow> = self
            .runs
            .iter()
            .filter(|r| order_up_core::digest::repo_allowed(r.repository.as_deref(), Some(repos)))
            .map(|r| RunRow {
                id: r.id.clone(),
                issue_id: 0,
                identifier: r.identifier.clone(),
                title: r.title.clone(),
                instructions: String::new(),
                fingerprint: String::new(),
                stage: r.stage.clone(),
                attempt: r.attempt,
                created: r.created.clone(),
                updated: r.updated.clone(),
                head: None,
                tree: None,
                agent_id: None,
                summary: String::new(),
                pr_url: r.pr_url.clone(),
                cancel: r.cancel,
                base: None,
                target_id: r.target_id.clone(),
                profile_hash: String::new(),
                stage_id: String::new(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                published_head: None,
                published_branch: None,
                order_id: r.order_id.clone(),
            })
            .collect();

        build_activity_digest_from_map(
            &run_rows,
            &self.target_repositories,
            Some(&self.dev_id),
            None,
            now,
            window_hours,
            Some(repos),
        )
    }

    /// Appends authorized land-queue rows into `out`, filtering by `repos`
    /// before cloning any row fields.
    pub(crate) fn extend_land_queue_items_for(
        &self,
        repos: &BTreeSet<String>,
        out: &mut Vec<FleetLandQueueItem>,
    ) {
        out.extend(self.land_queue.iter().filter_map(|row| {
            if !order_up_core::digest::repo_allowed(Some(&row.repository), Some(repos)) {
                return None;
            }
            let state = LandQueueState::parse(&row.state)?;
            Some(FleetLandQueueItem {
                source: self.dev_id.clone(),
                repository: row.repository.clone(),
                pr_number: row.pr_number,
                pr_url: row.pr_url.clone(),
                branch: row.branch.clone(),
                base_branch: row.base_branch.clone(),
                state,
                batch_id: row.batch_id.clone(),
                run_id: row.run_id.clone(),
                queued_by: row.queued_by.clone(),
                queued_at: row.queued_at.clone(),
                updated_at: row.updated_at.clone(),
            })
        }));
    }

    /// Appends authorized test outcomes into `out`, filtering by `repos` before
    /// cloning any row fields and skipping unrecognized outcome strings.
    pub(crate) fn extend_test_observations_for(
        &self,
        repos: &BTreeSet<String>,
        out: &mut Vec<TestOutcomeObservation>,
    ) {
        out.extend(self.test_outcomes.iter().filter_map(|row| {
            if !order_up_core::digest::repo_allowed(Some(&row.repository), Some(repos)) {
                return None;
            }
            let outcome = TestOutcome::parse(&row.outcome)?;
            Some(TestOutcomeObservation {
                repository: row.repository.clone(),
                test_name: row.test_name.clone(),
                source: row.source.clone(),
                outcome,
                head: row.head.clone(),
                branch: row.branch.clone(),
                run_id: row.run_id.clone(),
                detail_url: None,
                observed_at: row.observed_at.clone(),
            })
        }));
    }
}

/// Opens a published developer snapshot strictly read-only via
/// [`sole_writer::ReadOnlyDatabase`] and extracts all sanitized fleet data while
/// gracefully tolerating missing tables and missing columns across schema versions.
pub async fn extract_replica(
    source: &SourceBinding,
    snapshot_path: &Path,
) -> Result<ReplicaExtract> {
    let ro = ReadOnlyDatabase::open(snapshot_path, 2)
        .await
        .with_context(|| {
            format!(
                "cannot open read-only replica for {} at {}",
                source.dev_id,
                snapshot_path.display()
            )
        })?;
    let mut conn = ro.readers().acquire().await?;
    let res = extract_from_conn(source, &mut conn).await;
    drop(conn);
    ro.close().await;
    res
}

pub(crate) async fn table_columns(
    conn: &mut SqliteConnection,
    table: &str,
) -> Result<BTreeSet<String>> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
    )
    .bind(table)
    .fetch_one(&mut *conn)
    .await?;
    if !exists {
        return Ok(BTreeSet::new());
    }
    // Table names passed here are strictly static literals from our extractor.
    let pragma = format!("PRAGMA table_info(\"{table}\")");
    let rows = sqlx::query(sqlx::AssertSqlSafe(pragma))
        .fetch_all(&mut *conn)
        .await?;
    let mut cols = BTreeSet::new();
    for row in rows {
        let name: String = row.try_get("name")?;
        cols.insert(name);
    }
    Ok(cols)
}

// The controller's settings and display aliases are untrusted. A PR URL
// may corroborate an operator binding, but cannot establish one.
fn matches_pr_url(repo: &str, url: Option<&str>) -> bool {
    url.filter(|s| !s.is_empty()).is_none_or(|s| {
        repo_from_github_pr_url(s).is_some_and(|slug| repo.eq_ignore_ascii_case(&slug))
    })
}

pub(crate) fn col_expr(cols: &BTreeSet<String>, name: &str, fallback_sql: &str) -> String {
    if cols.contains(name) {
        name.to_owned()
    } else {
        format!("{fallback_sql} AS {name}")
    }
}

pub(crate) async fn verify_identity(
    source: &SourceBinding,
    conn: &mut SqliteConnection,
) -> Result<()> {
    ensure!(
        table_columns(conn, "kitchen_identity")
            .await?
            .contains("kitchen_id"),
        "missing kitchen identity"
    );
    let identities: Vec<(i64, String)> =
        sqlx::query_as("SELECT id, kitchen_id FROM kitchen_identity LIMIT 2")
            .fetch_all(&mut *conn)
            .await?;
    ensure!(
        matches!(identities.as_slice(), [(1, kitchen)] if kitchen == &source.kitchen_id),
        "invalid kitchen identity"
    );

    Ok(())
}

async fn extract_from_conn(
    source: &SourceBinding,
    conn: &mut SqliteConnection,
) -> Result<ReplicaExtract> {
    verify_identity(source, conn).await?;

    // 1. runs (schema-drift tolerant for older DBs missing `order_id`, `cancel`, `target_id`, etc.)
    let mut runs = Vec::new();
    let mut run_repo_map: BTreeMap<String, String> = BTreeMap::new();
    let runs_cols = table_columns(conn, "runs").await?;
    if runs_cols.contains("id") && runs_cols.contains("stage") {
        let sql = format!(
            "SELECT id, {target_id}, {identifier}, {title}, stage, {attempt}, {created}, {updated}, {pr_url}, {cancel}, {order_id} FROM runs",
            target_id = col_expr(&runs_cols, "target_id", "''"),
            identifier = col_expr(&runs_cols, "identifier", "''"),
            title = col_expr(&runs_cols, "title", "''"),
            attempt = col_expr(&runs_cols, "attempt", "1"),
            created = col_expr(&runs_cols, "created", "''"),
            updated = col_expr(&runs_cols, "updated", "''"),
            pr_url = col_expr(&runs_cols, "pr_url", "NULL"),
            cancel = col_expr(&runs_cols, "cancel", "0"),
            order_id = col_expr(&runs_cols, "order_id", "NULL"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let id: String = row.try_get("id")?;
            let target_id: String = row.try_get("target_id")?;
            let pr_url: Option<String> = row.try_get("pr_url")?;
            let Some(repo) = source.target_repositories.get(&target_id) else {
                continue;
            };
            if !matches_pr_url(repo, pr_url.as_deref()) {
                continue;
            }
            ensure!(
                run_repo_map.insert(id.clone(), repo.clone()).is_none(),
                "ambiguous run identity"
            );
            let repository = Some(repo.clone());
            runs.push(SanitizedRun {
                id,
                target_id,
                repository,
                identifier: row.try_get("identifier")?,
                title: row.try_get("title")?,
                stage: row.try_get("stage")?,
                attempt: row.try_get("attempt")?,
                created: row.try_get("created")?,
                updated: row.try_get("updated")?,
                pr_url,
                cancel: row.try_get("cancel")?,
                order_id: row.try_get("order_id")?,
            });
        }
    }

    // 2. run_transitions + delivery_events (merged cleanly without duplicates)
    let mut transitions = Vec::new();
    let mut seen_transitions: BTreeSet<(String, i64, String, String)> = BTreeSet::new();
    let de_cols = table_columns(conn, "delivery_events").await?;
    if de_cols.contains("run_id") && de_cols.contains("stage") && de_cols.contains("stamp") {
        let sql = format!(
            "SELECT run_id, {attempt}, stage, stamp, {pr_url} FROM delivery_events WHERE stamp IS NOT NULL AND stamp != ''",
            attempt = col_expr(&de_cols, "attempt", "1"),
            pr_url = col_expr(&de_cols, "pr_url", "NULL"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let attempt: i64 = row.try_get("attempt")?;
            let stage: String = row.try_get("stage")?;
            let stamp: String = row.try_get("stamp")?;
            let pr_url: Option<String> = row.try_get("pr_url")?;
            let Some(repo) = run_repo_map.get(&run_id) else {
                continue;
            };
            // The same update writes a second row without a URL. Record the
            // identity even on rejection so that fallback cannot hide a conflict.
            let key = (run_id.clone(), attempt, stage.clone(), stamp.clone());
            if !seen_transitions.insert(key) || !matches_pr_url(repo, pr_url.as_deref()) {
                continue;
            }
            transitions.push(SanitizedTransition {
                run_id,
                attempt,
                stage,
                stamp,
                pr_url,
                repository: Some(repo.clone()),
            });
        }
    }
    let rt_cols = table_columns(conn, "run_transitions").await?;
    if rt_cols.contains("run_id") && rt_cols.contains("stage") && rt_cols.contains("stamp") {
        let sql = format!(
            "SELECT run_id, {attempt}, stage, stamp FROM run_transitions WHERE stamp IS NOT NULL AND stamp != ''",
            attempt = col_expr(&rt_cols, "attempt", "1"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let attempt: i64 = row.try_get("attempt")?;
            let stage: String = row.try_get("stage")?;
            let stamp: String = row.try_get("stamp")?;
            if seen_transitions.insert((run_id.clone(), attempt, stage.clone(), stamp.clone())) {
                let Some(repo) = run_repo_map.get(&run_id) else {
                    continue;
                };
                let repository = Some(repo.clone());
                transitions.push(SanitizedTransition {
                    run_id,
                    attempt,
                    stage,
                    stamp,
                    pr_url: None,
                    repository,
                });
            }
        }
    }

    // Compute an opaque per-run stage key inside SQLite. No free text
    // from the event payload crosses the replica extraction boundary.
    let mut verifier_events = Vec::new();
    let cols = table_columns(conn, "attempt_events").await?;
    if [
        "run_id",
        "attempt",
        "seq",
        "ts",
        "source",
        "kind",
        "status",
        "target",
        "tool_name",
    ]
    .iter()
    .all(|c| cols.contains(*c))
    {
        let rows = sqlx::query(
            "SELECT run_id, attempt, seq, ts,
                    dense_rank() OVER (PARTITION BY run_id ORDER BY tool_name, target) AS stage_key,
                    CASE WHEN status='replayed' THEN 'replay'
                         WHEN kind='stage_pass' THEN 'pass' ELSE 'fail' END AS outcome
             FROM attempt_events WHERE source='verifier'
               AND ((kind='stage_pass' AND status IN ('ok','replayed'))
                 OR (kind='stage_fail' AND status='fail'))
               AND attempt>0 AND seq>0 AND ts IS NOT NULL
               AND (status='replayed' OR (trim(tool_name)<>'' AND trim(target)<>''))",
        )
        .fetch_all(&mut *conn)
        .await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let Some(repository) = run_repo_map.get(&run_id) else {
                continue;
            };
            verifier_events.push(VerifierEvent {
                repository: repository.clone(),
                run_id,
                attempt: row.try_get("attempt")?,
                seq: row.try_get("seq")?,
                stamp: row.try_get("ts")?,
                stage_key: row.try_get("stage_key")?,
                outcome: row.try_get("outcome")?,
            });
        }
    }

    // 3. coding_sessions (strictly omitting `bundle` and `preferences`)
    let mut coding_sessions = Vec::new();
    let cs_cols = table_columns(conn, "coding_sessions").await?;
    if cs_cols.contains("run_id") && cs_cols.contains("provider") && cs_cols.contains("model") {
        let sql = format!(
            "SELECT run_id, {attempt}, provider, model, {coder_family} FROM coding_sessions",
            attempt = col_expr(&cs_cols, "attempt", "1"),
            coder_family = col_expr(&cs_cols, "coder_family", "NULL"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let Some(repo) = run_repo_map.get(&run_id) else {
                continue;
            };
            let repository = Some(repo.clone());
            coding_sessions.push(SanitizedCodingSession {
                run_id,
                attempt: row.try_get("attempt")?,
                provider: row.try_get("provider")?,
                model: row.try_get("model")?,
                coder_family: row.try_get("coder_family")?,
                repository,
            });
        }
    }

    // 4. rounds (strictly omitting `detail`)
    let mut rounds = Vec::new();
    let rnd_cols = table_columns(conn, "rounds").await?;
    if rnd_cols.contains("run_id") && rnd_cols.contains("kind") {
        let sql = format!(
            "SELECT run_id, {attempt}, {round}, kind, {started}, {finished}, {outcome}, {reviewer_provider} FROM rounds",
            attempt = col_expr(&rnd_cols, "attempt", "1"),
            round = col_expr(&rnd_cols, "round", "1"),
            started = col_expr(&rnd_cols, "started", "NULL"),
            finished = col_expr(&rnd_cols, "finished", "NULL"),
            outcome = col_expr(&rnd_cols, "outcome", "NULL"),
            reviewer_provider = col_expr(&rnd_cols, "reviewer_provider", "NULL"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let Some(repo) = run_repo_map.get(&run_id) else {
                continue;
            };
            let repository = Some(repo.clone());
            rounds.push(SanitizedRound {
                run_id,
                attempt: row.try_get("attempt")?,
                round: row.try_get("round")?,
                kind: row.try_get("kind")?,
                started: row.try_get("started")?,
                finished: row.try_get("finished")?,
                outcome: row.try_get("outcome")?,
                reviewer_provider: row.try_get("reviewer_provider")?,
                repository,
            });
        }
    }

    let matches_run = |repo: &str, run_id: Option<&str>| {
        run_id.is_none_or(|id| {
            run_repo_map
                .get(id)
                .is_some_and(|r| r.eq_ignore_ascii_case(repo))
        })
    };

    // 5. test_outcomes (optional table from migration 0004)
    let mut test_outcomes = Vec::new();
    let to_cols = table_columns(conn, "test_outcomes").await?;
    if to_cols.contains("repository")
        && to_cols.contains("test_name")
        && to_cols.contains("outcome")
    {
        let sql = format!(
            "SELECT repository, test_name, {source}, outcome, {head}, {branch}, {run_id}, {observed_at} FROM test_outcomes",
            source = col_expr(&to_cols, "source", "''"),
            head = col_expr(&to_cols, "head", "NULL"),
            branch = col_expr(&to_cols, "branch", "NULL"),
            run_id = col_expr(&to_cols, "run_id", "NULL"),
            observed_at = col_expr(&to_cols, "observed_at", "''"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let repository: String = row.try_get("repository")?;
            let run_id: Option<String> = row.try_get("run_id")?;
            if !source.allows(&repository) || !matches_run(&repository, run_id.as_deref()) {
                continue;
            }
            test_outcomes.push(SanitizedTestOutcome {
                repository,
                test_name: row.try_get("test_name")?,
                source: row.try_get("source")?,
                outcome: row.try_get("outcome")?,
                head: row.try_get("head")?,
                branch: row.try_get("branch")?,
                run_id,
                observed_at: row.try_get("observed_at")?,
            });
        }
    }

    // 6. land_queue (optional table from migration 0005)
    let mut land_queue = Vec::new();
    let lq_cols = table_columns(conn, "land_queue").await?;
    if lq_cols.contains("repository") && lq_cols.contains("pr_number") && lq_cols.contains("state")
    {
        let sql = format!(
            "SELECT repository, {target_id}, pr_number, {pr_url}, {branch}, {base_branch}, state, {batch_id}, {run_id}, {queued_by}, {queued_at}, {updated_at} FROM land_queue",
            target_id = col_expr(&lq_cols, "target_id", "''"),
            pr_url = col_expr(&lq_cols, "pr_url", "''"),
            branch = col_expr(&lq_cols, "branch", "''"),
            base_branch = col_expr(&lq_cols, "base_branch", "'main'"),
            batch_id = col_expr(&lq_cols, "batch_id", "NULL"),
            run_id = col_expr(&lq_cols, "run_id", "NULL"),
            queued_by = col_expr(&lq_cols, "queued_by", "''"),
            queued_at = col_expr(&lq_cols, "queued_at", "''"),
            updated_at = col_expr(&lq_cols, "updated_at", "''"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let pr_num: i64 = row.try_get("pr_number")?;
            if pr_num <= 0 {
                continue;
            }
            let target_id: String = row.try_get("target_id")?;
            let repository: String = row.try_get("repository")?;
            let pr_url: String = row.try_get("pr_url")?;
            let run_id: Option<String> = row.try_get("run_id")?;
            if !source
                .target_repositories
                .get(&target_id)
                .is_some_and(|r| r.eq_ignore_ascii_case(&repository))
                || !matches_run(&repository, run_id.as_deref())
                || !matches_pr_url(&repository, Some(&pr_url))
            {
                continue;
            }
            land_queue.push(SanitizedLandQueue {
                repository,
                target_id,
                pr_number: pr_num as u64,
                pr_url,
                branch: row.try_get("branch")?,
                base_branch: row.try_get("base_branch")?,
                state: row.try_get("state")?,
                batch_id: row.try_get("batch_id")?,
                run_id,
                queued_by: row.try_get("queued_by")?,
                queued_at: row.try_get("queued_at")?,
                updated_at: row.try_get("updated_at")?,
            });
        }
    }

    // 7. delivery_rollouts (optional)
    let mut rollouts = Vec::new();
    let dr_cols = table_columns(conn, "delivery_rollouts").await?;
    if dr_cols.contains("repository") && dr_cols.contains("environment") {
        let sql = format!(
            "SELECT {source}, {app}, {target}, repository, {branch}, environment, {revision}, {started}, {finished}, {duration}, {observed} FROM delivery_rollouts",
            source = col_expr(&dr_cols, "source", "''"),
            app = col_expr(&dr_cols, "app", "''"),
            target = col_expr(&dr_cols, "target", "''"),
            branch = col_expr(&dr_cols, "branch", "'main'"),
            revision = col_expr(&dr_cols, "revision", "''"),
            started = col_expr(&dr_cols, "started", "NULL"),
            finished = col_expr(&dr_cols, "finished", "NULL"),
            duration = col_expr(&dr_cols, "duration", "NULL"),
            observed = col_expr(&dr_cols, "observed", "0.0"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let repository: String = row.try_get("repository")?;
            if !source.allows(&repository) {
                continue;
            }
            rollouts.push(SanitizedRollout {
                source: row.try_get("source")?,
                app: row.try_get("app")?,
                target: row.try_get("target")?,
                repository,
                branch: row.try_get("branch")?,
                environment: row.try_get("environment")?,
                revision: row.try_get("revision")?,
                started: row.try_get("started")?,
                finished: row.try_get("finished")?,
                duration: row.try_get("duration")?,
                observed: row.try_get("observed")?,
            });
        }
    }

    // 8. pr_flake_proposals (optional: links flaky tests to open tracking issues)
    let mut open_flake_issues = BTreeMap::new();
    let pfp_cols = table_columns(conn, "pr_flake_proposals").await?;
    if pfp_cols.contains("source") && pfp_cols.contains("issue") {
        let rows = sqlx::query(
            "SELECT source, issue FROM pr_flake_proposals WHERE issue IS NOT NULL AND issue != ''",
        )
        .fetch_all(&mut *conn)
        .await?;
        for row in rows {
            let flake: String = row.try_get("source")?;
            let issue: String = row.try_get("issue")?;
            if let Some((repo, test_name)) = flake.split_once("::") {
                if !source.allows(repo) {
                    continue;
                }
                open_flake_issues.insert(
                    (
                        repo.trim().to_ascii_lowercase(),
                        test_name.trim().to_owned(),
                    ),
                    issue,
                );
            }
        }
    }

    // 9. eval_runs (optional table from migration 0010; omits `summary_json` and `error_message`)
    let mut eval_runs = Vec::new();
    let mut eval_run_repo_map: BTreeMap<String, Option<String>> = BTreeMap::new();
    let er_cols = table_columns(conn, "eval_runs").await?;
    // Fail closed if repository/target_id ACL scope columns are missing on a drifted table,
    // so repo-scoped runs can never be misclassified as synthetic repo-agnostic review evals.
    if er_cols.contains("id")
        && er_cols.contains("kind")
        && er_cols.contains("status")
        && er_cols.contains("repository")
        && er_cols.contains("target_id")
    {
        let sql = format!(
            "SELECT id, kind, {suite_slug}, {title}, status, {trigger_source}, \
                    {baseline_provider}, {baseline_model}, {challenger_provider}, {challenger_model}, \
                    {target_id}, {repository}, {repeats}, {total_trials}, {passed_trials}, \
                    {failed_trials}, {error_trials}, {false_holds}, {defects_passed}, \
                    {blocker_misses}, {total_elapsed_ms}, {total_tokens}, {created_at}, {finished_at} \
             FROM eval_runs",
            suite_slug = col_expr(&er_cols, "suite_slug", "''"),
            title = col_expr(&er_cols, "title", "''"),
            trigger_source = col_expr(&er_cols, "trigger_source", "'cli'"),
            baseline_provider = col_expr(&er_cols, "baseline_provider", "NULL"),
            baseline_model = col_expr(&er_cols, "baseline_model", "NULL"),
            challenger_provider = col_expr(&er_cols, "challenger_provider", "NULL"),
            challenger_model = col_expr(&er_cols, "challenger_model", "NULL"),
            target_id = col_expr(&er_cols, "target_id", "NULL"),
            repository = col_expr(&er_cols, "repository", "NULL"),
            repeats = col_expr(&er_cols, "repeats", "1"),
            total_trials = col_expr(&er_cols, "total_trials", "0"),
            passed_trials = col_expr(&er_cols, "passed_trials", "0"),
            failed_trials = col_expr(&er_cols, "failed_trials", "0"),
            error_trials = col_expr(&er_cols, "error_trials", "0"),
            false_holds = col_expr(&er_cols, "false_holds", "0"),
            defects_passed = col_expr(&er_cols, "defects_passed", "0"),
            blocker_misses = col_expr(&er_cols, "blocker_misses", "0"),
            total_elapsed_ms = col_expr(&er_cols, "total_elapsed_ms", "0"),
            total_tokens = col_expr(&er_cols, "total_tokens", "0"),
            created_at = col_expr(&er_cols, "created_at", "''"),
            finished_at = col_expr(&er_cols, "finished_at", "NULL"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let id: String = row.try_get("id")?;
            let target_id: Option<String> = row.try_get("target_id")?;
            let raw_repo: Option<String> = row.try_get("repository")?;
            let kind: String = row.try_get("kind")?;
            let repository = match (target_id.as_ref(), raw_repo) {
                (Some(target), raw) => {
                    let Some(repo) = source.target_repositories.get(target) else {
                        continue;
                    };
                    if raw.is_some_and(|r| !repo.eq_ignore_ascii_case(&r)) {
                        continue;
                    }
                    Some(repo.clone())
                }
                (None, Some(repo)) if source.allows(&repo) => Some(repo),
                (None, None) if kind == "review_eval" => None,
                _ => continue,
            };
            ensure!(
                eval_run_repo_map
                    .insert(id.clone(), repository.clone())
                    .is_none(),
                "ambiguous evaluation identity"
            );
            let raw_title: String = row.try_get("title")?;
            eval_runs.push(SanitizedEvalRun {
                id,
                kind,
                suite_slug: sanitize_inline(&row.try_get::<String, _>("suite_slug")?, 128),
                title: sanitize_inline(&raw_title, 200),
                status: row.try_get("status")?,
                trigger_source: sanitize_inline(&row.try_get::<String, _>("trigger_source")?, 64),
                baseline_provider: clean_opt(row.try_get("baseline_provider")?, 128),
                baseline_model: clean_opt(row.try_get("baseline_model")?, 160),
                challenger_provider: clean_opt(row.try_get("challenger_provider")?, 128),
                challenger_model: clean_opt(row.try_get("challenger_model")?, 160),
                target_id,
                repository,
                repeats: row.try_get("repeats")?,
                total_trials: row.try_get("total_trials")?,
                passed_trials: row.try_get("passed_trials")?,
                failed_trials: row.try_get("failed_trials")?,
                error_trials: row.try_get("error_trials")?,
                false_holds: row.try_get("false_holds")?,
                defects_passed: row.try_get("defects_passed")?,
                blocker_misses: row.try_get("blocker_misses")?,
                total_elapsed_ms: row.try_get("total_elapsed_ms")?,
                total_tokens: row.try_get("total_tokens")?,
                created_at: row.try_get("created_at")?,
                finished_at: clean_opt(row.try_get("finished_at")?, 64),
            });
        }
    }

    // 10. eval_trials (optional table from migration 0010; omits `detail_json`)
    let mut eval_trials = Vec::new();
    let et_cols = table_columns(conn, "eval_trials").await?;
    if et_cols.contains("id")
        && et_cols.contains("eval_run_id")
        && et_cols.contains("provider")
        && et_cols.contains("model")
    {
        let sql = format!(
            "SELECT id, eval_run_id, {case_id}, {profile_id}, provider, model, {topology}, \
                    {repeat_index}, {outcome}, {passed}, {false_hold}, {defect_passed}, \
                    {expected_location_missed}, {elapsed_ms}, {input_tokens}, {output_tokens}, \
                    {total_tokens}, {advisor_calls}, {advisor_rescued}, {created_at} \
             FROM eval_trials",
            case_id = col_expr(&et_cols, "case_id", "''"),
            profile_id = col_expr(&et_cols, "profile_id", "''"),
            topology = col_expr(&et_cols, "topology", "NULL"),
            repeat_index = col_expr(&et_cols, "repeat_index", "1"),
            outcome = col_expr(&et_cols, "outcome", "''"),
            passed = col_expr(&et_cols, "passed", "0"),
            false_hold = col_expr(&et_cols, "false_hold", "0"),
            defect_passed = col_expr(&et_cols, "defect_passed", "0"),
            expected_location_missed = col_expr(&et_cols, "expected_location_missed", "NULL"),
            elapsed_ms = col_expr(&et_cols, "elapsed_ms", "0"),
            input_tokens = col_expr(&et_cols, "input_tokens", "0"),
            output_tokens = col_expr(&et_cols, "output_tokens", "0"),
            total_tokens = col_expr(&et_cols, "total_tokens", "0"),
            advisor_calls = col_expr(&et_cols, "advisor_calls", "0"),
            advisor_rescued = col_expr(&et_cols, "advisor_rescued", "0"),
            created_at = col_expr(&et_cols, "created_at", "''"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let eval_run_id: String = row.try_get("eval_run_id")?;
            let Some(repository) = eval_run_repo_map.get(&eval_run_id).cloned() else {
                continue;
            };
            eval_trials.push(SanitizedEvalTrial {
                id: row.try_get("id")?,
                eval_run_id,
                case_id: sanitize_inline(&row.try_get::<String, _>("case_id")?, 160),
                profile_id: sanitize_inline(&row.try_get::<String, _>("profile_id")?, 128),
                provider: sanitize_inline(&row.try_get::<String, _>("provider")?, 128),
                model: sanitize_inline(&row.try_get::<String, _>("model")?, 160),
                topology: clean_opt(row.try_get("topology")?, 64),
                repeat_index: row.try_get("repeat_index")?,
                outcome: sanitize_inline(&row.try_get::<String, _>("outcome")?, 64),
                passed: row.try_get("passed")?,
                false_hold: row.try_get("false_hold")?,
                defect_passed: row.try_get("defect_passed")?,
                expected_location_missed: row.try_get("expected_location_missed")?,
                elapsed_ms: row.try_get("elapsed_ms")?,
                input_tokens: row.try_get("input_tokens")?,
                output_tokens: row.try_get("output_tokens")?,
                total_tokens: row.try_get("total_tokens")?,
                advisor_calls: row.try_get("advisor_calls")?,
                advisor_rescued: row.try_get("advisor_rescued")?,
                created_at: row.try_get("created_at")?,
                repository,
            });
        }
    }

    // 11. work_lessons (optional table from migration 0007; strictly omits `summary`,
    //     `file_path`, and `issue_ref`; uses `pr_url` only transiently for repo resolution)
    let mut work_lessons = Vec::new();
    let wl_cols = table_columns(conn, "work_lessons").await?;
    if wl_cols.contains("id") && wl_cols.contains("target_id") && wl_cols.contains("source_kind") {
        let sql = format!(
            "SELECT id, target_id, {run_id}, {pr_url}, source_kind, {explicitness}, {scope}, \
                    {rule_ref}, {repeat_violation}, {deterministic_check_candidate}, \
                    {created_at}, {consolidated_at} \
             FROM work_lessons",
            run_id = col_expr(&wl_cols, "run_id", "NULL"),
            pr_url = col_expr(&wl_cols, "pr_url", "NULL"),
            explicitness = col_expr(&wl_cols, "explicitness", "'observed'"),
            scope = col_expr(&wl_cols, "scope", "'repo'"),
            rule_ref = col_expr(&wl_cols, "rule_ref", "NULL"),
            repeat_violation = col_expr(&wl_cols, "repeat_violation", "0"),
            deterministic_check_candidate =
                col_expr(&wl_cols, "deterministic_check_candidate", "0"),
            created_at = col_expr(&wl_cols, "created_at", "''"),
            consolidated_at = col_expr(&wl_cols, "consolidated_at", "NULL"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let target_id: String = row.try_get("target_id")?;
            let run_id = clean_opt(row.try_get("run_id")?, 128);
            let pr_url: Option<String> = row.try_get("pr_url")?;
            let Some(repo) = source.target_repositories.get(&target_id) else {
                continue;
            };
            if !matches_run(repo, run_id.as_deref()) || !matches_pr_url(repo, pr_url.as_deref()) {
                continue;
            }
            let repository = Some(repo.clone());
            let scope = sanitize_inline(&row.try_get::<String, _>("scope")?, 32);
            // Never persist personal/owner_profile rule_ref strings into shared warehouse Parquet.
            let rule_ref = if scope == "repo" || scope == "area" {
                clean_opt(row.try_get("rule_ref")?, 200)
            } else {
                None
            };
            work_lessons.push(SanitizedWorkLesson {
                id: row.try_get("id")?,
                target_id,
                repository,
                run_id,
                source_kind: sanitize_inline(&row.try_get::<String, _>("source_kind")?, 64),
                explicitness: sanitize_inline(&row.try_get::<String, _>("explicitness")?, 32),
                scope,
                rule_ref,
                repeat_violation: row.try_get("repeat_violation")?,
                deterministic_check_candidate: row.try_get("deterministic_check_candidate")?,
                created_at: row.try_get("created_at")?,
                consolidated_at: clean_opt(row.try_get("consolidated_at")?, 64),
            });
        }
    }

    let mut imported_merges = Vec::new();
    let columns = table_columns(conn, "order_up_delivery_prs").await?;
    if ["repository", "number", "url", "merged_at"]
        .iter()
        .all(|c| columns.contains(*c))
    {
        let rows: Vec<(String, i64, String, String)> = sqlx::query_as(
            "SELECT DISTINCT repository, number, url, merged_at FROM order_up_delivery_prs
             WHERE merged_at IS NOT NULL AND number > 0",
        )
        .fetch_all(&mut *conn)
        .await?;
        for (repo, number, raw, merged_at) in rows {
            if !source.allows(&repo) {
                continue;
            }
            let Some(pr) = PrRef::parse_github_canonical(&raw) else {
                continue;
            };
            let Ok(number) = u64::try_from(number) else {
                continue;
            };
            let repository = repo.to_ascii_lowercase();
            if pr.repo().path().as_str() == repository && pr.number() == number {
                imported_merges.push(ImportedMerge {
                    repository,
                    url: pr.canonical_url(),
                    merged_at,
                });
            }
        }
    }

    // 12. session_usage (optional table from migration 0012; excludes free-text ratings/suggestions)
    let mut session_usage = Vec::new();
    let su_cols = table_columns(conn, "session_usage").await?;
    if su_cols.contains("id")
        && su_cols.contains("run_id")
        && su_cols.contains("role")
        && su_cols.contains("provider")
        && su_cols.contains("model")
    {
        let sql = format!(
            "SELECT id, run_id, {attempt}, role, provider, model, \
                    {total_tokens}, CAST({cost_usd} AS REAL) AS cost_usd, \
                    CAST({duration_secs} AS REAL) AS duration_secs, \
                    {files_changed}, {insertions}, {deletions}, {created_at} \
             FROM session_usage",
            attempt = col_expr(&su_cols, "attempt", "1"),
            total_tokens = col_expr(&su_cols, "total_tokens", "0"),
            cost_usd = if su_cols.contains("cost_usd") {
                "cost_usd"
            } else {
                "0.0"
            },
            duration_secs = if su_cols.contains("duration_secs") {
                "duration_secs"
            } else {
                "0.0"
            },
            files_changed = col_expr(&su_cols, "files_changed", "0"),
            insertions = col_expr(&su_cols, "insertions", "0"),
            deletions = col_expr(&su_cols, "deletions", "0"),
            created_at = col_expr(&su_cols, "created_at", "''"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let Some(repo) = run_repo_map.get(&run_id) else {
                continue;
            };
            session_usage.push(SanitizedSessionUsage {
                id: sanitize_inline(&row.try_get::<String, _>("id")?, 160),
                run_id,
                attempt: row.try_get::<i64, _>("attempt")?.max(1),
                role: sanitize_inline(&row.try_get::<String, _>("role")?, 32),
                provider: sanitize_inline(&row.try_get::<String, _>("provider")?, 128),
                model: sanitize_inline(&row.try_get::<String, _>("model")?, 160),
                total_tokens: row.try_get::<i64, _>("total_tokens")?.max(0),
                cost_usd: row.try_get::<f64, _>("cost_usd").unwrap_or(0.0).max(0.0),
                duration_secs: row
                    .try_get::<f64, _>("duration_secs")
                    .unwrap_or(0.0)
                    .max(0.0),
                files_changed: row.try_get::<i64, _>("files_changed")?.max(0),
                insertions: row.try_get::<i64, _>("insertions")?.max(0),
                deletions: row.try_get::<i64, _>("deletions")?.max(0),
                created_at: row.try_get("created_at")?,
                repository: repo.clone(),
            });
        }
    }

    // 13. run_interventions (allowlisted markers from order_amendments and pr_owner_feedback)
    let mut run_interventions = Vec::new();
    let oa_cols = table_columns(conn, "order_amendments").await?;
    if oa_cols.contains("order_id") && oa_cols.contains("action") {
        let mut order_to_runs: BTreeMap<&str, Vec<(&str, &str)>> = BTreeMap::new();
        for run in &runs {
            if let (Some(oid), Some(repo)) = (
                run.order_id.as_deref().filter(|s| !s.is_empty()),
                run.repository.as_deref(),
            ) {
                order_to_runs
                    .entry(oid)
                    .or_default()
                    .push((run.id.as_str(), repo));
            }
        }
        if !order_to_runs.is_empty() {
            let at_expr = col_expr(&oa_cols, "at", "''");
            let sql = format!(
                "SELECT order_id, action, {at_expr} AS at FROM order_amendments \
                 WHERE action IN ('add', 'skip', 'reorder', 'change_kind', 'split', 'abandon_split')"
            );
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_all(&mut *conn)
                .await?;
            for row in rows {
                let order_id: String = row.try_get("order_id")?;
                let at: String = row.try_get("at")?;
                if let Some(linked) = order_to_runs.get(order_id.as_str()) {
                    for (rid, repo) in linked {
                        run_interventions.push(SanitizedRunIntervention {
                            run_id: (*rid).to_owned(),
                            kind: "amendment".to_owned(),
                            at: at.clone(),
                            repository: (*repo).to_owned(),
                        });
                    }
                }
            }
        }
    }

    let fb_cols = table_columns(conn, "pr_owner_feedback").await?;
    if fb_cols.contains("run_id") {
        let obs_expr = col_expr(&fb_cols, "observed", "''");
        let sql = format!("SELECT DISTINCT run_id, {obs_expr} AS observed FROM pr_owner_feedback");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let Some(repo) = run_repo_map.get(&run_id) else {
                continue;
            };
            run_interventions.push(SanitizedRunIntervention {
                run_id,
                kind: "owner_feedback".to_owned(),
                at: row.try_get("observed")?,
                repository: repo.clone(),
            });
        }
    }

    // 14. sandbox_durations (merged non-overlapping execution_intervals per run)
    let mut sandbox_durations = Vec::new();
    let ei_cols = table_columns(conn, "execution_intervals").await?;
    if ei_cols.contains("run_id")
        && ei_cols.contains("started_at_ns")
        && ei_cols.contains("last_observed_at_ns")
        && ei_cols.contains("kind")
    {
        let finished_expr = col_expr(&ei_cols, "finished_at_ns", "NULL");
        let sql = format!(
            "SELECT run_id, started_at_ns, {finished_expr} AS finished_at_ns, last_observed_at_ns \
             FROM execution_intervals \
             WHERE run_id IS NOT NULL \
               AND kind IN ('coding', 'verify', 'review', 'run', 'setup', 'provision')"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await?;
        let mut by_run_spans: BTreeMap<String, Vec<(i64, i64)>> = BTreeMap::new();
        for row in rows {
            let Ok(Some(run_id)) = row.try_get::<Option<String>, _>("run_id") else {
                continue;
            };
            if !run_repo_map.contains_key(&run_id) {
                continue;
            }
            let started: i64 = row.try_get("started_at_ns")?;
            let finished: Option<i64> = row.try_get("finished_at_ns")?;
            let last_obs: i64 = row.try_get("last_observed_at_ns")?;
            let end = finished.unwrap_or(last_obs);
            if started > 0 && end > started {
                by_run_spans.entry(run_id).or_default().push((started, end));
            }
        }
        for (run_id, mut spans) in by_run_spans {
            let Some(repo) = run_repo_map.get(&run_id) else {
                continue;
            };
            spans.sort_unstable();
            let mut total_ns: i128 = 0;
            let (mut cur_s, mut cur_e) = spans[0];
            for (s, e) in spans.into_iter().skip(1) {
                if s <= cur_e {
                    if e > cur_e {
                        cur_e = e;
                    }
                } else {
                    total_ns += i128::from(cur_e - cur_s);
                    cur_s = s;
                    cur_e = e;
                }
            }
            total_ns += i128::from(cur_e - cur_s);
            let secs = (total_ns as f64) / 1_000_000_000.0;
            if secs.is_finite() && secs > 0.0 {
                sandbox_durations.push(SanitizedSandboxDuration {
                    run_id,
                    duration_secs: secs,
                    repository: repo.clone(),
                });
            }
        }
    }

    // 15. run_verifications (receipt & buzz review booleans, zero raw payloads)
    let mut ver_flags: BTreeMap<String, (bool, bool, bool)> = BTreeMap::new();
    let vr_cols = table_columns(conn, "verification_receipts").await?;
    if vr_cols.contains("run_id") {
        let rows = sqlx::query(
            "SELECT DISTINCT run_id FROM verification_receipts WHERE run_id IS NOT NULL",
        )
        .fetch_all(&mut *conn)
        .await?;
        for row in rows {
            if let Ok(Some(run_id)) = row.try_get::<Option<String>, _>("run_id") {
                if run_repo_map.contains_key(&run_id) {
                    ver_flags.entry(run_id).or_default().0 = true;
                }
            }
        }
    }
    let br_cols = table_columns(conn, "buzz_build_reviews").await?;
    if br_cols.contains("run_id") && br_cols.contains("approved") {
        let rows = sqlx::query("SELECT run_id, approved FROM buzz_build_reviews")
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let approved: i64 = row.try_get("approved")?;
            if run_repo_map.contains_key(&run_id) {
                let entry = ver_flags.entry(run_id).or_default();
                entry.1 = true;
                if approved == 1 {
                    entry.2 = true;
                }
            }
        }
    }
    let run_verifications: Vec<SanitizedRunVerification> = ver_flags
        .into_iter()
        .filter_map(|(run_id, (exp, rev, sc))| {
            let repo = run_repo_map.get(&run_id)?.clone();
            Some(SanitizedRunVerification {
                run_id,
                passed_expeditor: i64::from(exp),
                review_recorded: i64::from(rev),
                passed_sous_chef: i64::from(sc),
                repository: repo,
            })
        })
        .collect();

    let timeline = crate::timeline::extract(conn, source, &run_repo_map).await?;
    Ok(ReplicaExtract {
        timeline,
        imported_merges,
        dev_id: source.dev_id.clone(),
        target_repositories: source.target_repositories.clone(),
        runs,
        transitions,
        coding_sessions,
        verifier_events,
        rounds,
        test_outcomes,
        land_queue,
        rollouts,
        eval_runs,
        eval_trials,
        work_lessons,
        session_usage,
        run_interventions,
        sandbox_durations,
        run_verifications,
        open_flake_issues,
    })
}

fn sanitize_inline(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut prev_ws = false;
    let mut count = 0usize;
    for ch in raw.trim().chars() {
        if count >= max_chars {
            break;
        }
        if ch.is_whitespace() || ch.is_control() {
            if !prev_ws {
                out.push(' ');
                count += 1;
                prev_ws = true;
            }
        } else {
            out.push(ch);
            count += 1;
            prev_ws = false;
        }
    }
    out.trim().to_owned()
}

fn clean_opt(raw: Option<String>, max_chars: usize) -> Option<String> {
    raw.map(|s| sanitize_inline(&s, max_chars))
        .filter(|s| !s.is_empty())
}

/// Extracts the repository from a GitHub pull request link for consistency checks.
fn repo_from_github_pr_url(raw: &str) -> Option<String> {
    let parsed = url::Url::parse(raw.trim()).ok()?;
    if parsed.host_str()? != "github.com" {
        return None;
    }
    let mut segs = parsed.path_segments()?;
    let owner = segs.next()?.trim();
    let repo = segs.next()?.trim();
    let kind = segs.next()?.trim();
    if owner.is_empty() || repo.is_empty() || kind != "pull" {
        return None;
    }
    Some(format!("{owner}/{repo}"))
}
