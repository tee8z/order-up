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

use anyhow::{Context, Result};
use order_up_core::digest::{
    build_activity_digest_from_map, ActivityDigest, FleetInstanceMeta, FleetLandQueueItem,
    FLEET_META_SETTING_KEY, FLEET_SCHEMA_VERSION, TARGET_REPOSITORIES_SETTING_KEY,
};
use order_up_core::land_queue::LandQueueState;
use order_up_core::model::RunRow;
use order_up_core::test_health::TestOutcomeObservation;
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

/// Complete sanitized extraction of one developer's replicated `runs.sqlite3`.
#[derive(Debug, Clone)]
pub struct ReplicaExtract {
    pub dev_id: String,
    pub meta: FleetInstanceMeta,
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
    pub open_flake_issues: BTreeMap<(String, String), String>,
}

impl ReplicaExtract {
    /// Returns the sorted distinct list of repositories known on this replica.
    pub fn repositories(&self) -> Vec<String> {
        let mut repos = BTreeSet::new();
        for repo in self.meta.target_repositories.values() {
            let trimmed = repo.trim();
            if !trimmed.is_empty() {
                repos.insert(trimmed.to_owned());
            }
        }
        for r in &self.runs {
            if let Some(ref repo) = r.repository {
                if !repo.trim().is_empty() {
                    repos.insert(repo.trim().to_owned());
                }
            }
        }
        for lq in &self.land_queue {
            if !lq.repository.trim().is_empty() {
                repos.insert(lq.repository.trim().to_owned());
            }
        }
        for to in &self.test_outcomes {
            if !to.repository.trim().is_empty() {
                repos.insert(to.repository.trim().to_owned());
            }
        }
        for er in &self.eval_runs {
            if let Some(ref repo) = er.repository {
                if !repo.trim().is_empty() {
                    repos.insert(repo.trim().to_owned());
                }
            }
        }
        for wl in &self.work_lessons {
            if let Some(ref repo) = wl.repository {
                if !repo.trim().is_empty() {
                    repos.insert(repo.trim().to_owned());
                }
            }
        }
        repos.into_iter().collect()
    }

    /// Derives the non-sensitive live [`ActivityDigest`] for this replica.
    pub fn build_digest(&self, now: OffsetDateTime, window_hours: u32) -> ActivityDigest {
        let source_label = self
            .meta
            .host_alias
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&self.dev_id);

        // Convert sanitized runs to non-sensitive RunRow shells (instructions/summary empty).
        let run_rows: Vec<RunRow> = self
            .runs
            .iter()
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

        let mut map = self.meta.target_repositories.clone();
        for run in &self.runs {
            if let Some(ref repo) = run.repository {
                map.entry(run.target_id.clone())
                    .or_insert_with(|| repo.clone());
            }
        }

        build_activity_digest_from_map(
            &run_rows,
            &map,
            Some(source_label),
            self.meta.public_url.as_deref(),
            now,
            window_hours,
            None,
        )
    }

    /// Converts extracted land-queue rows into live [`FleetLandQueueItem`]s.
    pub fn land_queue_items(&self) -> Vec<FleetLandQueueItem> {
        let source = self
            .meta
            .host_alias
            .clone()
            .unwrap_or_else(|| self.dev_id.clone());
        self.land_queue
            .iter()
            .filter_map(|row| {
                let state = LandQueueState::parse(&row.state)?;
                Some(FleetLandQueueItem {
                    source: source.clone(),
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
            })
            .collect()
    }

    /// Converts extracted test outcomes into [`TestOutcomeObservation`]s.
    pub fn test_observations(&self) -> Vec<TestOutcomeObservation> {
        self.test_outcomes
            .iter()
            .map(|row| TestOutcomeObservation {
                repository: row.repository.clone(),
                test_name: row.test_name.clone(),
                source: row.source.clone(),
                outcome: row.outcome.clone(),
                head: row.head.clone(),
                branch: row.branch.clone(),
                run_id: row.run_id.clone(),
                detail_url: None,
                observed_at: row.observed_at.clone(),
            })
            .collect()
    }
}

/// Opens a published developer snapshot strictly read-only via
/// [`sole_writer::ReadOnlyDatabase`] and extracts all sanitized fleet data while
/// gracefully tolerating missing tables and missing columns across schema versions.
pub async fn extract_replica(dev_id: &str, snapshot_path: &Path) -> Result<ReplicaExtract> {
    let ro = ReadOnlyDatabase::open(snapshot_path, 2)
        .await
        .with_context(|| {
            format!(
                "cannot open read-only replica for {dev_id} at {}",
                snapshot_path.display()
            )
        })?;
    let mut conn = ro.readers().acquire().await?;
    let res = extract_from_conn(dev_id, &mut conn).await;
    drop(conn);
    ro.close().await;
    res
}

async fn table_columns(conn: &mut SqliteConnection, table: &str) -> Result<BTreeSet<String>> {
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

async fn load_fleet_meta(conn: &mut SqliteConnection) -> Result<FleetInstanceMeta> {
    let cols = table_columns(conn, "settings").await?;
    if !cols.contains("key") || !cols.contains("value") {
        return Ok(FleetInstanceMeta::default());
    }
    let meta_raw: Option<String> = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(FLEET_META_SETTING_KEY)
        .fetch_optional(&mut *conn)
        .await?;
    if let Some(raw) = meta_raw {
        if let Ok(parsed) = serde_json::from_str::<FleetInstanceMeta>(&raw) {
            return Ok(parsed);
        }
    }
    let map_raw: Option<String> = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
        .bind(TARGET_REPOSITORIES_SETTING_KEY)
        .fetch_optional(&mut *conn)
        .await?;
    if let Some(raw) = map_raw {
        if let Ok(target_repositories) = serde_json::from_str::<BTreeMap<String, String>>(&raw) {
            return Ok(FleetInstanceMeta {
                schema_version: FLEET_SCHEMA_VERSION,
                owner: None,
                host_alias: None,
                public_url: None,
                target_repositories,
                updated_at: None,
            });
        }
    }
    Ok(FleetInstanceMeta::default())
}

fn col_expr(cols: &BTreeSet<String>, name: &str, fallback_sql: &str) -> String {
    if cols.contains(name) {
        name.to_owned()
    } else {
        format!("{fallback_sql} AS {name}")
    }
}

async fn extract_from_conn(dev_id: &str, conn: &mut SqliteConnection) -> Result<ReplicaExtract> {
    let meta = load_fleet_meta(conn).await?;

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
            let repository = meta
                .target_repositories
                .get(&target_id)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .or_else(|| pr_url.as_deref().and_then(repo_from_github_pr_url));
            if let Some(ref repo) = repository {
                run_repo_map.insert(id.clone(), repo.clone());
            }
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
            let repository = run_repo_map
                .get(&run_id)
                .cloned()
                .or_else(|| pr_url.as_deref().and_then(repo_from_github_pr_url));
            if seen_transitions.insert((run_id.clone(), attempt, stage.clone(), stamp.clone())) {
                transitions.push(SanitizedTransition {
                    run_id,
                    attempt,
                    stage,
                    stamp,
                    pr_url,
                    repository,
                });
            }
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
                let repository = run_repo_map.get(&run_id).cloned();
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
            let repository = run_repo_map.get(&run_id).cloned();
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
            let repository = run_repo_map.get(&run_id).cloned();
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
            test_outcomes.push(SanitizedTestOutcome {
                repository: row.try_get("repository")?,
                test_name: row.try_get("test_name")?,
                source: row.try_get("source")?,
                outcome: row.try_get("outcome")?,
                head: row.try_get("head")?,
                branch: row.try_get("branch")?,
                run_id: row.try_get("run_id")?,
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
            land_queue.push(SanitizedLandQueue {
                repository: row.try_get("repository")?,
                target_id: row.try_get("target_id")?,
                pr_number: pr_num as u64,
                pr_url: row.try_get("pr_url")?,
                branch: row.try_get("branch")?,
                base_branch: row.try_get("base_branch")?,
                state: row.try_get("state")?,
                batch_id: row.try_get("batch_id")?,
                run_id: row.try_get("run_id")?,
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
            rollouts.push(SanitizedRollout {
                source: row.try_get("source")?,
                app: row.try_get("app")?,
                target: row.try_get("target")?,
                repository: row.try_get("repository")?,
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
            let source: String = row.try_get("source")?;
            let issue: String = row.try_get("issue")?;
            if let Some((repo, test_name)) = source.split_once("::") {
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
    let mut eval_run_repo_map: BTreeMap<String, String> = BTreeMap::new();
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
            let target_id = clean_opt(row.try_get("target_id")?, 128);
            let raw_repo = clean_opt(row.try_get("repository")?, 200);
            let repository = raw_repo.or_else(|| {
                target_id.as_deref().and_then(|tid| {
                    meta.target_repositories
                        .get(tid)
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                })
            });
            if let Some(ref repo) = repository {
                eval_run_repo_map.insert(id.clone(), repo.clone());
            }
            let raw_title: String = row.try_get("title")?;
            eval_runs.push(SanitizedEvalRun {
                id,
                kind: row.try_get("kind")?,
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
            let repository = eval_run_repo_map.get(&eval_run_id).cloned();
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
            let repository = meta
                .target_repositories
                .get(&target_id)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    run_id
                        .as_deref()
                        .and_then(|rid| run_repo_map.get(rid).cloned())
                })
                .or_else(|| pr_url.as_deref().and_then(repo_from_github_pr_url));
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

    Ok(ReplicaExtract {
        dev_id: dev_id.to_owned(),
        meta,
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

/// Extracts `owner/repo` from a GitHub pull-request URL when `target_repositories`
/// lacks a mapping (still subject to fail-closed `allowed_repos` downstream).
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
