//! DuckDB-backed Parquet analytical warehouse for `order-up-fleet`.
//!
//! Projects sanitized per-developer extracts into Hive-partitioned Parquet files:
//!   `warehouse/<table>/dev=<dev_id>/data.parquet` (atomic rename swap)
//! and executes company-wide analytics across all developers using DuckDB
//! `read_parquet(..., hive_partitioning=true, union_by_name=true)` with strict
//! fail-closed `allowed_repos` SQL filtering.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use duckdb::{params, params_from_iter, Connection};
use order_up_core::digest::{
    FleetAnalytics, FleetAnalyticsWindow, FleetDeveloperVelocity, FleetEvalRunSummary,
    FleetEvalSummary, FleetLessonsSummary, FleetModelEvalScore, FleetModelMetrics, FleetRecovery,
    FleetRepeatRuleStat, FleetRepoVelocity, FleetRolloutStats, FleetStageCycleTime,
    FleetThroughputSummary, FLEET_SCHEMA_VERSION,
};
use order_up_core::format_utc_seconds;
use order_up_core::test_health::{
    summarize_test_health, TestHealthReport, TestOutcome, TestOutcomeObservation,
};
use time::{Duration, OffsetDateTime};

use crate::config::DeveloperDirectory;
use crate::replica::{
    LiveReplicaSlice, ReplicaExtract, SanitizedCodingSession, SanitizedEvalRun, SanitizedEvalTrial,
    SanitizedLandQueue, SanitizedRollout, SanitizedRound, SanitizedRun, SanitizedRunIntervention,
    SanitizedRunVerification, SanitizedSandboxDuration, SanitizedSessionUsage,
    SanitizedTestOutcome, SanitizedTransition, SanitizedWorkLesson, VerifierEvent,
    WarehousePayload,
};
use crate::storage::is_valid_dev_id;

/// Errors raised when an analytics query violates caller repo ACLs.
#[derive(Debug, thiserror::Error)]
pub enum AnalyticsError {
    #[error("repository `{0}` is not authorized for this caller")]
    ForbiddenRepo(String),
    #[error("developer is not authorized for this caller")]
    ForbiddenDeveloper,
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// Only fully authorized viewers may see source-wide (repository-less) evals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceAccess {
    Partial,
    Full,
}

#[derive(Debug)]
struct FleetWarehouseInner {
    root: PathBuf,
    developers: DeveloperDirectory,
}

/// Manages Hive-partitioned Parquet projections and DuckDB rollup queries.
#[derive(Debug, Clone)]
pub struct FleetWarehouse(Arc<FleetWarehouseInner>);

struct ProjectionInput<'a> {
    dev_id: &'a str,
    runs: &'a [SanitizedRun],
    transitions: &'a [SanitizedTransition],
    coding_sessions: &'a [SanitizedCodingSession],
    verifier_events: &'a [VerifierEvent],
    rounds: &'a [SanitizedRound],
    test_outcomes: &'a [SanitizedTestOutcome],
    land_queue: &'a [SanitizedLandQueue],
    rollouts: &'a [SanitizedRollout],
    eval_runs: &'a [SanitizedEvalRun],
    eval_trials: &'a [SanitizedEvalTrial],
    work_lessons: &'a [SanitizedWorkLesson],
    session_usage: &'a [SanitizedSessionUsage],
    run_interventions: &'a [SanitizedRunIntervention],
    sandbox_durations: &'a [SanitizedSandboxDuration],
    run_verifications: &'a [SanitizedRunVerification],
}

impl FleetWarehouse {
    pub fn new(root: PathBuf, developers: DeveloperDirectory) -> Self {
        Self(Arc::new(FleetWarehouseInner { root, developers }))
    }

    pub fn root(&self) -> &Path {
        &self.0.root
    }

    fn partition_path(&self, table: &str, dev_id: &str) -> PathBuf {
        self.0
            .root
            .join(table)
            .join(format!("dev={dev_id}"))
            .join("data.parquet")
    }

    // Enumerate exact files. Never include a stale, removed, unverified or
    // forbidden developer in DuckDB's file discovery, even for schema inference.
    fn table_files(&self, table: &str, sources: &BTreeMap<String, SourceAccess>) -> Option<String> {
        let files: Vec<_> = sources
            .keys()
            .filter(|dev| is_valid_dev_id(dev))
            .map(|dev| self.partition_path(table, dev))
            .filter(|path| path.is_file())
            .map(|path| format!("'{}'", sql_escape_literal(&path.to_string_lossy())))
            .collect();
        (!files.is_empty()).then(|| format!("[{}]", files.join(", ")))
    }

    /// Projects one developer's sanitized [`ReplicaExtract`] into Hive-partitioned
    /// Parquet files via an in-memory DuckDB connection and atomic temp+rename swap.
    pub fn project_replica(&self, extract: &ReplicaExtract) -> Result<()> {
        self.project_input(ProjectionInput {
            dev_id: &extract.dev_id,
            runs: &extract.runs,
            transitions: &extract.transitions,
            coding_sessions: &extract.coding_sessions,
            verifier_events: &extract.verifier_events,
            rounds: &extract.rounds,
            test_outcomes: &extract.test_outcomes,
            land_queue: &extract.land_queue,
            rollouts: &extract.rollouts,
            eval_runs: &extract.eval_runs,
            eval_trials: &extract.eval_trials,
            work_lessons: &extract.work_lessons,
            session_usage: &extract.session_usage,
            run_interventions: &extract.run_interventions,
            sandbox_durations: &extract.sandbox_durations,
            run_verifications: &extract.run_verifications,
        })
    }

    /// Projects one developer's split live slice + transient warehouse payload
    /// into Hive-partitioned Parquet files without cloning any rows.
    pub(crate) fn project_split(
        &self,
        live: &LiveReplicaSlice,
        warehouse: &WarehousePayload,
    ) -> Result<()> {
        self.project_input(ProjectionInput {
            dev_id: &live.dev_id,
            runs: &live.runs,
            transitions: &live.transitions,
            coding_sessions: &warehouse.coding_sessions,
            verifier_events: &warehouse.verifier_events,
            rounds: &warehouse.rounds,
            test_outcomes: &live.test_outcomes,
            land_queue: &live.land_queue,
            rollouts: &live.rollouts,
            eval_runs: &warehouse.eval_runs,
            eval_trials: &warehouse.eval_trials,
            work_lessons: &warehouse.work_lessons,
            session_usage: &warehouse.session_usage,
            run_interventions: &warehouse.run_interventions,
            sandbox_durations: &warehouse.sandbox_durations,
            run_verifications: &warehouse.run_verifications,
        })
    }

    fn project_input(&self, extract: ProjectionInput<'_>) -> Result<()> {
        if !is_valid_dev_id(extract.dev_id) {
            anyhow::bail!("invalid dev_id `{}`", extract.dev_id);
        }
        let conn = Connection::open_in_memory().context("failed to open in-memory DuckDB")?;

        // 1. runs
        conn.execute_batch(
            "CREATE TABLE runs (
                id VARCHAR,
                target_id VARCHAR,
                repository VARCHAR,
                identifier VARCHAR,
                title VARCHAR,
                stage VARCHAR,
                attempt BIGINT,
                created VARCHAR,
                updated VARCHAR,
                pr_url VARCHAR,
                cancel BIGINT,
                order_id VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("runs")?;
            for r in extract.runs {
                app.append_row(params![
                    r.id,
                    r.target_id,
                    r.repository,
                    r.identifier,
                    r.title,
                    r.stage,
                    r.attempt,
                    r.created,
                    r.updated,
                    r.pr_url,
                    r.cancel,
                    r.order_id,
                ])?;
            }
        }
        write_parquet_atomic(&conn, "runs", &self.partition_path("runs", extract.dev_id))?;

        // 2. run_transitions
        conn.execute_batch(
            "CREATE TABLE run_transitions (
                run_id VARCHAR,
                attempt BIGINT,
                stage VARCHAR,
                stamp VARCHAR,
                pr_url VARCHAR,
                repository VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("run_transitions")?;
            for t in extract.transitions {
                app.append_row(params![
                    t.run_id,
                    t.attempt,
                    t.stage,
                    t.stamp,
                    t.pr_url,
                    t.repository,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "run_transitions",
            &self.partition_path("run_transitions", extract.dev_id),
        )?;

        // Match the coding session inside this replica snapshot, before
        // publishing a single atomic partition. A model can change on retry.
        let sessions: BTreeMap<_, _> = extract
            .coding_sessions
            .iter()
            .map(|cs| {
                (
                    (cs.repository.as_deref(), cs.run_id.as_str(), cs.attempt),
                    cs,
                )
            })
            .collect();
        let first_successes: BTreeSet<_> = extract
            .runs
            .iter()
            .filter(|r| {
                r.attempt == 1
                    && r.cancel == 0
                    && matches!(r.stage.as_str(), "done" | "merged" | "pr_open")
            })
            .map(|r| r.id.as_str())
            .collect();
        conn.execute_batch(
            "CREATE TABLE verifier_events (
                repository VARCHAR, run_id VARCHAR, attempt BIGINT, seq BIGINT,
                stamp VARCHAR, stage_key BIGINT, outcome VARCHAR, provider VARCHAR,
                model VARCHAR, first_success BOOLEAN
            );",
        )?;
        {
            let mut app = conn.appender("verifier_events")?;
            for event in extract.verifier_events {
                let session = sessions.get(&(
                    Some(event.repository.as_str()),
                    event.run_id.as_str(),
                    event.attempt,
                ));
                app.append_row(params![
                    event.repository,
                    event.run_id,
                    event.attempt,
                    event.seq,
                    event.stamp,
                    event.stage_key,
                    event.outcome,
                    session.map_or("unknown", |s| s.provider.as_str()),
                    session.map_or("unknown", |s| s.model.as_str()),
                    first_successes.contains(event.run_id.as_str()),
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "verifier_events",
            &self.partition_path("verifier_events", extract.dev_id),
        )?;

        // 3. coding_sessions (sanitized: no bundle/preferences)
        conn.execute_batch(
            "CREATE TABLE coding_sessions (
                run_id VARCHAR,
                attempt BIGINT,
                provider VARCHAR,
                model VARCHAR,
                coder_family VARCHAR,
                repository VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("coding_sessions")?;
            for cs in extract.coding_sessions {
                app.append_row(params![
                    cs.run_id,
                    cs.attempt,
                    cs.provider,
                    cs.model,
                    cs.coder_family,
                    cs.repository,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "coding_sessions",
            &self.partition_path("coding_sessions", extract.dev_id),
        )?;

        // 4. rounds (sanitized: no detail)
        conn.execute_batch(
            "CREATE TABLE rounds (
                run_id VARCHAR,
                attempt BIGINT,
                round BIGINT,
                kind VARCHAR,
                started VARCHAR,
                finished VARCHAR,
                outcome VARCHAR,
                reviewer_provider VARCHAR,
                repository VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("rounds")?;
            for rnd in extract.rounds {
                app.append_row(params![
                    rnd.run_id,
                    rnd.attempt,
                    rnd.round,
                    rnd.kind,
                    rnd.started,
                    rnd.finished,
                    rnd.outcome,
                    rnd.reviewer_provider,
                    rnd.repository,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "rounds",
            &self.partition_path("rounds", extract.dev_id),
        )?;

        // 5. test_outcomes
        conn.execute_batch(
            "CREATE TABLE test_outcomes (
                repository VARCHAR,
                test_name VARCHAR,
                source VARCHAR,
                outcome VARCHAR,
                head VARCHAR,
                branch VARCHAR,
                run_id VARCHAR,
                observed_at VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("test_outcomes")?;
            for to in extract.test_outcomes {
                app.append_row(params![
                    to.repository,
                    to.test_name,
                    to.source,
                    to.outcome,
                    to.head,
                    to.branch,
                    to.run_id,
                    to.observed_at,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "test_outcomes",
            &self.partition_path("test_outcomes", extract.dev_id),
        )?;

        // 6. land_queue
        conn.execute_batch(
            "CREATE TABLE land_queue (
                repository VARCHAR,
                target_id VARCHAR,
                pr_number BIGINT,
                pr_url VARCHAR,
                branch VARCHAR,
                base_branch VARCHAR,
                state VARCHAR,
                batch_id VARCHAR,
                run_id VARCHAR,
                queued_by VARCHAR,
                queued_at VARCHAR,
                updated_at VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("land_queue")?;
            for lq in extract.land_queue {
                app.append_row(params![
                    lq.repository,
                    lq.target_id,
                    lq.pr_number as i64,
                    lq.pr_url,
                    lq.branch,
                    lq.base_branch,
                    lq.state,
                    lq.batch_id,
                    lq.run_id,
                    lq.queued_by,
                    lq.queued_at,
                    lq.updated_at,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "land_queue",
            &self.partition_path("land_queue", extract.dev_id),
        )?;

        // 7. delivery_rollouts
        conn.execute_batch(
            "CREATE TABLE delivery_rollouts (
                source VARCHAR,
                app VARCHAR,
                target VARCHAR,
                repository VARCHAR,
                branch VARCHAR,
                environment VARCHAR,
                revision VARCHAR,
                started DOUBLE,
                finished DOUBLE,
                duration DOUBLE,
                observed DOUBLE
            );",
        )?;
        {
            let mut app = conn.appender("delivery_rollouts")?;
            for ro in extract.rollouts {
                app.append_row(params![
                    ro.source,
                    ro.app,
                    ro.target,
                    ro.repository,
                    ro.branch,
                    ro.environment,
                    ro.revision,
                    ro.started,
                    ro.finished,
                    ro.duration,
                    ro.observed,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "delivery_rollouts",
            &self.partition_path("delivery_rollouts", extract.dev_id),
        )?;

        // 8. eval_runs (sanitized: no summary_json or error_message)
        conn.execute_batch(
            "CREATE TABLE eval_runs (
                id VARCHAR,
                kind VARCHAR,
                suite_slug VARCHAR,
                title VARCHAR,
                status VARCHAR,
                trigger_source VARCHAR,
                baseline_provider VARCHAR,
                baseline_model VARCHAR,
                challenger_provider VARCHAR,
                challenger_model VARCHAR,
                target_id VARCHAR,
                repository VARCHAR,
                repeats BIGINT,
                total_trials BIGINT,
                passed_trials BIGINT,
                failed_trials BIGINT,
                error_trials BIGINT,
                false_holds BIGINT,
                defects_passed BIGINT,
                blocker_misses BIGINT,
                total_elapsed_ms BIGINT,
                total_tokens BIGINT,
                created_at VARCHAR,
                finished_at VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("eval_runs")?;
            for er in extract.eval_runs {
                app.append_row(params![
                    er.id,
                    er.kind,
                    er.suite_slug,
                    er.title,
                    er.status,
                    er.trigger_source,
                    er.baseline_provider,
                    er.baseline_model,
                    er.challenger_provider,
                    er.challenger_model,
                    er.target_id,
                    er.repository,
                    er.repeats,
                    er.total_trials,
                    er.passed_trials,
                    er.failed_trials,
                    er.error_trials,
                    er.false_holds,
                    er.defects_passed,
                    er.blocker_misses,
                    er.total_elapsed_ms,
                    er.total_tokens,
                    er.created_at,
                    er.finished_at,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "eval_runs",
            &self.partition_path("eval_runs", extract.dev_id),
        )?;

        // 9. eval_trials (sanitized: no detail_json)
        conn.execute_batch(
            "CREATE TABLE eval_trials (
                id VARCHAR,
                eval_run_id VARCHAR,
                case_id VARCHAR,
                profile_id VARCHAR,
                provider VARCHAR,
                model VARCHAR,
                topology VARCHAR,
                repeat_index BIGINT,
                outcome VARCHAR,
                passed BIGINT,
                false_hold BIGINT,
                defect_passed BIGINT,
                expected_location_missed BIGINT,
                elapsed_ms BIGINT,
                input_tokens BIGINT,
                output_tokens BIGINT,
                total_tokens BIGINT,
                advisor_calls BIGINT,
                advisor_rescued BIGINT,
                created_at VARCHAR,
                repository VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("eval_trials")?;
            for et in extract.eval_trials {
                app.append_row(params![
                    et.id,
                    et.eval_run_id,
                    et.case_id,
                    et.profile_id,
                    et.provider,
                    et.model,
                    et.topology,
                    et.repeat_index,
                    et.outcome,
                    et.passed,
                    et.false_hold,
                    et.defect_passed,
                    et.expected_location_missed,
                    et.elapsed_ms,
                    et.input_tokens,
                    et.output_tokens,
                    et.total_tokens,
                    et.advisor_calls,
                    et.advisor_rescued,
                    et.created_at,
                    et.repository,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "eval_trials",
            &self.partition_path("eval_trials", extract.dev_id),
        )?;

        // 10. work_lessons (sanitized: no summary, file_path, issue_ref, or pr_url)
        conn.execute_batch(
            "CREATE TABLE work_lessons (
                id VARCHAR,
                target_id VARCHAR,
                repository VARCHAR,
                run_id VARCHAR,
                source_kind VARCHAR,
                explicitness VARCHAR,
                scope VARCHAR,
                rule_ref VARCHAR,
                repeat_violation BIGINT,
                deterministic_check_candidate BIGINT,
                created_at VARCHAR,
                consolidated_at VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("work_lessons")?;
            for wl in extract.work_lessons {
                // Defense in depth: only retain rule_ref for shared repo/area scopes.
                let safe_rule_ref = if wl.scope == "repo" || wl.scope == "area" {
                    wl.rule_ref.as_deref()
                } else {
                    None
                };
                app.append_row(params![
                    wl.id,
                    wl.target_id,
                    wl.repository,
                    wl.run_id,
                    wl.source_kind,
                    wl.explicitness,
                    wl.scope,
                    safe_rule_ref,
                    wl.repeat_violation,
                    wl.deterministic_check_candidate,
                    wl.created_at,
                    wl.consolidated_at,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "work_lessons",
            &self.partition_path("work_lessons", extract.dev_id),
        )?;

        // 12. session_usage (allowlisted numeric/structured fields only)
        conn.execute_batch(
            "CREATE TABLE session_usage (
                id VARCHAR,
                run_id VARCHAR,
                attempt BIGINT,
                role VARCHAR,
                provider VARCHAR,
                model VARCHAR,
                total_tokens BIGINT,
                cost_usd DOUBLE,
                duration_secs DOUBLE,
                files_changed BIGINT,
                insertions BIGINT,
                deletions BIGINT,
                created_at VARCHAR,
                repository VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("session_usage")?;
            for su in extract.session_usage {
                app.append_row(params![
                    su.id,
                    su.run_id,
                    su.attempt,
                    su.role,
                    su.provider,
                    su.model,
                    su.total_tokens,
                    su.cost_usd,
                    su.duration_secs,
                    su.files_changed,
                    su.insertions,
                    su.deletions,
                    su.created_at,
                    su.repository,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "session_usage",
            &self.partition_path("session_usage", extract.dev_id),
        )?;

        // 13. run_interventions
        conn.execute_batch(
            "CREATE TABLE run_interventions (
                run_id VARCHAR,
                kind VARCHAR,
                occurred_at VARCHAR,
                repository VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("run_interventions")?;
            for iv in extract.run_interventions {
                app.append_row(params![iv.run_id, iv.kind, iv.at, iv.repository])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "run_interventions",
            &self.partition_path("run_interventions", extract.dev_id),
        )?;

        // 14. sandbox_durations
        conn.execute_batch(
            "CREATE TABLE sandbox_durations (
                run_id VARCHAR,
                duration_secs DOUBLE,
                repository VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("sandbox_durations")?;
            for sd in extract.sandbox_durations {
                app.append_row(params![sd.run_id, sd.duration_secs, sd.repository])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "sandbox_durations",
            &self.partition_path("sandbox_durations", extract.dev_id),
        )?;

        // 15. run_verifications
        conn.execute_batch(
            "CREATE TABLE run_verifications (
                run_id VARCHAR,
                passed_expeditor BIGINT,
                review_recorded BIGINT,
                passed_sous_chef BIGINT,
                repository VARCHAR
            );",
        )?;
        {
            let mut app = conn.appender("run_verifications")?;
            for rv in extract.run_verifications {
                app.append_row(params![
                    rv.run_id,
                    rv.passed_expeditor,
                    rv.review_recorded,
                    rv.passed_sous_chef,
                    rv.repository,
                ])?;
            }
        }
        write_parquet_atomic(
            &conn,
            "run_verifications",
            &self.partition_path("run_verifications", extract.dev_id),
        )?;

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn autonomy_metrics(
        &self,
        conn: &Connection,
        sources: &BTreeMap<String, SourceAccess>,
        repos: &[String],
        developer: Option<&str>,
        cutoff: &str,
        window_days: i64,
        repository_filter: Option<String>,
        now: OffsetDateTime,
    ) -> Result<order_up_core::autonomy::VerifiedAutonomyReport> {
        use order_up_core::autonomy::{build_verified_autonomy_report, RunAutonomyInput};

        let observed_at = format_utc_seconds(now);
        let Some(run_files) = self.table_files("runs", sources) else {
            return Ok(build_verified_autonomy_report(
                &[],
                observed_at,
                window_days,
                None,
                repository_filter,
            ));
        };

        let in_placeholders = vec!["?"; repos.len()].join(", ");
        let dev_clause = if developer.is_some() {
            "AND dev = ?"
        } else {
            ""
        };
        let mut base_binds: Vec<String> = repos.to_vec();
        if let Some(dev) = developer {
            base_binds.push(dev.to_owned());
        }

        // Scoped by `(dev, lower_repo, run_id)` so overlapping run IDs across developers never collide.
        #[derive(Default)]
        struct FleetRunAcc {
            target_id: String,
            repository: String,
            stage: String,
            attempt: i64,
            merged: bool,
            merged_pr_urls: Vec<String>,
            passed_expeditor: bool,
            failed_expeditor_rounds: u64,
            review_recorded: bool,
            passed_sous_chef: bool,
            revision_review_rounds: u64,
            assisted: bool,
            line_cook_provider: Option<String>,
            line_cook_model: Option<String>,
            line_cook_family: Option<String>,
            sous_chef_provider: Option<String>,
            sous_chef_model: Option<String>,
            latest_impl_key: Option<(i64, String, String)>,
            files_changed: Option<u64>,
            insertions: Option<u64>,
            deletions: Option<u64>,
            total_tokens: u64,
            total_cost_usd: f64,
            session_duration_secs: f64,
            sandbox_duration_secs: f64,
        }

        let mut runs_map: BTreeMap<(String, String, String), FleetRunAcc> = BTreeMap::new();
        {
            let mut binds = base_binds.clone();
            binds.push(cutoff.to_owned());
            let sql = format!(
                "SELECT dev, id, target_id, repository, stage, attempt, pr_url
                 FROM read_parquet({run_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}
                   AND try_cast(updated AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                   AND stage IN ('merged', 'done', 'closed', 'failed', 'interrupted', 'cancelled')"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(binds.iter()))?;
            while let Some(row) = rows.next()? {
                let dev: String = row.get(0)?;
                let id: String = row.get(1)?;
                let target_id: String = row.get(2)?;
                let repository: String = row.get(3)?;
                let stage: String = row.get(4)?;
                let attempt: i64 = row.get::<_, i64>(5).unwrap_or(1).max(1);
                let pr_url: Option<String> = row.get(6)?;
                let merged_pr_urls = pr_url.filter(|_| stage == "merged").into_iter().collect();
                let merged = matches!(stage.as_str(), "merged" | "done");
                let key = (dev, repository.to_ascii_lowercase(), id);
                runs_map.insert(
                    key,
                    FleetRunAcc {
                        target_id,
                        repository,
                        stage,
                        attempt,
                        merged,
                        merged_pr_urls,
                        ..Default::default()
                    },
                );
            }
        }

        if runs_map.is_empty() {
            return Ok(build_verified_autonomy_report(
                &[],
                observed_at,
                window_days,
                None,
                repository_filter,
            ));
        }

        // Transitions: merged + historical human Calls (`needs_you`, `ready`, `publication_attention`).
        if let Some(tr_files) = self.table_files("run_transitions", sources) {
            let sql = format!(
                "SELECT dev, lower(repository), run_id, stage, pr_url
                 FROM read_parquet({tr_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(base_binds.iter()))?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?, row.get(2)?);
                let stage: String = row.get(3)?;
                if let Some(acc) = runs_map.get_mut(&key) {
                    if stage == "merged" {
                        acc.merged = true;
                        acc.merged_pr_urls.extend(row.get::<_, Option<String>>(4)?);
                    }
                    if matches!(
                        stage.as_str(),
                        "needs_you" | "ready" | "publication_attention"
                    ) {
                        acc.assisted = true;
                    }
                }
            }
        }

        // Land queue merged evidence.
        if let Some(lq_files) = self.table_files("land_queue", sources) {
            let sql = format!(
                "SELECT dev, lower(repository), run_id, pr_url
                 FROM read_parquet({lq_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND run_id IS NOT NULL
                   AND state = 'merged'
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(base_binds.iter()))?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?, row.get(2)?);
                if let Some(acc) = runs_map.get_mut(&key) {
                    acc.merged = true;
                    acc.merged_pr_urls.extend(row.get::<_, Option<String>>(3)?);
                }
            }
        }

        // Human interventions (`order_amendments` / `pr_owner_feedback`).
        if let Some(iv_files) = self.table_files("run_interventions", sources) {
            let sql = format!(
                "SELECT dev, lower(repository), run_id
                 FROM read_parquet({iv_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(base_binds.iter()))?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?, row.get(2)?);
                if let Some(acc) = runs_map.get_mut(&key) {
                    acc.assisted = true;
                }
            }
        }

        // Coding sessions -> Line Cook model/family.
        if let Some(cs_files) = self.table_files("coding_sessions", sources) {
            let sql = format!(
                "SELECT dev, lower(repository), run_id, attempt, provider, model, coder_family
                 FROM read_parquet({cs_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}
                 ORDER BY attempt ASC"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(base_binds.iter()))?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?, row.get(2)?);
                let provider: String = row.get(4)?;
                let model: String = row.get(5)?;
                let family: Option<String> = row.get(6)?;
                if let Some(acc) = runs_map.get_mut(&key) {
                    if !provider.trim().is_empty() && !model.trim().is_empty() {
                        acc.line_cook_provider = Some(provider);
                        acc.line_cook_model = Some(model);
                        if family.as_deref().is_some_and(|s| !s.trim().is_empty()) {
                            acc.line_cook_family = family;
                        }
                    }
                }
            }
        }

        // Rounds -> Expeditor pass/fail & Sous Chef review verdicts.
        if let Some(rd_files) = self.table_files("rounds", sources) {
            let sql = format!(
                "SELECT dev, lower(repository), run_id, kind, outcome, reviewer_provider
                 FROM read_parquet({rd_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}
                   AND kind IN ('full', 'quick', 'review', 'second_review')
                 ORDER BY attempt ASC, round ASC"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(base_binds.iter()))?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?, row.get(2)?);
                let kind: String = row.get(3)?;
                let outcome: Option<String> = row.get(4)?;
                let rev_provider: Option<String> = row.get(5)?;
                let Some(acc) = runs_map.get_mut(&key) else {
                    continue;
                };
                match kind.as_str() {
                    "full" => match outcome.as_deref() {
                        Some("pass" | "passed") => acc.passed_expeditor = true,
                        Some("fail" | "failed" | "error") => {
                            acc.failed_expeditor_rounds =
                                acc.failed_expeditor_rounds.saturating_add(1);
                        }
                        _ => {}
                    },
                    "quick" => {
                        if matches!(outcome.as_deref(), Some("fail" | "failed")) {
                            acc.failed_expeditor_rounds =
                                acc.failed_expeditor_rounds.saturating_add(1);
                        }
                    }
                    "review" | "second_review" => {
                        acc.review_recorded = true;
                        if let Some(p) = opt_non_empty(rev_provider) {
                            acc.sous_chef_provider.get_or_insert(p);
                        }
                        match outcome.as_deref() {
                            Some("pass" | "passed" | "approve" | "approved") => {
                                acc.passed_sous_chef = true;
                            }
                            Some(
                                "changes" | "revise" | "escalate" | "hold" | "needs_owner"
                                | "needs_you" | "reject" | "rejected",
                            ) => {
                                acc.revision_review_rounds =
                                    acc.revision_review_rounds.saturating_add(1);
                                if matches!(
                                    outcome.as_deref(),
                                    Some("escalate" | "needs_owner" | "needs_you")
                                ) {
                                    acc.assisted = true;
                                }
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }

        // Verification receipts & Buzz build review booleans.
        if let Some(rv_files) = self.table_files("run_verifications", sources) {
            let sql = format!(
                "SELECT dev, lower(repository), run_id, passed_expeditor, review_recorded, passed_sous_chef
                 FROM read_parquet({rv_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(base_binds.iter()))?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?, row.get(2)?);
                if let Some(acc) = runs_map.get_mut(&key) {
                    if row.get::<_, i64>(3).unwrap_or(0) != 0 {
                        acc.passed_expeditor = true;
                    }
                    if row.get::<_, i64>(4).unwrap_or(0) != 0 {
                        acc.review_recorded = true;
                    }
                    if row.get::<_, i64>(5).unwrap_or(0) != 0 {
                        acc.passed_sous_chef = true;
                    }
                }
            }
        }

        // Session usage: final `implement` attempt LOC + total tokens/cost/duration + Sous Chef model.
        if let Some(su_files) = self.table_files("session_usage", sources) {
            let sql = format!(
                "SELECT dev, lower(repository), run_id, id, attempt, role, provider, model,
                        total_tokens, cost_usd, duration_secs, files_changed, insertions, deletions, created_at
                 FROM read_parquet({su_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}
                 ORDER BY attempt ASC, created_at ASC, id ASC"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(base_binds.iter()))?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?, row.get(2)?);
                let Some(acc) = runs_map.get_mut(&key) else {
                    continue;
                };
                let id: String = row.get(3)?;
                let attempt: i64 = row.get::<_, i64>(4).unwrap_or(1).max(1);
                let role: String = row.get(5)?;
                let provider: String = row.get(6)?;
                let model: String = row.get(7)?;
                let tokens = row.get::<_, i64>(8).unwrap_or(0).max(0) as u64;
                let cost = row.get::<_, f64>(9).unwrap_or(0.0);
                let dur = row.get::<_, f64>(10).unwrap_or(0.0);
                let files = row.get::<_, i64>(11).unwrap_or(0).max(0) as u64;
                let ins = row.get::<_, i64>(12).unwrap_or(0).max(0) as u64;
                let del = row.get::<_, i64>(13).unwrap_or(0).max(0) as u64;
                let created_at: String = row.get(14)?;

                acc.total_tokens = acc.total_tokens.saturating_add(tokens);
                if cost.is_finite() && cost > 0.0 {
                    acc.total_cost_usd += cost;
                }
                if dur.is_finite() && dur > 0.0 {
                    acc.session_duration_secs += dur;
                }
                if role == "implement" {
                    if !provider.trim().is_empty() && !model.trim().is_empty() {
                        acc.line_cook_provider.get_or_insert(provider);
                        acc.line_cook_model.get_or_insert(model);
                    }
                    let impl_key = (attempt, created_at, id);
                    if acc
                        .latest_impl_key
                        .as_ref()
                        .is_none_or(|existing| impl_key >= *existing)
                    {
                        acc.latest_impl_key = Some(impl_key);
                        acc.files_changed = Some(files);
                        acc.insertions = Some(ins);
                        acc.deletions = Some(del);
                    }
                } else if matches!(role.as_str(), "review" | "second-review")
                    && !provider.trim().is_empty()
                    && !model.trim().is_empty()
                {
                    acc.sous_chef_provider = Some(provider);
                    acc.sous_chef_model = Some(model);
                }
            }
        }

        // Sandbox durations from `execution_intervals`.
        if let Some(sd_files) = self.table_files("sandbox_durations", sources) {
            let sql = format!(
                "SELECT dev, lower(repository), run_id, duration_secs
                 FROM read_parquet({sd_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(params_from_iter(base_binds.iter()))?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?, row.get(2)?);
                let dur = row.get::<_, f64>(3).unwrap_or(0.0);
                if dur.is_finite() && dur > 0.0 {
                    if let Some(acc) = runs_map.get_mut(&key) {
                        acc.sandbox_duration_secs += dur;
                    }
                }
            }
        }

        let inputs: Vec<RunAutonomyInput> = runs_map
            .into_values()
            .map(|acc| {
                let retry_count = (acc.attempt.max(1) as u64).max(
                    1u64.saturating_add(acc.failed_expeditor_rounds)
                        .saturating_add(acc.revision_review_rounds),
                );
                let sandbox_minutes = if acc.sandbox_duration_secs > 0.0 {
                    Some(acc.sandbox_duration_secs / 60.0)
                } else if acc.session_duration_secs > 0.0 {
                    Some(acc.session_duration_secs / 60.0)
                } else {
                    None
                };
                RunAutonomyInput {
                    target_id: acc.target_id,
                    repository: acc.repository,
                    forge_authority: None,
                    stage: acc.stage,
                    merged: acc.merged,
                    merged_pr_urls: acc.merged_pr_urls,
                    passed_expeditor: acc.passed_expeditor,
                    review_recorded: acc.review_recorded,
                    passed_sous_chef: acc.passed_sous_chef,
                    retry_count,
                    assisted: acc.assisted,
                    files_changed: acc.files_changed,
                    insertions: acc.insertions,
                    deletions: acc.deletions,
                    total_tokens: acc.total_tokens,
                    total_cost_usd: acc.total_cost_usd,
                    sandbox_minutes,
                    line_cook_provider: acc.line_cook_provider,
                    line_cook_model: acc.line_cook_model,
                    line_cook_family: acc.line_cook_family,
                    sous_chef_provider: acc.sous_chef_provider,
                    sous_chef_model: acc.sous_chef_model,
                    sous_chef_family: None,
                }
            })
            .collect();

        Ok(build_verified_autonomy_report(
            &inputs,
            observed_at,
            window_days,
            None,
            repository_filter,
        ))
    }

    fn recovery_metrics(
        &self,
        conn: &Connection,
        sources: &BTreeMap<String, SourceAccess>,
        repos: &[String],
        developer: Option<&str>,
        cutoff: &str,
        now: OffsetDateTime,
    ) -> Result<Vec<FleetRecovery>> {
        let Some(files) = self.table_files("verifier_events", sources) else {
            return Ok(Vec::new());
        };
        let sql = format!(
            include_str!("recovery.sql"),
            files = files,
            repos = vec!["?"; repos.len()].join(", "),
            developer = if developer.is_some() { "AND dev=?" } else { "" }
        );
        let mut binds = repos.to_vec();
        if let Some(dev) = developer {
            binds.push(dev.into());
        }
        binds.push(cutoff.into());
        binds.push(format_utc_seconds(now));
        let mut stmt = conn.prepare(&sql)?;
        let mut rows = stmt.query(params_from_iter(binds.iter()))?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            let count = |i: usize| row.get::<_, i64>(i).map(|n| n.max(0) as u64);
            result.push(FleetRecovery {
                provider: row.get(0)?,
                model: row.get(1)?,
                developers: count(2)?,
                runs: count(3)?,
                first_attempts: count(4)?,
                first_attempt_successes: count(5)?,
                retries: count(6)?,
                stage_failures: count(7)?,
                stage_passes: count(8)?,
                replays: count(9)?,
                recoveries: count(10)?,
                unresolved_stages: count(11)?,
                timed_recoveries: count(12)?,
                median_seconds_to_green: row.get(13)?,
            });
        }
        Ok(result)
    }

    /// Executes DuckDB company-wide analytics over Hive-partitioned Parquet files
    /// (`union_by_name = true`), enforcing fail-closed `allowed_repos` on every query.
    #[allow(clippy::too_many_arguments)]
    pub fn query_analytics(
        &self,
        now: OffsetDateTime,
        window: FleetAnalyticsWindow,
        allowed_repos: &BTreeSet<String>,
        sources: &BTreeMap<String, SourceAccess>,
        repo_filter: Option<&str>,
        dev_filter: Option<&str>,
        open_flake_issues: &BTreeMap<(String, String), String>,
        test_health_window_days: u32,
    ) -> std::result::Result<FleetAnalytics, AnalyticsError> {
        let normalized_repo_filter = repo_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let normalized_dev_filter = dev_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        // Enforce explicit repo filter against caller ACL fail-closed.
        if let Some(ref requested_repo) = normalized_repo_filter {
            if !order_up_core::digest::repo_allowed(Some(requested_repo), Some(allowed_repos)) {
                return Err(AnalyticsError::ForbiddenRepo(requested_repo.clone()));
            }
        }

        // Effective repo allowlist (lowercased for case-insensitive GitHub slug match).
        let effective_repos: Vec<String> = match normalized_repo_filter.as_ref() {
            Some(single) => vec![single.to_ascii_lowercase()],
            None => allowed_repos
                .iter()
                .map(|r| r.trim().to_ascii_lowercase())
                .filter(|r| !r.is_empty())
                .collect(),
        };

        let empty_report = || FleetAnalytics {
            schema_version: FLEET_SCHEMA_VERSION,
            observed_at: format_utc_seconds(now),
            window: window.as_str().to_owned(),
            window_hours: window.hours(),
            repository_filter: normalized_repo_filter.clone(),
            developer_filter: normalized_dev_filter.clone(),
            throughput: FleetThroughputSummary::default(),
            by_repository: Vec::new(),
            by_developer: Vec::new(),
            cycle_times: Vec::new(),
            models: Vec::new(),
            recovery: Vec::new(),
            rollouts: Vec::new(),
            test_health: TestHealthReport {
                window_days: test_health_window_days,
                repository: normalized_repo_filter.clone(),
                query: None,
                counts: Default::default(),
                tests: Vec::new(),
            },
            eval_summary: FleetEvalSummary::default(),
            model_evals: Vec::new(),
            recent_eval_runs: Vec::new(),
            lessons_summary: FleetLessonsSummary::default(),
            top_repeat_rules: Vec::new(),
            autonomy: None,
        };

        if effective_repos.is_empty() || sources.is_empty() {
            return Ok(empty_report());
        }

        let cutoff = now - Duration::hours(i64::from(window.hours()));
        let cutoff_iso = format_utc_seconds(cutoff);
        let cutoff_unix = cutoff.unix_timestamp() as f64;

        let conn = Connection::open_in_memory()
            .context("failed to open DuckDB connection")
            .map_err(AnalyticsError::Internal)?;

        let in_placeholders = vec!["?"; effective_repos.len()].join(", ");

        let mut throughput = FleetThroughputSummary::default();
        let mut by_repository = Vec::new();
        let mut by_developer = Vec::new();
        let mut cycle_times = Vec::new();
        let mut models = Vec::new();
        let mut rollouts = Vec::new();

        // --- 1. Throughput, per-repo velocity, per-dev velocity from `runs` ---
        if let Some(runs_files) = self.table_files("runs", sources) {
            let dev_clause = if normalized_dev_filter.is_some() {
                " AND dev = ?"
            } else {
                ""
            };

            let mut bind_vals: Vec<String> = effective_repos.clone();
            if let Some(ref d) = normalized_dev_filter {
                bind_vals.push(d.clone());
            }
            bind_vals.push(cutoff_iso.clone());
            bind_vals.push(cutoff_iso.clone());

            let active_stages = "'claiming','queued','preparing','coding','packaging','verification_queued','checking','review_queued','reviewing','publish_queued','publishing','publication_retry'";
            let verified_stages = "'review_queued','reviewing','ready','publish_queued','publishing','publication_retry','pr_open','merged','done'";

            let sql_throughput = format!(
                "WITH scoped AS (
                    SELECT dev, id, repository, stage, pr_url, created, updated
                    FROM read_parquet({runs_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                    WHERE repository IS NOT NULL
                      AND lower(repository) IN ({in_placeholders})
                      {dev_clause}
                      AND (
                        try_cast(updated AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                        OR try_cast(created AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                        OR stage IN ({active_stages})
                      )
                )
                SELECT
                    COUNT(*)::BIGINT AS started,
                    COUNT(*) FILTER (WHERE stage IN ({verified_stages}))::BIGINT AS verified,
                    COUNT(*) FILTER (WHERE pr_url IS NOT NULL AND pr_url != '' OR stage IN ('pr_open','merged','done'))::BIGINT AS pr_opened,
                    COUNT(*) FILTER (WHERE stage IN ('merged','done'))::BIGINT AS merged,
                    COUNT(*) FILTER (WHERE stage = 'failed')::BIGINT AS failed,
                    COUNT(*) FILTER (WHERE stage IN ({active_stages}))::BIGINT AS active
                FROM scoped"
            );
            {
                let mut stmt = conn.prepare(&sql_throughput).map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(bind_vals.iter()))
                    .map_err(anyhow::Error::from)?;
                if let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    throughput = FleetThroughputSummary {
                        started: row.get::<_, i64>(0).unwrap_or(0).max(0) as u64,
                        verified: row.get::<_, i64>(1).unwrap_or(0).max(0) as u64,
                        pr_opened: row.get::<_, i64>(2).unwrap_or(0).max(0) as u64,
                        merged: row.get::<_, i64>(3).unwrap_or(0).max(0) as u64,
                        failed: row.get::<_, i64>(4).unwrap_or(0).max(0) as u64,
                        active: row.get::<_, i64>(5).unwrap_or(0).max(0) as u64,
                    };
                }
            }

            // Enrich `verified` from `run_transitions` if present (catches runs that verified
            // and later transitioned or failed in review).
            if let Some(tr_files) = self.table_files("run_transitions", sources) {
                let mut tr_binds: Vec<String> = effective_repos.clone();
                if let Some(ref d) = normalized_dev_filter {
                    tr_binds.push(d.clone());
                }
                tr_binds.push(cutoff_iso.clone());
                let sql_verified = format!(
                    "SELECT COUNT(DISTINCT dev || ':' || run_id)::BIGINT
                     FROM read_parquet({tr_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                     WHERE repository IS NOT NULL
                       AND lower(repository) IN ({in_placeholders})
                       {dev_clause}
                       AND try_cast(stamp AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                       AND stage IN ({verified_stages})"
                );
                let mut stmt = conn.prepare(&sql_verified).map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(tr_binds.iter()))
                    .map_err(anyhow::Error::from)?;
                if let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    let from_tr = row.get::<_, i64>(0).unwrap_or(0).max(0) as u64;
                    throughput.verified = throughput.verified.max(from_tr);
                }
            }

            // Per-repository velocity
            let sql_by_repo = format!(
                "WITH scoped AS (
                    SELECT dev, repository, stage, pr_url
                    FROM read_parquet({runs_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                    WHERE repository IS NOT NULL
                      AND lower(repository) IN ({in_placeholders})
                      {dev_clause}
                      AND (
                        try_cast(updated AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                        OR try_cast(created AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                        OR stage IN ({active_stages})
                      )
                )
                SELECT
                    repository,
                    COUNT(*)::BIGINT AS started,
                    COUNT(*) FILTER (WHERE pr_url IS NOT NULL AND pr_url != '' OR stage IN ('pr_open','merged','done'))::BIGINT AS pr_opened,
                    COUNT(*) FILTER (WHERE stage IN ('merged','done'))::BIGINT AS merged,
                    COUNT(*) FILTER (WHERE stage = 'failed')::BIGINT AS failed,
                    COUNT(*) FILTER (WHERE stage IN ({active_stages}))::BIGINT AS active,
                    COUNT(DISTINCT dev)::BIGINT AS developers
                FROM scoped
                GROUP BY repository
                ORDER BY merged DESC, started DESC, repository ASC"
            );
            {
                let mut stmt = conn.prepare(&sql_by_repo).map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(bind_vals.iter()))
                    .map_err(anyhow::Error::from)?;
                while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    by_repository.push(FleetRepoVelocity {
                        repository: row.get(0).map_err(anyhow::Error::from)?,
                        started: row.get::<_, i64>(1).unwrap_or(0).max(0) as u64,
                        pr_opened: row.get::<_, i64>(2).unwrap_or(0).max(0) as u64,
                        merged: row.get::<_, i64>(3).unwrap_or(0).max(0) as u64,
                        failed: row.get::<_, i64>(4).unwrap_or(0).max(0) as u64,
                        active: row.get::<_, i64>(5).unwrap_or(0).max(0) as u64,
                        developers: row.get::<_, i64>(6).unwrap_or(0).max(0) as usize,
                    });
                }
            }

            // Per-developer velocity (enriched with optional team/role sidecar)
            let sql_by_dev = format!(
                "WITH scoped AS (
                    SELECT dev, stage, pr_url
                    FROM read_parquet({runs_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                    WHERE repository IS NOT NULL
                      AND lower(repository) IN ({in_placeholders})
                      {dev_clause}
                      AND (
                        try_cast(updated AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                        OR try_cast(created AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                        OR stage IN ({active_stages})
                      )
                )
                SELECT
                    dev,
                    COUNT(*)::BIGINT AS started,
                    COUNT(*) FILTER (WHERE pr_url IS NOT NULL AND pr_url != '' OR stage IN ('pr_open','merged','done'))::BIGINT AS pr_opened,
                    COUNT(*) FILTER (WHERE stage IN ('merged','done'))::BIGINT AS merged,
                    COUNT(*) FILTER (WHERE stage IN ({active_stages}))::BIGINT AS active
                FROM scoped
                GROUP BY dev
                ORDER BY merged DESC, started DESC, dev ASC"
            );
            {
                let mut stmt = conn.prepare(&sql_by_dev).map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(bind_vals.iter()))
                    .map_err(anyhow::Error::from)?;
                while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    let dev_id: String = row.get(0).map_err(anyhow::Error::from)?;
                    let dim = self.0.developers.lookup(&dev_id);
                    by_developer.push(FleetDeveloperVelocity {
                        dev_id,
                        team: dim.and_then(|d| d.team.clone()),
                        role: dim.and_then(|d| d.role.clone()),
                        started: row.get::<_, i64>(1).unwrap_or(0).max(0) as u64,
                        pr_opened: row.get::<_, i64>(2).unwrap_or(0).max(0) as u64,
                        merged: row.get::<_, i64>(3).unwrap_or(0).max(0) as u64,
                        active: row.get::<_, i64>(4).unwrap_or(0).max(0) as u64,
                    });
                }
            }
        }

        // --- 2. Station cycle times p50 / p90 from `run_transitions` ---
        if let Some(tr_files) = self.table_files("run_transitions", sources) {
            let dev_clause = if normalized_dev_filter.is_some() {
                " AND dev = ?"
            } else {
                ""
            };
            let mut tr_binds: Vec<String> = effective_repos.clone();
            if let Some(ref d) = normalized_dev_filter {
                tr_binds.push(d.clone());
            }
            tr_binds.push(cutoff_iso.clone());

            let sql_cycle = format!(
                "WITH ordered AS (
                    SELECT
                        dev,
                        run_id,
                        attempt,
                        stage,
                        try_cast(stamp AS TIMESTAMPTZ) AS ts
                    FROM read_parquet({tr_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                    WHERE repository IS NOT NULL
                      AND lower(repository) IN ({in_placeholders})
                      {dev_clause}
                      AND try_cast(stamp AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                ),
                durations AS (
                    SELECT
                        stage,
                        epoch(LEAD(ts) OVER (PARTITION BY dev, run_id, attempt ORDER BY ts) - ts) AS dur_secs
                    FROM ordered
                    WHERE ts IS NOT NULL
                )
                SELECT
                    stage,
                    COUNT(*)::BIGINT AS samples,
                    quantile_cont(dur_secs, 0.50) AS p50_secs,
                    quantile_cont(dur_secs, 0.90) AS p90_secs
                FROM durations
                WHERE dur_secs IS NOT NULL AND dur_secs >= 0 AND dur_secs <= 604800
                GROUP BY stage
                ORDER BY p50_secs DESC, stage ASC"
            );
            let mut stmt = conn.prepare(&sql_cycle).map_err(anyhow::Error::from)?;
            let mut rows = stmt
                .query(params_from_iter(tr_binds.iter()))
                .map_err(anyhow::Error::from)?;
            while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                cycle_times.push(FleetStageCycleTime {
                    stage: row.get(0).map_err(anyhow::Error::from)?,
                    samples: row.get::<_, i64>(1).unwrap_or(0).max(0) as u64,
                    p50_secs: round1(row.get::<_, f64>(2).unwrap_or(0.0)),
                    p90_secs: round1(row.get::<_, f64>(3).unwrap_or(0.0)),
                });
            }
        }

        // --- 3. Model / provider pass & rework rates from `coding_sessions` + `rounds` ---
        if let Some(cs_files) = self.table_files("coding_sessions", sources) {
            let dev_clause = if normalized_dev_filter.is_some() {
                " AND cs.dev = ?"
            } else {
                ""
            };
            let mut m_binds: Vec<String> = effective_repos.clone();
            if let Some(ref d) = normalized_dev_filter {
                m_binds.push(d.clone());
            }

            let sql_models = if let Some(rnd_files) = self.table_files("rounds", sources) {
                format!(
                    "WITH cs AS (
                        SELECT cs.dev, cs.run_id, cs.attempt, cs.provider, cs.model, cs.repository
                        FROM read_parquet({cs_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true) AS cs
                        WHERE cs.repository IS NOT NULL
                          AND lower(cs.repository) IN ({in_placeholders})
                          {dev_clause}
                    ),
                    rnd AS (
                        SELECT dev, repository, run_id, attempt, outcome, started, finished
                        FROM read_parquet({rnd_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                    )
                    SELECT
                        cs.provider,
                        cs.model,
                        COUNT(DISTINCT cs.dev || ':' || cs.run_id || ':' || CAST(cs.attempt AS VARCHAR))::BIGINT AS sessions,
                        COUNT(rnd.outcome)::BIGINT AS review_rounds,
                        COUNT(*) FILTER (WHERE lower(coalesce(rnd.outcome, '')) IN ('pass', 'passed', 'approved', 'clean', 'ok'))::BIGINT AS passed_rounds,
                        COUNT(*) FILTER (WHERE lower(coalesce(rnd.outcome, '')) IN ('rework', 'fail', 'failed', 'changes_requested', 'rejected'))::BIGINT AS rework_rounds
                    FROM cs
                    LEFT JOIN rnd
                      ON cs.dev = rnd.dev AND cs.repository = rnd.repository AND cs.run_id = rnd.run_id AND cs.attempt = rnd.attempt
                    GROUP BY cs.provider, cs.model
                    ORDER BY sessions DESC, cs.provider ASC, cs.model ASC"
                )
            } else {
                format!(
                    "SELECT
                        cs.provider,
                        cs.model,
                        COUNT(DISTINCT cs.dev || ':' || cs.run_id || ':' || CAST(cs.attempt AS VARCHAR))::BIGINT AS sessions,
                        0::BIGINT AS review_rounds,
                        0::BIGINT AS passed_rounds,
                        0::BIGINT AS rework_rounds
                    FROM read_parquet({cs_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true) AS cs
                    WHERE cs.repository IS NOT NULL
                      AND lower(cs.repository) IN ({in_placeholders})
                      {dev_clause}
                    GROUP BY cs.provider, cs.model
                    ORDER BY sessions DESC, cs.provider ASC, cs.model ASC"
                )
            };

            let mut stmt = conn.prepare(&sql_models).map_err(anyhow::Error::from)?;
            let mut rows = stmt
                .query(params_from_iter(m_binds.iter()))
                .map_err(anyhow::Error::from)?;
            while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                let sessions = row.get::<_, i64>(2).unwrap_or(0).max(0) as u64;
                let review_rounds = row.get::<_, i64>(3).unwrap_or(0).max(0) as u64;
                let passed_rounds = row.get::<_, i64>(4).unwrap_or(0).max(0) as u64;
                let rework_rounds = row.get::<_, i64>(5).unwrap_or(0).max(0) as u64;
                let denom = review_rounds as f64;
                let pass_rate = if review_rounds > 0 {
                    round3(passed_rounds as f64 / denom)
                } else {
                    0.0
                };
                let rework_rate = if review_rounds > 0 {
                    round3(rework_rounds as f64 / denom)
                } else {
                    0.0
                };
                models.push(FleetModelMetrics {
                    provider: row.get(0).map_err(anyhow::Error::from)?,
                    model: row.get(1).map_err(anyhow::Error::from)?,
                    sessions,
                    review_rounds,
                    passed_rounds,
                    rework_rounds,
                    pass_rate,
                    rework_rate,
                });
            }
        }

        // --- 4. Delivery rollout durations from `delivery_rollouts` ---
        if let Some(dr_files) = self.table_files("delivery_rollouts", sources) {
            let dev_clause = if normalized_dev_filter.is_some() {
                " AND dev = ?"
            } else {
                ""
            };
            let mut dr_binds: Vec<duckdb::types::Value> = effective_repos
                .iter()
                .cloned()
                .map(duckdb::types::Value::Text)
                .collect();
            if let Some(ref d) = normalized_dev_filter {
                dr_binds.push(duckdb::types::Value::Text(d.clone()));
            }
            dr_binds.push(duckdb::types::Value::Double(cutoff_unix));

            let sql_rollouts = format!(
                "SELECT
                    repository,
                    environment,
                    COUNT(*)::BIGINT AS rollouts,
                    quantile_cont(duration, 0.50) FILTER (WHERE duration IS NOT NULL AND duration >= 0) AS p50_dur,
                    quantile_cont(duration, 0.90) FILTER (WHERE duration IS NOT NULL AND duration >= 0) AS p90_dur
                FROM read_parquet({dr_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                WHERE repository IS NOT NULL
                  AND lower(repository) IN ({in_placeholders})
                  {dev_clause}
                  AND observed >= ?
                GROUP BY repository, environment
                ORDER BY rollouts DESC, repository ASC, environment ASC"
            );
            let mut stmt = conn.prepare(&sql_rollouts).map_err(anyhow::Error::from)?;
            let mut rows = stmt
                .query(params_from_iter(dr_binds.iter()))
                .map_err(anyhow::Error::from)?;
            while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                rollouts.push(FleetRolloutStats {
                    repository: row.get(0).map_err(anyhow::Error::from)?,
                    environment: row.get(1).map_err(anyhow::Error::from)?,
                    rollouts: row.get::<_, i64>(2).unwrap_or(0).max(0) as u64,
                    p50_duration_secs: row.get::<_, Option<f64>>(3).ok().flatten().map(round1),
                    p90_duration_secs: row.get::<_, Option<f64>>(4).ok().flatten().map(round1),
                });
            }
        }

        // --- 5. Org-wide Test Health leaderboard from `test_outcomes` ---
        let mut observations = Vec::new();
        if let Some(to_files) = self.table_files("test_outcomes", sources) {
            let dev_clause = if normalized_dev_filter.is_some() {
                " AND dev = ?"
            } else {
                ""
            };
            let test_cutoff = now - Duration::days(i64::from(test_health_window_days.max(1)));
            let test_cutoff_iso = format_utc_seconds(test_cutoff);
            let mut to_binds: Vec<String> = effective_repos.clone();
            if let Some(ref d) = normalized_dev_filter {
                to_binds.push(d.clone());
            }
            to_binds.push(test_cutoff_iso);

            let sql_tests = format!(
                "SELECT repository, test_name, source, outcome, head, branch, run_id, observed_at
                 FROM read_parquet({to_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}
                   AND try_cast(observed_at AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                 ORDER BY observed_at DESC
                 LIMIT 10000"
            );
            let mut stmt = conn.prepare(&sql_tests).map_err(anyhow::Error::from)?;
            let mut rows = stmt
                .query(params_from_iter(to_binds.iter()))
                .map_err(anyhow::Error::from)?;
            while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                let outcome_raw: String = row.get(3).map_err(anyhow::Error::from)?;
                let Some(outcome) = TestOutcome::parse(&outcome_raw) else {
                    return Err(AnalyticsError::Internal(anyhow::anyhow!(
                        "Unknown stored test outcome in warehouse: {outcome_raw}"
                    )));
                };
                observations.push(TestOutcomeObservation {
                    repository: row.get(0).map_err(anyhow::Error::from)?,
                    test_name: row.get(1).map_err(anyhow::Error::from)?,
                    source: row.get(2).map_err(anyhow::Error::from)?,
                    outcome,
                    head: row.get(4).ok(),
                    branch: row.get(5).ok(),
                    run_id: row.get(6).ok(),
                    detail_url: None,
                    observed_at: row.get(7).map_err(anyhow::Error::from)?,
                });
            }
        }

        let test_health = summarize_test_health(
            &observations,
            open_flake_issues,
            normalized_repo_filter.as_deref(),
            None,
            None,
            test_health_window_days,
            100,
        );

        // --- 6. Cross-host Eval Runs & Model Eval Scorecard from `eval_runs` + `eval_trials` ---
        // Fail-closed ACL:
        // - Repo-scoped runs (benchmarks or repo-tagged review evals) require `lower(repository) IN (effective_repos)`.
        // - Synthetic repo-agnostic `review_eval` runs (`repository IS NULL` and `target_id IS NULL`)
        //   require full source access and no explicit
        //   `?repo=` filter narrows to a single repository.
        let mut eval_summary = FleetEvalSummary::default();
        let mut model_evals = Vec::new();
        let mut recent_eval_runs = Vec::new();

        if let Some(er_files) = self.table_files("eval_runs", sources) {
            let full_sources: Vec<_> = sources
                .iter()
                .filter(|(_, access)| **access == SourceAccess::Full)
                .map(|(dev, _)| format!("'{}'", sql_escape_literal(dev)))
                .collect();
            let eval_repo_acl = if normalized_repo_filter.is_some() || full_sources.is_empty() {
                format!(
                    "(r.repository IS NOT NULL AND trim(r.repository) != '' AND lower(r.repository) IN ({in_placeholders}))"
                )
            } else {
                format!(
                    "((r.repository IS NOT NULL AND trim(r.repository) != '' AND lower(r.repository) IN ({in_placeholders})) \
                      OR (r.dev IN ({}) AND r.kind = 'review_eval' AND r.repository IS NULL AND r.target_id IS NULL))",
                    full_sources.join(", ")
                )
            };
            let eval_dev_clause = if normalized_dev_filter.is_some() {
                " AND r.dev = ?"
            } else {
                ""
            };
            let mut er_binds: Vec<String> = effective_repos.clone();
            if let Some(ref d) = normalized_dev_filter {
                er_binds.push(d.clone());
            }
            er_binds.push(cutoff_iso.clone());

            // 6a. Aggregate eval_summary
            let sql_eval_summary = format!(
                "WITH scoped AS (
                    SELECT
                        r.dev,
                        r.kind,
                        r.status,
                        r.total_trials,
                        r.created_at
                    FROM read_parquet({er_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true) AS r
                    WHERE {eval_repo_acl}
                      {eval_dev_clause}
                      AND (
                        try_cast(r.created_at AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                        OR r.status IN ('queued', 'running')
                      )
                )
                SELECT
                    COUNT(*)::BIGINT AS total_runs,
                    COUNT(*) FILTER (WHERE kind = 'review_eval')::BIGINT AS review_eval_runs,
                    COUNT(*) FILTER (WHERE kind = 'benchmark')::BIGINT AS benchmark_runs,
                    COUNT(*) FILTER (WHERE status = 'completed')::BIGINT AS completed_runs,
                    COUNT(*) FILTER (WHERE status = 'failed')::BIGINT AS failed_runs,
                    COUNT(*) FILTER (WHERE status IN ('queued', 'running'))::BIGINT AS running_runs,
                    COALESCE(SUM(total_trials), 0)::BIGINT AS total_trials,
                    COUNT(DISTINCT dev)::BIGINT AS developers,
                    MAX(created_at) AS last_run_at
                FROM scoped"
            );
            {
                let mut stmt = conn
                    .prepare(&sql_eval_summary)
                    .map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(er_binds.iter()))
                    .map_err(anyhow::Error::from)?;
                if let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    eval_summary = FleetEvalSummary {
                        total_runs: row.get::<_, i64>(0).unwrap_or(0).max(0) as u64,
                        review_eval_runs: row.get::<_, i64>(1).unwrap_or(0).max(0) as u64,
                        benchmark_runs: row.get::<_, i64>(2).unwrap_or(0).max(0) as u64,
                        completed_runs: row.get::<_, i64>(3).unwrap_or(0).max(0) as u64,
                        failed_runs: row.get::<_, i64>(4).unwrap_or(0).max(0) as u64,
                        running_runs: row.get::<_, i64>(5).unwrap_or(0).max(0) as u64,
                        total_trials: row.get::<_, i64>(6).unwrap_or(0).max(0) as u64,
                        developers: row.get::<_, i64>(7).unwrap_or(0).max(0) as usize,
                        last_run_at: opt_non_empty(row.get::<_, Option<String>>(8).ok().flatten()),
                    };
                }
            }

            // 6b. Recent sanitized eval runs
            let sql_recent_evals = format!(
                "SELECT
                    r.dev,
                    r.id,
                    r.kind,
                    r.suite_slug,
                    r.title,
                    r.status,
                    r.trigger_source,
                    r.repository,
                    r.baseline_provider,
                    r.baseline_model,
                    r.challenger_provider,
                    r.challenger_model,
                    r.total_trials,
                    r.passed_trials,
                    r.failed_trials,
                    r.error_trials,
                    r.false_holds,
                    r.defects_passed,
                    r.blocker_misses,
                    r.total_elapsed_ms,
                    r.total_tokens,
                    r.created_at,
                    r.finished_at
                FROM read_parquet({er_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true) AS r
                WHERE {eval_repo_acl}
                  {eval_dev_clause}
                  AND (
                    try_cast(r.created_at AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                    OR r.status IN ('queued', 'running')
                  )
                ORDER BY r.created_at DESC, r.dev ASC, r.id ASC
                LIMIT 30"
            );
            {
                let mut stmt = conn
                    .prepare(&sql_recent_evals)
                    .map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(er_binds.iter()))
                    .map_err(anyhow::Error::from)?;
                while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    recent_eval_runs.push(FleetEvalRunSummary {
                        dev_id: row.get(0).map_err(anyhow::Error::from)?,
                        id: row.get(1).map_err(anyhow::Error::from)?,
                        kind: row.get(2).map_err(anyhow::Error::from)?,
                        suite_slug: row.get(3).map_err(anyhow::Error::from)?,
                        title: row.get(4).map_err(anyhow::Error::from)?,
                        status: row.get(5).map_err(anyhow::Error::from)?,
                        trigger_source: row.get(6).map_err(anyhow::Error::from)?,
                        repository: opt_non_empty(row.get::<_, Option<String>>(7).ok().flatten()),
                        baseline_provider: opt_non_empty(
                            row.get::<_, Option<String>>(8).ok().flatten(),
                        ),
                        baseline_model: opt_non_empty(
                            row.get::<_, Option<String>>(9).ok().flatten(),
                        ),
                        challenger_provider: opt_non_empty(
                            row.get::<_, Option<String>>(10).ok().flatten(),
                        ),
                        challenger_model: opt_non_empty(
                            row.get::<_, Option<String>>(11).ok().flatten(),
                        ),
                        total_trials: row.get::<_, i64>(12).unwrap_or(0).max(0) as u64,
                        passed_trials: row.get::<_, i64>(13).unwrap_or(0).max(0) as u64,
                        failed_trials: row.get::<_, i64>(14).unwrap_or(0).max(0) as u64,
                        error_trials: row.get::<_, i64>(15).unwrap_or(0).max(0) as u64,
                        false_holds: row.get::<_, i64>(16).unwrap_or(0).max(0) as u64,
                        defects_passed: row.get::<_, i64>(17).unwrap_or(0).max(0) as u64,
                        blocker_misses: row.get::<_, i64>(18).unwrap_or(0).max(0) as u64,
                        total_elapsed_ms: row.get::<_, i64>(19).unwrap_or(0).max(0) as u64,
                        total_tokens: row.get::<_, i64>(20).unwrap_or(0).max(0) as u64,
                        created_at: row.get(21).map_err(anyhow::Error::from)?,
                        finished_at: opt_non_empty(row.get::<_, Option<String>>(22).ok().flatten()),
                    });
                }
            }

            // 6c. Cross-host per-(provider, model, topology) scorecard over completed runs
            if let Some(et_files) = self.table_files("eval_trials", sources) {
                let sql_model_evals = format!(
                    "WITH scoped_runs AS (
                        SELECT r.dev, r.id, r.repository, r.kind, r.created_at
                        FROM read_parquet({er_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true) AS r
                        WHERE {eval_repo_acl}
                          {eval_dev_clause}
                          AND r.status = 'completed'
                          AND try_cast(r.created_at AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                    ),
                    trials AS (
                        SELECT
                            t.dev,
                            t.eval_run_id,
                            r.kind,
                            r.created_at AS run_created_at,
                            t.provider,
                            t.model,
                            NULLIF(trim(coalesce(t.topology, '')), '') AS topology,
                            t.outcome,
                            t.passed,
                            t.false_hold,
                            t.defect_passed,
                            t.expected_location_missed,
                            t.elapsed_ms,
                            t.total_tokens,
                            t.advisor_calls,
                            t.advisor_rescued
                        FROM read_parquet({et_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true) AS t
                        INNER JOIN scoped_runs AS r
                          ON t.dev = r.dev AND t.eval_run_id = r.id AND t.repository IS NOT DISTINCT FROM r.repository
                        WHERE t.provider IS NOT NULL AND trim(t.provider) != ''
                          AND t.model IS NOT NULL AND trim(t.model) != ''
                    )
                    SELECT
                        provider,
                        model,
                        topology,
                        COUNT(DISTINCT dev)::BIGINT AS developers,
                        COUNT(DISTINCT dev || ':' || eval_run_id)::BIGINT AS eval_runs,
                        COUNT(*) FILTER (WHERE kind = 'review_eval')::BIGINT AS review_eval_trials,
                        COUNT(*) FILTER (WHERE kind = 'review_eval' AND expected_location_missed IS NULL AND outcome != 'error')::BIGINT AS review_clean_trials,
                        COUNT(*) FILTER (WHERE kind = 'review_eval' AND expected_location_missed IS NOT NULL AND outcome != 'error')::BIGINT AS review_defect_trials,
                        COALESCE(SUM(false_hold) FILTER (WHERE kind = 'review_eval'), 0)::BIGINT AS false_holds,
                        COALESCE(SUM(defect_passed) FILTER (WHERE kind = 'review_eval'), 0)::BIGINT AS defects_passed,
                        COUNT(*) FILTER (WHERE kind = 'review_eval' AND expected_location_missed = 1)::BIGINT AS location_misses,
                        COUNT(*) FILTER (WHERE kind = 'review_eval' AND outcome = 'error')::BIGINT AS review_errors,
                        COALESCE(SUM(elapsed_ms) FILTER (WHERE kind = 'review_eval'), 0)::BIGINT AS review_sum_elapsed_ms,
                        COUNT(*) FILTER (WHERE kind = 'benchmark')::BIGINT AS benchmark_trials,
                        COALESCE(SUM(passed) FILTER (WHERE kind = 'benchmark'), 0)::BIGINT AS benchmark_passed,
                        COALESCE(SUM(elapsed_ms) FILTER (WHERE kind = 'benchmark'), 0)::BIGINT AS benchmark_sum_elapsed_ms,
                        COALESCE(SUM(total_tokens), 0)::BIGINT AS total_tokens,
                        COALESCE(SUM(advisor_calls), 0)::BIGINT AS advisor_calls,
                        COALESCE(SUM(advisor_rescued), 0)::BIGINT AS advisor_rescued,
                        MAX(run_created_at) AS last_eval_at
                    FROM trials
                    GROUP BY provider, model, topology
                    ORDER BY COUNT(*) DESC, developers DESC, provider ASC, model ASC, topology ASC NULLS FIRST"
                );
                let mut stmt = conn
                    .prepare(&sql_model_evals)
                    .map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(er_binds.iter()))
                    .map_err(anyhow::Error::from)?;
                while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    let review_eval_trials = row.get::<_, i64>(5).unwrap_or(0).max(0) as u64;
                    let review_clean_trials = row.get::<_, i64>(6).unwrap_or(0).max(0) as u64;
                    let review_defect_trials = row.get::<_, i64>(7).unwrap_or(0).max(0) as u64;
                    let false_holds = row.get::<_, i64>(8).unwrap_or(0).max(0) as u64;
                    let defects_passed = row.get::<_, i64>(9).unwrap_or(0).max(0) as u64;
                    let location_misses = row.get::<_, i64>(10).unwrap_or(0).max(0) as u64;
                    let review_errors = row.get::<_, i64>(11).unwrap_or(0).max(0) as u64;
                    let review_sum_elapsed_ms = row.get::<_, i64>(12).unwrap_or(0).max(0) as u64;
                    let benchmark_trials = row.get::<_, i64>(13).unwrap_or(0).max(0) as u64;
                    let benchmark_passed = row.get::<_, i64>(14).unwrap_or(0).max(0) as u64;
                    let benchmark_sum_elapsed_ms = row.get::<_, i64>(15).unwrap_or(0).max(0) as u64;

                    let false_hold_rate = (review_clean_trials > 0).then(|| {
                        round3((false_holds as f64 / review_clean_trials as f64).clamp(0.0, 1.0))
                    });
                    let defect_catch_rate = (review_defect_trials > 0).then(|| {
                        let caught = review_defect_trials.saturating_sub(defects_passed);
                        round3((caught as f64 / review_defect_trials as f64).clamp(0.0, 1.0))
                    });
                    let review_avg_elapsed_ms = (review_eval_trials > 0)
                        .then(|| review_sum_elapsed_ms / review_eval_trials);
                    let benchmark_pass_rate = (benchmark_trials > 0).then(|| {
                        round3((benchmark_passed as f64 / benchmark_trials as f64).clamp(0.0, 1.0))
                    });
                    let benchmark_avg_elapsed_ms =
                        (benchmark_trials > 0).then(|| benchmark_sum_elapsed_ms / benchmark_trials);

                    model_evals.push(FleetModelEvalScore {
                        provider: row.get(0).map_err(anyhow::Error::from)?,
                        model: row.get(1).map_err(anyhow::Error::from)?,
                        topology: opt_non_empty(row.get::<_, Option<String>>(2).ok().flatten()),
                        developers: row.get::<_, i64>(3).unwrap_or(0).max(0) as usize,
                        eval_runs: row.get::<_, i64>(4).unwrap_or(0).max(0) as u64,
                        review_eval_trials,
                        review_clean_trials,
                        review_defect_trials,
                        false_holds,
                        defects_passed,
                        location_misses,
                        review_errors,
                        false_hold_rate,
                        defect_catch_rate,
                        review_avg_elapsed_ms,
                        benchmark_trials,
                        benchmark_passed,
                        benchmark_pass_rate,
                        benchmark_avg_elapsed_ms,
                        total_tokens: row.get::<_, i64>(16).unwrap_or(0).max(0) as u64,
                        advisor_calls: row.get::<_, i64>(17).unwrap_or(0).max(0) as u64,
                        advisor_rescued: row.get::<_, i64>(18).unwrap_or(0).max(0) as u64,
                        last_eval_at: opt_non_empty(
                            row.get::<_, Option<String>>(19).ok().flatten(),
                        ),
                    });
                }
            }
        }

        // --- 7. Cross-host Self-Correction & Repeat-Violation Hotspots from `work_lessons` ---
        let mut lessons_summary = FleetLessonsSummary::default();
        let mut top_repeat_rules = Vec::new();

        if let Some(wl_files) = self.table_files("work_lessons", sources) {
            let dev_clause = if normalized_dev_filter.is_some() {
                " AND dev = ?"
            } else {
                ""
            };
            let mut wl_binds: Vec<String> = effective_repos.clone();
            if let Some(ref d) = normalized_dev_filter {
                wl_binds.push(d.clone());
            }
            wl_binds.push(cutoff_iso.clone());

            // 7a. Aggregate summary counts (strictly fail-closed on authorized repositories)
            let sql_lessons_summary = format!(
                "WITH scoped AS (
                    SELECT
                        dev,
                        repository,
                        source_kind,
                        repeat_violation,
                        deterministic_check_candidate,
                        consolidated_at
                    FROM read_parquet({wl_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                    WHERE repository IS NOT NULL
                      AND trim(repository) != ''
                      AND lower(repository) IN ({in_placeholders})
                      {dev_clause}
                      AND try_cast(created_at AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                )
                SELECT
                    COUNT(*)::BIGINT AS total_lessons,
                    COUNT(*) FILTER (WHERE consolidated_at IS NULL OR trim(consolidated_at) = '')::BIGINT AS unconsolidated_lessons,
                    COUNT(*) FILTER (WHERE consolidated_at IS NOT NULL AND trim(consolidated_at) != '')::BIGINT AS consolidated_lessons,
                    COUNT(*) FILTER (WHERE source_kind = 'review_finding')::BIGINT AS review_findings,
                    COUNT(*) FILTER (WHERE repeat_violation != 0)::BIGINT AS repeat_violations,
                    COUNT(*) FILTER (WHERE source_kind = 'review_finding' AND repeat_violation != 0)::BIGINT AS review_repeat_violations,
                    COUNT(*) FILTER (WHERE deterministic_check_candidate != 0)::BIGINT AS deterministic_check_candidates,
                    COUNT(DISTINCT dev)::BIGINT AS developers,
                    COUNT(DISTINCT repository)::BIGINT AS repositories
                FROM scoped"
            );
            {
                let mut stmt = conn
                    .prepare(&sql_lessons_summary)
                    .map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(wl_binds.iter()))
                    .map_err(anyhow::Error::from)?;
                if let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    let total_lessons = row.get::<_, i64>(0).unwrap_or(0).max(0) as u64;
                    let unconsolidated_lessons = row.get::<_, i64>(1).unwrap_or(0).max(0) as u64;
                    let consolidated_lessons = row.get::<_, i64>(2).unwrap_or(0).max(0) as u64;
                    let review_findings = row.get::<_, i64>(3).unwrap_or(0).max(0) as u64;
                    let repeat_violations = row.get::<_, i64>(4).unwrap_or(0).max(0) as u64;
                    let review_repeat_violations = row.get::<_, i64>(5).unwrap_or(0).max(0) as u64;
                    let deterministic_check_candidates =
                        row.get::<_, i64>(6).unwrap_or(0).max(0) as u64;
                    let developers = row.get::<_, i64>(7).unwrap_or(0).max(0) as usize;
                    let repositories = row.get::<_, i64>(8).unwrap_or(0).max(0) as usize;
                    let repeat_rate = if total_lessons > 0 {
                        round3((repeat_violations as f64 / total_lessons as f64).clamp(0.0, 1.0))
                    } else {
                        0.0
                    };
                    let review_repeat_rate = if review_findings > 0 {
                        round3(
                            (review_repeat_violations as f64 / review_findings as f64)
                                .clamp(0.0, 1.0),
                        )
                    } else {
                        0.0
                    };
                    lessons_summary = FleetLessonsSummary {
                        total_lessons,
                        unconsolidated_lessons,
                        consolidated_lessons,
                        review_findings,
                        repeat_violations,
                        repeat_rate,
                        review_repeat_violations,
                        review_repeat_rate,
                        deterministic_check_candidates,
                        developers,
                        repositories,
                        by_source_kind: BTreeMap::new(),
                    };
                }
            }

            // 7b. Breakdown by source_kind
            let sql_by_kind = format!(
                "SELECT source_kind, COUNT(*)::BIGINT AS cnt
                 FROM read_parquet({wl_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND trim(repository) != ''
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}
                   AND try_cast(created_at AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                 GROUP BY source_kind
                 ORDER BY source_kind ASC"
            );
            {
                let mut stmt = conn.prepare(&sql_by_kind).map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(wl_binds.iter()))
                    .map_err(anyhow::Error::from)?;
                while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    let kind: String = row.get(0).map_err(anyhow::Error::from)?;
                    let cnt = row.get::<_, i64>(1).unwrap_or(0).max(0) as u64;
                    if !kind.is_empty() && cnt > 0 {
                        lessons_summary.by_source_kind.insert(kind, cnt);
                    }
                }
            }

            // 7c. Top repeat-violation rule hotspots (repo/area scope only; excludes personal owner_profile)
            let sql_top_rules = format!(
                "SELECT
                    repository,
                    rule_ref,
                    COUNT(*)::BIGINT AS cnt,
                    COUNT(*) FILTER (WHERE consolidated_at IS NULL OR trim(consolidated_at) = '')::BIGINT AS unconsolidated_cnt,
                    COUNT(*) FILTER (WHERE deterministic_check_candidate != 0)::BIGINT AS deterministic_cnt,
                    COUNT(DISTINCT dev)::BIGINT AS developers,
                    MAX(created_at) AS last_seen_at
                 FROM read_parquet({wl_files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
                 WHERE repository IS NOT NULL
                   AND trim(repository) != ''
                   AND lower(repository) IN ({in_placeholders})
                   {dev_clause}
                   AND try_cast(created_at AS TIMESTAMPTZ) >= try_cast(? AS TIMESTAMPTZ)
                   AND repeat_violation != 0
                   AND scope != 'owner_profile'
                   AND rule_ref IS NOT NULL
                   AND trim(rule_ref) != ''
                 GROUP BY repository, rule_ref
                 ORDER BY cnt DESC, developers DESC, repository ASC, rule_ref ASC
                 LIMIT 20"
            );
            {
                let mut stmt = conn.prepare(&sql_top_rules).map_err(anyhow::Error::from)?;
                let mut rows = stmt
                    .query(params_from_iter(wl_binds.iter()))
                    .map_err(anyhow::Error::from)?;
                while let Some(row) = rows.next().map_err(anyhow::Error::from)? {
                    top_repeat_rules.push(FleetRepeatRuleStat {
                        repository: row.get(0).map_err(anyhow::Error::from)?,
                        rule_ref: row.get(1).map_err(anyhow::Error::from)?,
                        count: row.get::<_, i64>(2).unwrap_or(0).max(0) as u64,
                        unconsolidated_count: row.get::<_, i64>(3).unwrap_or(0).max(0) as u64,
                        deterministic_candidates: row.get::<_, i64>(4).unwrap_or(0).max(0) as u64,
                        developers: row.get::<_, i64>(5).unwrap_or(0).max(0) as usize,
                        last_seen_at: opt_non_empty(row.get::<_, Option<String>>(6).ok().flatten()),
                    });
                }
            }
        }

        let recovery = self.recovery_metrics(
            &conn,
            sources,
            &effective_repos,
            normalized_dev_filter.as_deref(),
            &cutoff_iso,
            now,
        )?;
        let autonomy_window_days = i64::from(window.hours().div_ceil(24)).max(1);
        let autonomy = Some(self.autonomy_metrics(
            &conn,
            sources,
            &effective_repos,
            normalized_dev_filter.as_deref(),
            &cutoff_iso,
            autonomy_window_days.max(1),
            normalized_repo_filter.clone(),
            now,
        )?);
        Ok(FleetAnalytics {
            recovery,
            schema_version: FLEET_SCHEMA_VERSION,
            observed_at: format_utc_seconds(now),
            window: window.as_str().to_owned(),
            window_hours: window.hours(),
            repository_filter: normalized_repo_filter,
            developer_filter: normalized_dev_filter,
            throughput,
            by_repository,
            by_developer,
            cycle_times,
            models,
            rollouts,
            test_health,
            eval_summary,
            model_evals,
            recent_eval_runs,
            lessons_summary,
            top_repeat_rules,
            autonomy,
        })
    }
}

fn opt_non_empty(val: Option<String>) -> Option<String> {
    val.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
}

fn write_parquet_atomic(conn: &Connection, table: &str, final_path: &Path) -> Result<()> {
    if let Some(parent) = final_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_path = final_path.with_extension("parquet.tmp");
    let escaped = sql_escape_literal(&tmp_path.to_string_lossy());
    conn.execute_batch(&format!(
        "COPY {table} TO '{escaped}' (FORMAT PARQUET, COMPRESSION ZSTD);"
    ))
    .with_context(|| format!("failed to write Parquet for table `{table}`"))?;
    fs::rename(&tmp_path, final_path).with_context(|| {
        format!(
            "failed to swap Parquet {} -> {}",
            tmp_path.display(),
            final_path.display()
        )
    })?;
    Ok(())
}

fn sql_escape_literal(raw: &str) -> String {
    raw.replace('\'', "''")
}

fn round1(v: f64) -> f64 {
    if v.is_finite() {
        (v * 10.0).round() / 10.0
    } else {
        0.0
    }
}

fn round3(v: f64) -> f64 {
    if v.is_finite() {
        (v * 1000.0).round() / 1000.0
    } else {
        0.0
    }
}
