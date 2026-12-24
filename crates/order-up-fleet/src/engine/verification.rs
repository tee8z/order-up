//! In-process input for a future trainer. No HTTP, MCP, warehouse or snapshot
//! representation. Obtain a fresh caller and learning grant on every read.
use crate::config::LearningGrant;
use std::sync::Arc;

use anyhow::{ensure, Result};
use order_up_core::digest::FleetReplicaHealth;
use order_up_core::format_utc_seconds;
use sole_writer::ReadOnlyDatabase;
use sqlx::SqliteConnection;
use time::{Duration, OffsetDateTime};

use super::FleetEngine;
use crate::auth::CallerIdentity;
use crate::replica::{table_columns, verify_identity};

/// Exact matching only. Neither task text nor provider/account labels are keys.
pub struct VerificationCohort<'a> {
    pub target: &'a str,
    pub profile_hash: &'a str,
    pub stage_hash: &'a str,
    pub task_kind: &'a str,
    pub adapter: &'a str,
    pub model: &'a str,
}

/// Replacement counts for this source and cohort. Never add successive reads.
/// Small counts stay inside the trainer, pending a separate publication policy.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct VerificationCounts {
    pub observations: u64,
    pub failures: u64,
}

impl FleetEngine {
    /// Read the committed, identity-checked snapshot only under *both* grants.
    /// None means unavailable or unauthorized, never a zero-observation sample.
    pub(crate) async fn verification_counts_for(
        &self,
        caller: &CallerIdentity,
        grant: &LearningGrant,
        cohort: &VerificationCohort<'_>,
    ) -> Result<Option<VerificationCounts>> {
        let Some(source) = self
            .config
            .sources
            .bindings()
            .find(|s| s.dev_id == grant.developer && s.kitchen_id == grant.kitchen_id)
        else {
            return Ok(None);
        };
        let Some(repo) = source.target_repositories.get(cohort.target) else {
            return Ok(None);
        };
        if grant.subject != caller.subject
            || grant.subject.is_empty()
            || !repo.eq_ignore_ascii_case(&grant.repository)
            || !repo
                .split_once('/')
                .is_some_and(|(org, _)| org.eq_ignore_ascii_case(&grant.organization))
            || !caller.allowed_developers.contains(&source.dev_id)
            || !caller.allows_repo(repo)
            || grant.expires_at_unix <= self.now().unix_timestamp()
            || cohort.adapter.eq_ignore_ascii_case("paseo-buzz")
            || cohort.model.eq_ignore_ascii_case("buzz")
            || [
                cohort.model,
                cohort.adapter,
                cohort.profile_hash,
                cohort.stage_hash,
            ]
            .iter()
            .any(|v| v.is_empty() || v.trim() != *v)
            || !matches!(
                cohort.task_kind,
                "implement"
                    | "regression-fix"
                    | "bootstrap-verification"
                    | "skill-consolidate"
                    | "pr-revise"
                    | "dependency-update"
                    | "flaky-test"
                    | "other"
            )
        {
            return Ok(None);
        }

        // Pin a read handle to the published inode while sync cannot rename
        // the next image. Release the lock before any history scan.
        let guard = self.observed_tips.lock().await;
        let replicas = self.replicas_snapshot();
        let Some(state) = replicas.get(&source.dev_id) else {
            return Ok(None);
        };
        let healthy = |state: &super::DevReplicaState| {
            state
                .health(
                    self.now(),
                    self.config.replica_lag_warn_secs,
                    self.config.replica_stale_secs,
                )
                .1
                == FleetReplicaHealth::Healthy
        };
        if !healthy(state) || grant.expires_at_unix <= self.now().unix_timestamp() {
            return Ok(None);
        }
        let ro = ReadOnlyDatabase::open(&self.snapshot_db_path(&source.kitchen_id), 1).await?;
        let mut conn = ro.readers().acquire().await?;
        drop(guard);
        verify_identity(source, &mut conn).await?;
        // Reuse the importer’s target and PR URL checks. Run identities stay
        // internal and the withdrawal list always comes from the live grant.
        let allowed: Vec<_> = state
            .live
            .runs
            .iter()
            .filter(|run| {
                run.target_id == cohort.target
                    && run.repository.as_ref() == Some(repo)
                    && run.cancel == 0
                    && run.stage != "cancelled"
                    && !grant.withdrawn_runs.contains(&run.id)
            })
            .map(|r| &r.id)
            .collect();
        let counts = read_counts(&mut conn, &allowed, cohort, self.now()).await;
        drop(conn);
        ro.close().await;
        let current = self.replicas_snapshot();
        if self.now().unix_timestamp() >= grant.expires_at_unix
            || !current
                .get(&source.dev_id)
                .is_some_and(|s| healthy(s) && Arc::ptr_eq(&s.live, &state.live))
        {
            return Ok(None);
        }
        counts
    }
}

async fn read_counts(
    conn: &mut SqliteConnection,
    allowed: &[&String],
    cohort: &VerificationCohort<'_>,
    now: OffsetDateTime,
) -> Result<Option<VerificationCounts>> {
    for (table, required) in [
        ("runs", "id profile_hash target_id cancel stage"),
        (
            "rounds",
            "id run_id attempt kind started finished outcome detail head execution_id",
        ),
        ("coding_sessions", "run_id attempt session model provider"),
        (
            "verifier_stage_receipts",
            "run_id attempt head tree phase outcome stage_hash recorded_at stage_name execution_id",
        ),
        ("exit_interviews", "run_id status"),
    ] {
        let columns = table_columns(conn, table).await?;
        if required
            .split_whitespace()
            .any(|name| !columns.contains(name))
        {
            return Ok(None);
        }
    }
    let (n, failed): (i64, i64) = sqlx::query_as(include_str!("verification.sql"))
        .bind(serde_json::to_string(allowed)?)
        .bind(cohort.target)
        .bind(cohort.profile_hash)
        .bind(cohort.stage_hash)
        .bind(cohort.task_kind)
        .bind(cohort.adapter)
        .bind(cohort.model)
        .bind(format_utc_seconds(now - Duration::days(30)))
        .bind(format_utc_seconds(now))
        .fetch_one(conn)
        .await?;
    ensure!(n >= failed && failed >= 0, "invalid verification counts");
    Ok(Some(VerificationCounts {
        observations: n as u64,
        failures: failed as u64,
    }))
}
