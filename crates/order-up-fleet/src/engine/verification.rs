//! In-process input for Fleet learning. No HTTP, MCP, warehouse or snapshot
//! representation. Obtain a fresh caller and learning grant on every read.
use crate::config::{LearningCohort, LearningGrant, SourceBinding};
use std::sync::Arc;

use anyhow::{ensure, Result};
use order_up_core::format_utc_seconds;
use sha2::{Digest, Sha256};
use sole_writer::ReadOnlyDatabase;
use sqlx::{sqlite::SqliteArguments, sqlite::SqliteRow, FromRow, Sqlite, SqliteConnection};
use time::{Duration, OffsetDateTime};

use super::FleetEngine;
use crate::auth::CallerIdentity;
use crate::replica::{table_columns, verify_identity};

pub mod evaluation;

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
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VerificationCounts {
    pub observations: u64,
    pub failures: u64,
}

impl<'a> From<&'a LearningCohort> for VerificationCohort<'a> {
    fn from(c: &'a LearningCohort) -> Self {
        Self {
            target: &c.target,
            profile_hash: &c.profile_hash,
            stage_hash: &c.stage_hash,
            task_kind: &c.task_kind,
            adapter: &c.adapter,
            model: &c.model,
        }
    }
}

#[derive(Clone)]
pub(super) struct Day {
    pub start: i64,
    pub counts: VerificationCounts,
    pub members: Arc<[String]>,
    pub fingerprint: [u8; 32],
}

impl Day {
    fn from_positions(
        start: i64,
        counts: VerificationCounts,
        kitchen: &str,
        allowed: &[&String],
        positions: &str,
    ) -> Result<Self> {
        let rows: Vec<(usize, u8)> = serde_json::from_str(positions)?;
        ensure!(
            rows.len() as u64 == counts.observations,
            "incomplete membership"
        );
        let mut members = Vec::with_capacity(rows.len());
        for (position, failed) in rows {
            let run = allowed
                .get(position)
                .ok_or_else(|| anyhow::anyhow!("invalid verification position"))?;
            // The first attempt is the only eligible observation per run.
            // A corrected session, outcome, date or cohort cannot re-key it.
            let id = hex::encode(Sha256::digest(serde_json::to_vec(&(kitchen, run))?));
            members.push((id, failed));
        }
        members.sort_unstable();
        ensure!(
            members.windows(2).all(|w| w[0].0 != w[1].0),
            "duplicate verification member"
        );
        let fingerprint = Sha256::digest(serde_json::to_vec(&members)?).into();
        Ok(Self {
            start,
            counts,
            fingerprint,
            members: members.into_iter().map(|(id, _)| id).collect(),
        })
    }
}

#[derive(Clone)]
pub(super) struct Window {
    pub counts: VerificationCounts,
    pub days: Vec<Day>,
    pub measured: i64,
    pub until: i64,
}

impl Window {
    pub(super) fn current(&self, now: i64) -> bool {
        (self.measured..self.until).contains(&now)
    }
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
        Ok(self
            .verification_window(caller, grant, cohort, None)
            .await?
            .map(|w| w.counts))
    }

    pub(super) fn learning_source(
        &self,
        caller: &CallerIdentity,
        grant: &LearningGrant,
        cohort: &VerificationCohort<'_>,
    ) -> Option<&SourceBinding> {
        let source = self
            .config
            .sources
            .bindings()
            .find(|s| s.dev_id == grant.developer && s.kitchen_id == grant.kitchen_id)?;
        let repo = source.target_repositories.get(cohort.target)?;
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
            return None;
        }

        Some(source)
    }

    pub(super) async fn verification_window(
        &self,
        caller: &CallerIdentity,
        grant: &LearningGrant,
        cohort: &VerificationCohort<'_>,
        deadline: Option<std::time::Instant>,
    ) -> Result<Option<Window>> {
        self.read_verified(
            caller,
            grant,
            cohort,
            deadline,
            async |conn, allowed, now| {
                let membership = grant.delivery.as_ref().map(|_| grant.kitchen_id.as_str());
                read_counts(conn, allowed, cohort, now, membership).await
            },
        )
        .await
    }

    // Both consumers use the same identity, allowlist, schema and snapshot
    // fences. Only the explicit evaluation read inspects forecast fields.
    async fn read_verified<T>(
        &self,
        caller: &CallerIdentity,
        grant: &LearningGrant,
        cohort: &VerificationCohort<'_>,
        deadline: Option<std::time::Instant>,
        read: impl std::ops::AsyncFnOnce(&mut SqliteConnection, &[&String], OffsetDateTime) -> Result<T>,
    ) -> Result<Option<T>> {
        let Some(source) = self.learning_source(caller, grant, cohort) else {
            return Ok(None);
        };
        let repo = &source.target_repositories[cohort.target];
        // Pin a read handle to the published inode while sync cannot rename
        // the next image. Release the lock before any history scan.
        let guard = self.observed_tips.lock().await;
        let replicas = self.replicas_snapshot();
        let Some(state) = replicas.get(&source.dev_id) else {
            return Ok(None);
        };
        if !self.learning_healthy(state) || grant.expires_at_unix <= self.now().unix_timestamp() {
            return Ok(None);
        }
        let ro = ReadOnlyDatabase::open(&self.snapshot_db_path(&source.kitchen_id), 1).await?;
        let mut conn = ro.readers().acquire().await?;
        drop(guard);
        if let Some(deadline) = deadline {
            limit_scan(&mut conn, deadline).await?;
        }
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
        let result = if has_evidence_schema(&mut conn).await? {
            read(&mut conn, &allowed, self.now()).await.map(Some)
        } else {
            Ok(None)
        };
        drop(conn);
        ro.close().await;
        let current = self.replicas_snapshot();
        if self.now().unix_timestamp() >= grant.expires_at_unix
            || !current.get(&source.dev_id).is_some_and(|s| {
                self.learning_healthy(s)
                    && Arc::ptr_eq(&s.live, &state.live)
                    && Arc::ptr_eq(&s.chain, &state.chain)
            })
        {
            return Ok(None);
        }
        result
    }
}

// This private connection is never shared with a subsequent scan. The
// handler remains on the SQLite worker even when the awaiting task times out.
async fn limit_scan(conn: &mut SqliteConnection, deadline: std::time::Instant) -> Result<()> {
    conn.lock_handle()
        .await?
        .set_progress_handler(1_000, move || std::time::Instant::now() < deadline);
    Ok(())
}

async fn has_evidence_schema(conn: &mut SqliteConnection) -> Result<bool> {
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
            return Ok(false);
        }
    }
    Ok(true)
}

fn executions<'a, T: for<'r> FromRow<'r, SqliteRow>>(
    sql: &'static str,
    allowed: &[&String],
    cohort: &VerificationCohort<'a>,
    now: OffsetDateTime,
) -> Result<sqlx::query::QueryAs<'a, Sqlite, T, SqliteArguments>> {
    Ok(sqlx::query_as(sql)
        .bind(serde_json::to_string(allowed)?)
        .bind(cohort.target)
        .bind(cohort.profile_hash)
        .bind(cohort.stage_hash)
        .bind(cohort.task_kind)
        .bind(cohort.adapter)
        .bind(cohort.model)
        .bind(format_utc_seconds(now - Duration::days(30)))
        .bind(format_utc_seconds(now)))
}

async fn read_counts(
    conn: &mut SqliteConnection,
    allowed: &[&String],
    cohort: &VerificationCohort<'_>,
    now: OffsetDateTime,
    membership: Option<&str>,
) -> Result<Window> {
    type DailyRow = (Option<i64>, i64, i64, i64, String);
    const SQL: &str = concat!(
        include_str!("verification.sql"),
        include_str!("verification_counts.sql")
    );
    let rows: Vec<DailyRow> = executions(SQL, allowed, cohort, now)?
        .bind(membership.is_some())
        .fetch_all(conn)
        .await?;
    let mut window = Window {
        counts: VerificationCounts::default(),
        days: Vec::new(),
        measured: now.unix_timestamp(),
        until: i64::MAX,
    };
    for (day, n, failed, until, positions) in rows {
        ensure!(n >= failed && failed >= 0, "invalid verification counts");
        window.until = window.until.min(until);
        if let Some(day) = day {
            let counts = VerificationCounts {
                observations: n as u64,
                failures: failed as u64,
            };
            window.counts.observations += counts.observations;
            window.counts.failures += counts.failures;
            if let Some(kitchen) = membership {
                window.days.push(Day::from_positions(
                    day, counts, kitchen, allowed, &positions,
                )?);
            }
        }
    }
    Ok(window)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn membership_is_stable_across_reordering_but_binds_members_and_outcomes() {
        let ids = ["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let day = |positions: &str| {
            Day::from_positions(
                1,
                VerificationCounts {
                    observations: 2,
                    failures: 1,
                },
                "kitchen",
                &[&ids[0], &ids[1], &ids[2]],
                positions,
            )
        };
        let original = day("[[0,0],[1,1]]").unwrap();
        assert_eq!(
            original.fingerprint,
            day("[[1,1],[0,0]]").unwrap().fingerprint
        );
        assert_ne!(
            original.fingerprint,
            day("[[0,1],[1,0]]").unwrap().fingerprint
        );
        assert_ne!(
            original.fingerprint,
            day("[[0,0],[2,1]]").unwrap().fingerprint
        );
        for bad in ["[[0,0]]", "[[0,0],[0,1]]", "[[0,0],[3,1]]"] {
            assert!(day(bad).is_err());
        }
    }

    #[tokio::test]
    async fn expired_scan_interrupts_the_sqlite_worker() {
        use sqlx::Connection;
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        limit_scan(&mut conn, std::time::Instant::now())
            .await
            .unwrap();
        let error = sqlx::query_scalar::<_, i64>(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000)
             SELECT SUM(x) FROM n",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap_err();
        // SQLITE_INTERRUPT must originate in SQLite, independently of Tokio.
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("9")
        );
    }

    #[test]
    fn quiet_window_expires_at_next_transition_and_rejects_clock_rewind() {
        let window = Window {
            counts: VerificationCounts::default(),
            days: vec![],
            measured: 10,
            until: 15,
        };
        assert!(!window.current(9));
        assert!(window.current(10));
        assert!(window.current(14));
        assert!(!window.current(15));
    }
}
