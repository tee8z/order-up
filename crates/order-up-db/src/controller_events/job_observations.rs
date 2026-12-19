//! Read-only telemetry aggregation over agent-reported `job_observation` events
//! (`observer = 'gate'`, `kind = 'point'`, `payload.job_observation`).
//!
//! These measurements are untrusted worker-reported telemetry. Nothing here
//! feeds `verification_receipts`, `land_queue`, `test_case_results`, or merge
//! authority, and runner command durations are never added to `work_split`
//! managed time.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use sqlx::{Row, SqliteConnection, SqlitePool};

use super::{AdmissionOutcome, JobObservation, RunnerOutcome};

/// Upper bound on rows scanned for windowed Health percentile computation.
const MAX_WINDOW_OBSERVATIONS: i64 = 5_000;
/// Upper bound on distinct runners returned in Health and Prometheus metrics.
const MAX_RUNNERS: usize = 32;

/// Summary of `heavy_gate_admission` observations in a window.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct HeavyGateSummary {
    pub admitted: usize,
    pub timed_out: usize,
    pub denied: usize,
    pub total_wait_ms: u64,
    pub wait_p50_ms: Option<u64>,
    pub wait_p95_ms: Option<u64>,
    pub max_wait_ms: Option<u64>,
}

/// Summed `work_split` buckets in a window (kept separate from runner durations).
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct WorkSplitSummary {
    pub samples: usize,
    pub observed_ms: u64,
    pub managed_ms: u64,
    pub idle_ms: u64,
}

/// Per-runner outcome and duration summary in a window.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RunnerSummary {
    pub runner: String,
    pub passed: usize,
    pub failed: usize,
    pub skipped: usize,
    pub errored: usize,
    pub total_duration_ms: u64,
    pub p50_ms: Option<u64>,
    pub p95_ms: Option<u64>,
}

/// Windowed untrusted worker job-observation telemetry for Health.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct WorkerJobObservations {
    pub observations: usize,
    pub truncated: bool,
    pub heavy_gate: HeavyGateSummary,
    pub work_split: WorkSplitSummary,
    pub runners: Vec<RunnerSummary>,
    pub runners_total: usize,
}

/// Monotonic per-runner/outcome totals for Prometheus `/metrics`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerOutcomeTotal {
    pub runner: String,
    pub outcome: String,
    pub count: u64,
    pub duration_ms: u64,
}

/// Monotonic all-time totals for Prometheus `/metrics`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobObservationTotals {
    pub heavy_gate_admitted: u64,
    pub heavy_gate_timed_out: u64,
    pub heavy_gate_denied: u64,
    pub heavy_gate_wait_ms: u64,
    pub work_split_samples: u64,
    pub work_split_observed_ms: u64,
    pub work_split_managed_ms: u64,
    pub work_split_idle_ms: u64,
    pub runner_results_total: u64,
    pub runners: Vec<RunnerOutcomeTotal>,
}

impl JobObservationTotals {
    pub fn heavy_gate_total(&self) -> u64 {
        self.heavy_gate_admitted
            .saturating_add(self.heavy_gate_timed_out)
            .saturating_add(self.heavy_gate_denied)
    }
}

fn percentile_u64(sorted: &[u64], p: f64) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p * sorted.len() as f64 - 1e-9).ceil() as usize).clamp(1, sorted.len());
    Some(sorted[rank - 1])
}

fn runner_outcome_str(outcome: &RunnerOutcome) -> &'static str {
    match outcome {
        RunnerOutcome::Passed => "passed",
        RunnerOutcome::Failed => "failed",
        RunnerOutcome::Skipped => "skipped",
        RunnerOutcome::Errored => "errored",
    }
}

#[derive(Default)]
struct RunnerAccum {
    passed: usize,
    failed: usize,
    skipped: usize,
    errored: usize,
    total_duration_ms: u64,
    durations: Vec<u64>,
}

/// Aggregate worker job observations inside an existing read transaction for
/// the window `[from_ns, now_ns]`.
pub async fn summarize_in_tx(
    conn: &mut SqliteConnection,
    from_ns: i64,
    now_ns: i64,
) -> sqlx::Result<WorkerJobObservations> {
    let rows = sqlx::query(
        "SELECT json_extract(payload_json, '$.job_observation') AS obs
         FROM controller_events
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id = 1)
           AND observer = 'gate'
           AND kind = 'point'
           AND source_time_ns >= ?1
           AND source_time_ns <= ?2
           AND json_type(payload_json, '$.job_observation') = 'object'
         ORDER BY source_time_ns DESC, event_id DESC
         LIMIT ?3",
    )
    .bind(from_ns)
    .bind(now_ns)
    .bind(MAX_WINDOW_OBSERVATIONS + 1)
    .fetch_all(conn)
    .await?;

    let mut out = WorkerJobObservations {
        truncated: rows.len() as i64 > MAX_WINDOW_OBSERVATIONS,
        ..Default::default()
    };
    let mut gate_waits = Vec::new();
    let mut runners: BTreeMap<String, RunnerAccum> = BTreeMap::new();

    for row in rows.into_iter().take(MAX_WINDOW_OBSERVATIONS as usize) {
        let raw: Option<String> = row.try_get("obs")?;
        let Some(raw) = raw else {
            continue;
        };
        let Ok(obs) = serde_json::from_str::<JobObservation<'_>>(&raw) else {
            continue;
        };
        out.observations += 1;
        match obs {
            JobObservation::HeavyGateAdmission { wait_ms, outcome } => {
                match outcome {
                    AdmissionOutcome::Admitted => out.heavy_gate.admitted += 1,
                    AdmissionOutcome::TimedOut => out.heavy_gate.timed_out += 1,
                    AdmissionOutcome::Denied => out.heavy_gate.denied += 1,
                }
                out.heavy_gate.total_wait_ms = out.heavy_gate.total_wait_ms.saturating_add(wait_ms);
                gate_waits.push(wait_ms);
            }
            JobObservation::WorkSplit {
                observed_ms,
                managed_ms,
                idle_ms,
            } => {
                out.work_split.samples += 1;
                out.work_split.observed_ms = out.work_split.observed_ms.saturating_add(observed_ms);
                out.work_split.managed_ms = out.work_split.managed_ms.saturating_add(managed_ms);
                out.work_split.idle_ms = out.work_split.idle_ms.saturating_add(idle_ms);
            }
            JobObservation::RunnerResult {
                runner,
                outcome,
                duration_ms,
            } => {
                let entry = runners.entry(runner.to_owned()).or_default();
                match outcome {
                    RunnerOutcome::Passed => entry.passed += 1,
                    RunnerOutcome::Failed => entry.failed += 1,
                    RunnerOutcome::Skipped => entry.skipped += 1,
                    RunnerOutcome::Errored => entry.errored += 1,
                }
                entry.total_duration_ms = entry.total_duration_ms.saturating_add(duration_ms);
                entry.durations.push(duration_ms);
            }
        }
    }

    gate_waits.sort_unstable();
    out.heavy_gate.wait_p50_ms = percentile_u64(&gate_waits, 0.50);
    out.heavy_gate.wait_p95_ms = percentile_u64(&gate_waits, 0.95);
    out.heavy_gate.max_wait_ms = gate_waits.last().copied();

    let mut runner_rows: Vec<RunnerSummary> = runners
        .into_iter()
        .map(|(runner, mut acc)| {
            acc.durations.sort_unstable();
            RunnerSummary {
                runner,
                passed: acc.passed,
                failed: acc.failed,
                skipped: acc.skipped,
                errored: acc.errored,
                total_duration_ms: acc.total_duration_ms,
                p50_ms: percentile_u64(&acc.durations, 0.50),
                p95_ms: percentile_u64(&acc.durations, 0.95),
            }
        })
        .collect();
    runner_rows.sort_by(|a, b| {
        let a_total = a.passed + a.failed + a.skipped + a.errored;
        let b_total = b.passed + b.failed + b.skipped + b.errored;
        b_total.cmp(&a_total).then_with(|| a.runner.cmp(&b.runner))
    });
    out.runners_total = runner_rows.len();
    runner_rows.truncate(MAX_RUNNERS);
    out.runners = runner_rows;
    Ok(out)
}

async fn has_event_tables(conn: &mut SqliteConnection) -> sqlx::Result<bool> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_schema
         WHERE type = 'table' AND name IN ('controller_events', 'kitchen_identity')",
    )
    .fetch_one(conn)
    .await?;
    Ok(count == 2)
}

/// Monotonic all-time totals across stored `job_observation` events for
/// Prometheus `/metrics` in a single index pass.
///
/// Sums in Rust with `u64::saturating_add` so large untrusted durations can
/// never trigger SQLite `SUM()` integer overflow. Per-runner series are capped
/// at [`MAX_RUNNERS`] by stable first-seen admission order `(source_time_ns ASC,
/// event_id ASC)` so active counter series never churn or disappear.
pub async fn summarize_totals(pool: &SqlitePool) -> sqlx::Result<JobObservationTotals> {
    let mut tx = pool.begin().await?;
    if !has_event_tables(&mut tx).await? {
        tx.commit().await?;
        return Ok(JobObservationTotals::default());
    }

    let rows = sqlx::query(
        "SELECT json_extract(payload_json, '$.job_observation') AS obs
         FROM controller_events
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id = 1)
           AND observer = 'gate'
           AND kind = 'point'
           AND json_type(payload_json, '$.job_observation') = 'object'
         ORDER BY source_time_ns ASC, event_id ASC",
    )
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;

    let mut totals = JobObservationTotals::default();
    let mut admitted_runners: BTreeSet<String> = BTreeSet::new();
    let mut by_runner_outcome: BTreeMap<(String, &'static str), (u64, u64)> = BTreeMap::new();

    for row in rows {
        let raw: Option<String> = row.try_get("obs")?;
        let Some(raw) = raw else {
            continue;
        };
        let Ok(obs) = serde_json::from_str::<JobObservation<'_>>(&raw) else {
            continue;
        };
        match obs {
            JobObservation::HeavyGateAdmission { wait_ms, outcome } => {
                match outcome {
                    AdmissionOutcome::Admitted => {
                        totals.heavy_gate_admitted = totals.heavy_gate_admitted.saturating_add(1);
                    }
                    AdmissionOutcome::TimedOut => {
                        totals.heavy_gate_timed_out = totals.heavy_gate_timed_out.saturating_add(1);
                    }
                    AdmissionOutcome::Denied => {
                        totals.heavy_gate_denied = totals.heavy_gate_denied.saturating_add(1);
                    }
                }
                totals.heavy_gate_wait_ms = totals.heavy_gate_wait_ms.saturating_add(wait_ms);
            }
            JobObservation::WorkSplit {
                observed_ms,
                managed_ms,
                idle_ms,
            } => {
                totals.work_split_samples = totals.work_split_samples.saturating_add(1);
                totals.work_split_observed_ms =
                    totals.work_split_observed_ms.saturating_add(observed_ms);
                totals.work_split_managed_ms =
                    totals.work_split_managed_ms.saturating_add(managed_ms);
                totals.work_split_idle_ms = totals.work_split_idle_ms.saturating_add(idle_ms);
            }
            JobObservation::RunnerResult {
                runner,
                outcome,
                duration_ms,
            } => {
                totals.runner_results_total = totals.runner_results_total.saturating_add(1);
                let admitted = admitted_runners.contains(runner)
                    || (admitted_runners.len() < MAX_RUNNERS
                        && admitted_runners.insert(runner.to_owned()));
                if admitted {
                    let entry = by_runner_outcome
                        .entry((runner.to_owned(), runner_outcome_str(&outcome)))
                        .or_default();
                    entry.0 = entry.0.saturating_add(1);
                    entry.1 = entry.1.saturating_add(duration_ms);
                }
            }
        }
    }

    totals.runners = by_runner_outcome
        .into_iter()
        .map(
            |((runner, outcome), (count, duration_ms))| RunnerOutcomeTotal {
                runner,
                outcome: outcome.to_owned(),
                count,
                duration_ms,
            },
        )
        .collect();

    Ok(totals)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controller_events::{decode_batch, kitchen_id, ObserverScope};
    use crate::migrations::MIGRATOR;
    use serde_json::json;
    use sqlx::sqlite::SqlitePoolOptions;

    async fn test_pool() -> (SqlitePool, String) {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        MIGRATOR.run(&pool).await.unwrap();
        let kid = kitchen_id(&pool).await.unwrap().unwrap();
        (pool, kid)
    }

    #[tokio::test]
    async fn authorized_batch_cannot_be_written_to_a_different_kitchen() {
        let (pool, _) = test_pool().await;
        let batch = json!([{
            "schema_version": 1, "observer": "gate", "kind": "point",
            "source_event_id": "foreign", "kitchen_id": "elsewhere",
            "repo": "acme/widgets", "source_time_ns": 1,
        }]);
        let authorized = decode_batch(batch.to_string().as_bytes())
            .unwrap()
            .authorize(ObserverScope::owner("elsewhere".into()))
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        assert!(matches!(
            authorized.ingest(&mut conn, 2).await,
            Err(order_up_core::OrderUpError::Forbidden(_))
        ));
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM controller_events")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn summarizes_window_and_all_time_without_double_counting_duplicates_or_mixing_work_split(
    ) {
        let (pool, kid) = test_pool().await;
        let t0: i64 = 1_765_000_000_000_000_000;
        let batch = json!([
            {
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "obs-0",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "run_id": "run-1",
                "attempt": 1,
                "source_time_ns": t0,
                "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": 120, "outcome": "admitted"}}
            },
            {
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "obs-1",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "run_id": "run-1",
                "attempt": 1,
                "source_time_ns": t0 + 1_000_000_000,
                "payload": {"job_observation": {"kind": "runner_result", "runner": "heavy", "outcome": "failed", "duration_ms": 450}}
            },
            {
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "obs-2",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "run_id": "run-1",
                "attempt": 1,
                "source_time_ns": t0 + 2_000_000_000,
                "payload": {"job_observation": {"kind": "work_split", "observed_ms": 100, "managed_ms": 450, "idle_ms": 50}}
            }
        ]);
        let events = decode_batch(batch.to_string().as_bytes())
            .unwrap()
            .authorize(ObserverScope::owner(kid.clone()))
            .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            let first = events.ingest(&mut conn, t0 + 5_000_000_000).await.unwrap();
            assert_eq!(first.accepted, 3);
            assert!(first.events.iter().all(|ack| ack.job_observation_stored));
            let replay = events.ingest(&mut conn, t0 + 6_000_000_000).await.unwrap();
            assert_eq!(replay.duplicates, 3);
            assert!(replay.events.iter().all(|ack| ack.job_observation_stored));
            assert_eq!(replay.accepted, 0);
            // A conflicting redelivery on obs-0 must not overwrite the original wait_ms=120.
            let conflict = decode_batch(
                json!([{
                    "schema_version": 1,
                    "observer": "gate",
                    "kind": "point",
                    "source_event_id": "obs-0",
                    "kitchen_id": kid,
                    "repo": "acme/widgets",
                    "run_id": "run-1",
                    "attempt": 1,
                    "source_time_ns": t0,
                    "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": 9999, "outcome": "admitted"}}
                }])
                .to_string()
                .as_bytes(),
            )
            .unwrap();
            let ack = conflict
                .authorize(ObserverScope::owner(kid))
                .unwrap()
                .ingest(&mut conn, t0 + 7_000_000_000)
                .await
                .unwrap();
            assert_eq!(ack.conflicts, 1);
            assert!(!ack.events[0].job_observation_stored);
        }

        let health = crate::health::report(&pool, t0 + 10_000_000_000, 24)
            .await
            .unwrap();
        // Untrusted job observations must never count as attempts or test cases.
        assert_eq!(health.attempts, 0);
        assert_eq!(health.tests.cases, 0);
        let obs = &health.worker_job_observations;
        assert_eq!(obs.observations, 3);
        assert!(!obs.truncated);
        assert_eq!(obs.heavy_gate.admitted, 1);
        assert_eq!(obs.heavy_gate.total_wait_ms, 120);
        assert_eq!(obs.heavy_gate.wait_p50_ms, Some(120));
        // Runner duration and managed work split stay distinct, never summed.
        assert_eq!(obs.work_split.samples, 1);
        assert_eq!(obs.work_split.observed_ms, 100);
        assert_eq!(obs.work_split.managed_ms, 450);
        assert_eq!(obs.work_split.idle_ms, 50);
        assert_eq!(obs.runners.len(), 1);
        assert_eq!(obs.runners[0].runner, "heavy");
        assert_eq!(obs.runners[0].failed, 1);
        assert_eq!(obs.runners[0].total_duration_ms, 450);

        let totals = summarize_totals(&pool).await.unwrap();
        assert_eq!(totals.heavy_gate_admitted, 1);
        assert_eq!(totals.heavy_gate_wait_ms, 120);
        assert_eq!(totals.work_split_samples, 1);
        assert_eq!(totals.work_split_managed_ms, 450);
        assert_eq!(totals.runner_results_total, 1);
        assert_eq!(totals.runners.len(), 1);
        assert_eq!(totals.runners[0].runner, "heavy");
        assert_eq!(totals.runners[0].outcome, "failed");
        assert_eq!(totals.runners[0].count, 1);
        assert_eq!(totals.runners[0].duration_ms, 450);
    }

    #[tokio::test]
    async fn large_u64_durations_saturate_without_sqlite_overflow_and_cap_runners_stably() {
        let (pool, kid) = test_pool().await;
        let t0: i64 = 1_765_000_000_000_000_000;
        let huge = i64::MAX as u64;
        let mut batch = vec![
            json!({
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "huge-gate-1",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0,
                "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": huge, "outcome": "admitted"}}
            }),
            json!({
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "huge-gate-2",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0 + 1,
                "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": u64::MAX, "outcome": "admitted"}}
            }),
            json!({
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "huge-split-1",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0 + 2,
                "payload": {"job_observation": {"kind": "work_split", "observed_ms": huge, "managed_ms": huge, "idle_ms": huge}}
            }),
            json!({
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "huge-split-2",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0 + 3,
                "payload": {"job_observation": {"kind": "work_split", "observed_ms": huge, "managed_ms": huge, "idle_ms": huge}}
            }),
        ];
        // Insert 35 distinct runners; first MAX_RUNNERS (32) stay stably pinned.
        for i in 0..35usize {
            batch.push(json!({
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": format!("runner-{i:02}"),
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0 + 10 + i as i64,
                "payload": {"job_observation": {"kind": "runner_result", "runner": format!("r{i:02}"), "outcome": "passed", "duration_ms": huge}}
            }));
        }
        // Add extra events for runner 34 (beyond cap) — must NOT evict runner 00.
        for j in 0..5usize {
            batch.push(json!({
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": format!("runner-34-extra-{j}"),
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0 + 100 + j as i64,
                "payload": {"job_observation": {"kind": "runner_result", "runner": "r34", "outcome": "passed", "duration_ms": 10}}
            }));
        }
        let events = decode_batch(json!(batch).to_string().as_bytes())
            .unwrap()
            .authorize(ObserverScope::owner(kid.clone()))
            .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            events.ingest(&mut conn, t0 + 1_000).await.unwrap();
        }

        let totals = summarize_totals(&pool).await.unwrap();
        assert_eq!(totals.heavy_gate_admitted, 2);
        assert_eq!(totals.heavy_gate_wait_ms, u64::MAX);
        assert_eq!(totals.work_split_samples, 2);
        assert_eq!(totals.work_split_managed_ms, huge.saturating_add(huge));
        assert_eq!(totals.runner_results_total, 40);
        let names: BTreeSet<&str> = totals.runners.iter().map(|r| r.runner.as_str()).collect();
        assert_eq!(names.len(), MAX_RUNNERS);
        assert!(names.contains("r00"));
        assert!(!names.contains("r34"));
    }

    #[tokio::test]
    async fn summarize_totals_returns_default_on_pre_migration_db() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let totals = summarize_totals(&pool).await.unwrap();
        assert_eq!(totals, JobObservationTotals::default());
    }
}
