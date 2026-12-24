//! Read-only telemetry aggregation over agent-reported `job_observation` events
//! (`observer = 'gate'`, `kind = 'point'`, `payload.job_observation`).
//!
//! These measurements are untrusted worker-reported telemetry. Nothing here
//! feeds `verification_receipts`, `land_queue`, `test_case_results`, or merge
//! authority, and runner command durations are never added to `work_split`
//! managed time.

use std::collections::BTreeMap;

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
           AND json_extract(payload_json, '$.job_observation.kind') NOT IN ('turn_usage', 'reported_agent')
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
            JobObservation::TurnUsage(_) | JobObservation::ReportedAgent(_) => continue,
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

const SCAN_PAGE_SIZE: i64 = 1024;

#[derive(serde::Deserialize)]
struct PayloadJobObservation<'a> {
    #[serde(default, borrow)]
    job_observation: Option<JobObservation<'a>>,
}

async fn has_rollup_tables(conn: &mut SqliteConnection) -> sqlx::Result<bool> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_schema
         WHERE type = 'table'
           AND name IN (
               'job_observation_rollup_totals',
               'job_observation_rollup_runners',
               'job_observation_rollup_pending'
           )",
    )
    .fetch_one(conn)
    .await?;
    Ok(count == 3)
}

fn parse_u64_text(raw: &str) -> u64 {
    raw.parse::<u64>().unwrap_or(0)
}

#[derive(Default)]
struct RollupRunnerRow {
    admitted_order: i64,
    passed: (u64, u64),
    failed: (u64, u64),
    skipped: (u64, u64),
    errored: (u64, u64),
}

impl RollupRunnerRow {
    fn add(&mut self, outcome: &RunnerOutcome, duration_ms: u64) {
        let slot = match outcome {
            RunnerOutcome::Passed => &mut self.passed,
            RunnerOutcome::Failed => &mut self.failed,
            RunnerOutcome::Skipped => &mut self.skipped,
            RunnerOutcome::Errored => &mut self.errored,
        };
        slot.0 = slot.0.saturating_add(1);
        slot.1 = slot.1.saturating_add(duration_ms);
    }
}

fn apply_observation_to_totals(totals: &mut JobObservationTotals, obs: &JobObservation<'_>) {
    match obs {
        JobObservation::TurnUsage(_) | JobObservation::ReportedAgent(_) => {}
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
            totals.heavy_gate_wait_ms = totals.heavy_gate_wait_ms.saturating_add(*wait_ms);
        }
        JobObservation::WorkSplit {
            observed_ms,
            managed_ms,
            idle_ms,
        } => {
            totals.work_split_samples = totals.work_split_samples.saturating_add(1);
            totals.work_split_observed_ms =
                totals.work_split_observed_ms.saturating_add(*observed_ms);
            totals.work_split_managed_ms = totals.work_split_managed_ms.saturating_add(*managed_ms);
            totals.work_split_idle_ms = totals.work_split_idle_ms.saturating_add(*idle_ms);
        }
        JobObservation::RunnerResult { .. } => {
            totals.runner_results_total = totals.runner_results_total.saturating_add(1);
        }
    }
}

async fn write_totals_row(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
    totals: &JobObservationTotals,
) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO job_observation_rollup_totals (
             kitchen_id, heavy_gate_admitted, heavy_gate_timed_out, heavy_gate_denied,
             heavy_gate_wait_ms, work_split_samples, work_split_observed_ms,
             work_split_managed_ms, work_split_idle_ms, runner_results_total
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
         ON CONFLICT(kitchen_id) DO UPDATE SET
             heavy_gate_admitted = excluded.heavy_gate_admitted,
             heavy_gate_timed_out = excluded.heavy_gate_timed_out,
             heavy_gate_denied = excluded.heavy_gate_denied,
             heavy_gate_wait_ms = excluded.heavy_gate_wait_ms,
             work_split_samples = excluded.work_split_samples,
             work_split_observed_ms = excluded.work_split_observed_ms,
             work_split_managed_ms = excluded.work_split_managed_ms,
             work_split_idle_ms = excluded.work_split_idle_ms,
             runner_results_total = excluded.runner_results_total",
    )
    .bind(kitchen_id)
    .bind(totals.heavy_gate_admitted.to_string())
    .bind(totals.heavy_gate_timed_out.to_string())
    .bind(totals.heavy_gate_denied.to_string())
    .bind(totals.heavy_gate_wait_ms.to_string())
    .bind(totals.work_split_samples.to_string())
    .bind(totals.work_split_observed_ms.to_string())
    .bind(totals.work_split_managed_ms.to_string())
    .bind(totals.work_split_idle_ms.to_string())
    .bind(totals.runner_results_total.to_string())
    .execute(conn)
    .await?;
    Ok(())
}

async fn write_runner_row(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
    runner: &str,
    row: &RollupRunnerRow,
) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO job_observation_rollup_runners (
             kitchen_id, runner, admitted_order,
             passed_count, passed_duration_ms,
             failed_count, failed_duration_ms,
             skipped_count, skipped_duration_ms,
             errored_count, errored_duration_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(kitchen_id, runner) DO UPDATE SET
             passed_count = excluded.passed_count,
             passed_duration_ms = excluded.passed_duration_ms,
             failed_count = excluded.failed_count,
             failed_duration_ms = excluded.failed_duration_ms,
             skipped_count = excluded.skipped_count,
             skipped_duration_ms = excluded.skipped_duration_ms,
             errored_count = excluded.errored_count,
             errored_duration_ms = excluded.errored_duration_ms",
    )
    .bind(kitchen_id)
    .bind(runner)
    .bind(row.admitted_order)
    .bind(row.passed.0.to_string())
    .bind(row.passed.1.to_string())
    .bind(row.failed.0.to_string())
    .bind(row.failed.1.to_string())
    .bind(row.skipped.0.to_string())
    .bind(row.skipped.1.to_string())
    .bind(row.errored.0.to_string())
    .bind(row.errored.1.to_string())
    .execute(conn)
    .await?;
    Ok(())
}

async fn read_rollup_totals_row(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
) -> sqlx::Result<Option<JobObservationTotals>> {
    let row = sqlx::query(
        "SELECT heavy_gate_admitted, heavy_gate_timed_out, heavy_gate_denied,
                heavy_gate_wait_ms, work_split_samples, work_split_observed_ms,
                work_split_managed_ms, work_split_idle_ms, runner_results_total
         FROM job_observation_rollup_totals
         WHERE kitchen_id = ?1",
    )
    .bind(kitchen_id)
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(JobObservationTotals {
        heavy_gate_admitted: parse_u64_text(row.try_get::<String, _>(0)?.as_str()),
        heavy_gate_timed_out: parse_u64_text(row.try_get::<String, _>(1)?.as_str()),
        heavy_gate_denied: parse_u64_text(row.try_get::<String, _>(2)?.as_str()),
        heavy_gate_wait_ms: parse_u64_text(row.try_get::<String, _>(3)?.as_str()),
        work_split_samples: parse_u64_text(row.try_get::<String, _>(4)?.as_str()),
        work_split_observed_ms: parse_u64_text(row.try_get::<String, _>(5)?.as_str()),
        work_split_managed_ms: parse_u64_text(row.try_get::<String, _>(6)?.as_str()),
        work_split_idle_ms: parse_u64_text(row.try_get::<String, _>(7)?.as_str()),
        runner_results_total: parse_u64_text(row.try_get::<String, _>(8)?.as_str()),
        runners: Vec::new(),
    }))
}

fn apply_observation_to_rollup(
    totals: &mut JobObservationTotals,
    runners: &mut BTreeMap<String, RollupRunnerRow>,
    obs: &JobObservation<'_>,
) -> Option<String> {
    apply_observation_to_totals(totals, obs);
    if let JobObservation::RunnerResult {
        runner,
        outcome,
        duration_ms,
    } = obs
    {
        if let Some(entry) = runners.get_mut(*runner) {
            entry.add(outcome, *duration_ms);
            return Some((*runner).to_owned());
        } else if runners.len() < MAX_RUNNERS {
            let mut entry = RollupRunnerRow {
                admitted_order: runners.len() as i64,
                ..Default::default()
            };
            entry.add(outcome, *duration_ms);
            runners.insert((*runner).to_owned(), entry);
            return Some((*runner).to_owned());
        }
    }
    None
}

fn runners_map_to_totals(runners: BTreeMap<String, RollupRunnerRow>) -> Vec<RunnerOutcomeTotal> {
    let mut out = Vec::new();
    for (runner, row) in runners {
        let outcomes = [
            ("errored", row.errored.0, row.errored.1),
            ("failed", row.failed.0, row.failed.1),
            ("passed", row.passed.0, row.passed.1),
            ("skipped", row.skipped.0, row.skipped.1),
        ];
        for (outcome, count, duration_ms) in outcomes {
            if count > 0 {
                out.push(RunnerOutcomeTotal {
                    runner: runner.clone(),
                    outcome: outcome.to_owned(),
                    count,
                    duration_ms,
                });
            }
        }
    }
    out
}

async fn read_rollup_runners_map(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
) -> sqlx::Result<BTreeMap<String, RollupRunnerRow>> {
    let rows = sqlx::query(
        "SELECT runner, admitted_order,
                passed_count, passed_duration_ms,
                failed_count, failed_duration_ms,
                skipped_count, skipped_duration_ms,
                errored_count, errored_duration_ms
         FROM job_observation_rollup_runners
         WHERE kitchen_id = ?1",
    )
    .bind(kitchen_id)
    .fetch_all(conn)
    .await?;

    let mut map = BTreeMap::new();
    for row in rows {
        let runner: String = row.try_get(0)?;
        map.insert(
            runner,
            RollupRunnerRow {
                admitted_order: row.try_get(1)?,
                passed: (
                    parse_u64_text(row.try_get::<String, _>(2)?.as_str()),
                    parse_u64_text(row.try_get::<String, _>(3)?.as_str()),
                ),
                failed: (
                    parse_u64_text(row.try_get::<String, _>(4)?.as_str()),
                    parse_u64_text(row.try_get::<String, _>(5)?.as_str()),
                ),
                skipped: (
                    parse_u64_text(row.try_get::<String, _>(6)?.as_str()),
                    parse_u64_text(row.try_get::<String, _>(7)?.as_str()),
                ),
                errored: (
                    parse_u64_text(row.try_get::<String, _>(8)?.as_str()),
                    parse_u64_text(row.try_get::<String, _>(9)?.as_str()),
                ),
            },
        );
    }
    Ok(map)
}

/// Keyset-paginated scan of `controller_events` in durable insertion order
/// (`rowid ASC`), keeping memory O(page_size + MAX_RUNNERS).
///
/// When `exclude_pending` is true, rows still waiting in
/// `job_observation_rollup_pending` are skipped so the subsequent pending drain
/// folds them exactly once in their arrival order.
async fn fold_controller_events_paged(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
    exclude_pending: bool,
    totals: &mut JobObservationTotals,
    runners: &mut BTreeMap<String, RollupRunnerRow>,
) -> sqlx::Result<()> {
    let mut cursor_rowid: i64 = 0;
    loop {
        let rows = if exclude_pending {
            sqlx::query(
                "SELECT ce.rowid, ce.payload_json
                 FROM controller_events ce
                 WHERE ce.kitchen_id = ?1
                   AND ce.observer = 'gate'
                   AND ce.kind = 'point'
                   AND ce.rowid > ?2
                   AND NOT EXISTS (
                       SELECT 1 FROM job_observation_rollup_pending p
                       WHERE p.kitchen_id = ce.kitchen_id AND p.event_id = ce.event_id
                   )
                 ORDER BY ce.rowid ASC
                 LIMIT ?3",
            )
            .bind(kitchen_id)
            .bind(cursor_rowid)
            .bind(SCAN_PAGE_SIZE)
            .fetch_all(&mut *conn)
            .await?
        } else {
            sqlx::query(
                "SELECT rowid, payload_json
                 FROM controller_events
                 WHERE kitchen_id = ?1
                   AND observer = 'gate'
                   AND kind = 'point'
                   AND rowid > ?2
                 ORDER BY rowid ASC
                 LIMIT ?3",
            )
            .bind(kitchen_id)
            .bind(cursor_rowid)
            .bind(SCAN_PAGE_SIZE)
            .fetch_all(&mut *conn)
            .await?
        };
        let count = rows.len();
        for row in rows {
            cursor_rowid = row.try_get(0)?;
            let payload_json: String = row.try_get(1)?;
            let Ok(envelope) = serde_json::from_str::<PayloadJobObservation<'_>>(&payload_json)
            else {
                continue;
            };
            if let Some(obs) = envelope.job_observation {
                apply_observation_to_rollup(totals, runners, &obs);
            }
        }
        if count < SCAN_PAGE_SIZE as usize {
            break;
        }
    }
    Ok(())
}

/// Keyset-paginated fold over `job_observation_rollup_pending` in durable
/// trigger-capture order (`seq ASC`). Returns the highest `seq` folded, plus
/// the set of touched runner names so callers only upsert changed runner rows.
async fn fold_pending_paged(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
    totals: &mut JobObservationTotals,
    runners: &mut BTreeMap<String, RollupRunnerRow>,
) -> sqlx::Result<(Option<i64>, std::collections::BTreeSet<String>)> {
    let mut cursor_seq: i64 = 0;
    let mut max_seq: Option<i64> = None;
    let mut touched = std::collections::BTreeSet::new();
    loop {
        let rows = sqlx::query(
            "SELECT seq, payload_json
             FROM job_observation_rollup_pending
             WHERE kitchen_id = ?1 AND seq > ?2
             ORDER BY seq ASC
             LIMIT ?3",
        )
        .bind(kitchen_id)
        .bind(cursor_seq)
        .bind(SCAN_PAGE_SIZE)
        .fetch_all(&mut *conn)
        .await?;
        let count = rows.len();
        for row in rows {
            let seq: i64 = row.try_get(0)?;
            cursor_seq = seq;
            max_seq = Some(seq);
            let payload_json: String = row.try_get(1)?;
            let Ok(envelope) = serde_json::from_str::<PayloadJobObservation<'_>>(&payload_json)
            else {
                continue;
            };
            if let Some(obs) = envelope.job_observation {
                if let Some(runner) = apply_observation_to_rollup(totals, runners, &obs) {
                    touched.insert(runner);
                }
            }
        }
        if count < SCAN_PAGE_SIZE as usize {
            break;
        }
    }
    Ok((max_seq, touched))
}

/// Drain `job_observation_rollup_pending` into the incremental rollup tables
/// inside the ingest transaction immediately after `insert_event` succeeds.
///
/// Because migration 0029 installs an `AFTER INSERT` trigger on
/// `controller_events`, every newly inserted gate point — whether written by
/// this writer or an older 0028 writer during rollback/mixed-version operation,
/// and independent of `claim_uid` projection outcome — lands in the pending
/// table in durable insertion order and is folded once in bounded pages.
pub(super) async fn flush_pending_in_tx(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
) -> sqlx::Result<()> {
    if !has_rollup_tables(conn).await? {
        return Ok(());
    }
    let existing_totals = read_rollup_totals_row(conn, kitchen_id).await?;
    let (mut totals, mut runners, write_all_runners) = match existing_totals {
        Some(totals) => {
            let runners = read_rollup_runners_map(conn, kitchen_id).await?;
            (totals, runners, false)
        }
        None => {
            let mut totals = JobObservationTotals::default();
            let mut runners = BTreeMap::new();
            fold_controller_events_paged(conn, kitchen_id, true, &mut totals, &mut runners).await?;
            (totals, runners, true)
        }
    };

    let (max_seq, touched_runners) =
        fold_pending_paged(conn, kitchen_id, &mut totals, &mut runners).await?;
    write_totals_row(conn, kitchen_id, &totals).await?;
    if write_all_runners {
        for (runner, row) in &runners {
            write_runner_row(conn, kitchen_id, runner, row).await?;
        }
    } else {
        for runner in &touched_runners {
            if let Some(row) = runners.get(runner) {
                write_runner_row(conn, kitchen_id, runner, row).await?;
            }
        }
    }
    if let Some(seq) = max_seq {
        sqlx::query(
            "DELETE FROM job_observation_rollup_pending
             WHERE kitchen_id = ?1 AND seq <= ?2",
        )
        .bind(kitchen_id)
        .bind(seq)
        .execute(conn)
        .await?;
    }
    Ok(())
}

/// Monotonic all-time totals across stored `job_observation` events for
/// Prometheus `/metrics`.
///
/// Reads O(1) incremental rollup tables plus any un-drained rows in
/// `job_observation_rollup_pending` (zero rows during steady-state 0029 writes;
/// captures inserts from older 0028 writers during rollback/mixed-version
/// operation without omission), falling back to a bounded paged scan on
/// pre-migration databases or freshly upgraded databases before the first write.
pub async fn summarize_totals(pool: &SqlitePool) -> sqlx::Result<JobObservationTotals> {
    let mut tx = pool.begin().await?;
    if !has_event_tables(&mut tx).await? {
        tx.commit().await?;
        return Ok(JobObservationTotals::default());
    }
    let Some(kitchen_id): Option<String> =
        sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id = 1")
            .fetch_optional(&mut *tx)
            .await?
    else {
        tx.commit().await?;
        return Ok(JobObservationTotals::default());
    };

    let (mut totals, mut runners) = if has_rollup_tables(&mut tx).await? {
        if let Some(totals) = read_rollup_totals_row(&mut tx, &kitchen_id).await? {
            let mut totals = totals;
            let mut runners = read_rollup_runners_map(&mut tx, &kitchen_id).await?;
            let _ = fold_pending_paged(&mut tx, &kitchen_id, &mut totals, &mut runners).await?;
            (totals, runners)
        } else {
            let mut totals = JobObservationTotals::default();
            let mut runners = BTreeMap::new();
            fold_controller_events_paged(&mut tx, &kitchen_id, true, &mut totals, &mut runners)
                .await?;
            let _ = fold_pending_paged(&mut tx, &kitchen_id, &mut totals, &mut runners).await?;
            (totals, runners)
        }
    } else {
        let mut totals = JobObservationTotals::default();
        let mut runners = BTreeMap::new();
        fold_controller_events_paged(&mut tx, &kitchen_id, false, &mut totals, &mut runners)
            .await?;
        (totals, runners)
    };
    tx.commit().await?;

    totals.runners = runners_map_to_totals(std::mem::take(&mut runners));
    Ok(totals)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controller_events::{decode_batch, kitchen_id, ObserverScope};
    use crate::migrations::MIGRATOR;
    use serde_json::json;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::collections::BTreeSet;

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

    #[tokio::test]
    async fn summarize_totals_reads_incremental_rollup_without_scanning_pruned_events() {
        let (pool, kid) = test_pool().await;
        let t0: i64 = 1_765_000_000_000_000_000;
        let batch = json!([
            {
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "rollup-gate-1",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0,
                "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": 75, "outcome": "admitted"}}
            },
            {
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "rollup-runner-1",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0 + 1,
                "payload": {"job_observation": {"kind": "runner_result", "runner": "cargo", "outcome": "passed", "duration_ms": 320}}
            }
        ]);
        let authorized = decode_batch(batch.to_string().as_bytes())
            .unwrap()
            .authorize(ObserverScope::owner(kid.clone()))
            .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            authorized.ingest(&mut conn, t0 + 10).await.unwrap();
        }
        // Delete raw controller_events rows to prove summarize_totals serves
        // directly from the incremental rollup tables instead of rescanning.
        sqlx::query("DELETE FROM controller_events")
            .execute(&pool)
            .await
            .unwrap();

        let totals = summarize_totals(&pool).await.unwrap();
        assert_eq!(totals.heavy_gate_admitted, 1);
        assert_eq!(totals.heavy_gate_wait_ms, 75);
        assert_eq!(totals.runner_results_total, 1);
        assert_eq!(totals.runners.len(), 1);
        assert_eq!(totals.runners[0].runner, "cargo");
        assert_eq!(totals.runners[0].outcome, "passed");
        assert_eq!(totals.runners[0].count, 1);
        assert_eq!(totals.runners[0].duration_ms, 320);
    }

    #[tokio::test]
    async fn first_post_migration_write_backfills_preexisting_events_once() {
        let (pool, kid) = test_pool().await;
        let t0: i64 = 1_765_000_000_000_000_000;
        let first = decode_batch(
            json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "legacy-1",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0,
                "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": 40, "outcome": "denied"}}
            }])
            .to_string()
            .as_bytes(),
        )
        .unwrap()
        .authorize(ObserverScope::owner(kid.clone()))
        .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            first.ingest(&mut conn, t0 + 1).await.unwrap();
        }
        // Simulate an upgraded DB where controller_events has pre-existing rows
        // but the new rollup tables are empty.
        sqlx::query("DELETE FROM job_observation_rollup_totals")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM job_observation_rollup_runners")
            .execute(&pool)
            .await
            .unwrap();

        // Read before any post-migration write falls back to scanning cleanly.
        let before = summarize_totals(&pool).await.unwrap();
        assert_eq!(before.heavy_gate_denied, 1);
        assert_eq!(before.heavy_gate_wait_ms, 40);

        // Next write backfills pre-existing + new row once without double counting.
        let second = decode_batch(
            json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "post-upgrade-2",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0 + 2,
                "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": 60, "outcome": "admitted"}}
            }])
            .to_string()
            .as_bytes(),
        )
        .unwrap()
        .authorize(ObserverScope::owner(kid))
        .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            second.ingest(&mut conn, t0 + 3).await.unwrap();
        }

        sqlx::query("DELETE FROM controller_events")
            .execute(&pool)
            .await
            .unwrap();
        let after = summarize_totals(&pool).await.unwrap();
        assert_eq!(after.heavy_gate_denied, 1);
        assert_eq!(after.heavy_gate_admitted, 1);
        assert_eq!(after.heavy_gate_wait_ms, 100);
    }

    #[tokio::test]
    async fn older_0028_writer_inserts_while_0029_installed_are_never_omitted() {
        let (pool, kid) = test_pool().await;
        let t0: i64 = 1_765_000_000_000_000_000;

        let first = decode_batch(
            json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "v29-1",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0,
                "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": 10, "outcome": "admitted"}}
            }])
            .to_string()
            .as_bytes(),
        )
        .unwrap()
        .authorize(ObserverScope::owner(kid.clone()))
        .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            first.ingest(&mut conn, t0 + 1).await.unwrap();
        }

        // Simulate an older 0028 writer inserting directly into controller_events
        // while migration 0029 is installed.
        sqlx::query(
            "INSERT INTO controller_events
             (event_id, schema_version, observer, kind, source_event_id, kitchen_id,
              repo, source_time_ns, received_at_ns, payload_json, payload_hash)
             VALUES (?1, 1, 'gate', 'point', 'v28-direct', ?2, 'acme/widgets', ?3, ?3, ?4, 'h1')",
        )
        .bind("ev-v28-direct")
        .bind(&kid)
        .bind(t0 + 2)
        .bind(
            json!({"job_observation": {"kind": "heavy_gate_admission", "wait_ms": 90, "outcome": "timed_out"}})
                .to_string(),
        )
        .execute(&pool)
        .await
        .unwrap();

        let during_mixed = summarize_totals(&pool).await.unwrap();
        assert_eq!(during_mixed.heavy_gate_admitted, 1);
        assert_eq!(during_mixed.heavy_gate_timed_out, 1);
        assert_eq!(during_mixed.heavy_gate_wait_ms, 100);

        let resumed = decode_batch(
            json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "v29-2",
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": t0 + 3,
                "payload": {"job_observation": {"kind": "heavy_gate_admission", "wait_ms": 50, "outcome": "denied"}}
            }])
            .to_string()
            .as_bytes(),
        )
        .unwrap()
        .authorize(ObserverScope::owner(kid))
        .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            resumed.ingest(&mut conn, t0 + 4).await.unwrap();
        }

        let pending_left: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM job_observation_rollup_pending")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(pending_left, 0);

        sqlx::query("DELETE FROM controller_events")
            .execute(&pool)
            .await
            .unwrap();
        let after_resume = summarize_totals(&pool).await.unwrap();
        assert_eq!(after_resume.heavy_gate_admitted, 1);
        assert_eq!(after_resume.heavy_gate_timed_out, 1);
        assert_eq!(after_resume.heavy_gate_denied, 1);
        assert_eq!(after_resume.heavy_gate_wait_ms, 150);
    }

    #[tokio::test]
    async fn gate_observation_with_mismatched_claim_uid_is_still_counted_in_rollup() {
        let (pool, kid) = test_pool().await;
        let t0: i64 = 1_765_000_000_000_000_000;

        let seed_claim = decode_batch(
            json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "claim-owner",
                "kitchen_id": kid,
                "repo": "acme/repo-a",
                "run_id": "run-a",
                "source_time_ns": t0,
                "payload": {"claim_uid": "claim-shared", "state": "queued"}
            }])
            .to_string()
            .as_bytes(),
        )
        .unwrap()
        .authorize(ObserverScope::owner(kid.clone()))
        .unwrap();

        let mismatched = decode_batch(
            json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "obs-mismatch",
                "kitchen_id": kid,
                "repo": "acme/repo-b",
                "run_id": "run-b",
                "source_time_ns": t0 + 1,
                "payload": {
                    "claim_uid": "claim-shared",
                    "job_observation": {"kind": "heavy_gate_admission", "wait_ms": 33, "outcome": "admitted"}
                }
            }])
            .to_string()
            .as_bytes(),
        )
        .unwrap()
        .authorize(ObserverScope::owner(kid))
        .unwrap();

        {
            let mut conn = pool.acquire().await.unwrap();
            seed_claim.ingest(&mut conn, t0 + 1).await.unwrap();
            let ack = mismatched.ingest(&mut conn, t0 + 2).await.unwrap();
            assert_eq!(ack.accepted, 1);
            assert!(!ack.events[0].projected);
        }

        let live = summarize_totals(&pool).await.unwrap();
        assert_eq!(live.heavy_gate_admitted, 1);
        assert_eq!(live.heavy_gate_wait_ms, 33);

        sqlx::query("DELETE FROM job_observation_rollup_totals")
            .execute(&pool)
            .await
            .unwrap();
        let rebuilt = summarize_totals(&pool).await.unwrap();
        assert_eq!(rebuilt, live);
    }

    #[tokio::test]
    async fn out_of_order_runners_beyond_cap_match_identically_after_down_up_rebuild() {
        let (pool, kid) = test_pool().await;
        let t0: i64 = 1_765_000_000_000_000_000;

        let mut batch = Vec::new();
        for i in 0..40usize {
            let ts = if i % 3 == 0 { t0 } else { t0 + (40 - i) as i64 };
            batch.push(json!({
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": format!("ooo-{i:02}"),
                "kitchen_id": kid,
                "repo": "acme/widgets",
                "source_time_ns": ts,
                "payload": {
                    "job_observation": {
                        "kind": "runner_result",
                        "runner": format!("runner-{i:02}"),
                        "outcome": "passed",
                        "duration_ms": 10 + i as u64
                    }
                }
            }));
        }
        let authorized = decode_batch(json!(batch).to_string().as_bytes())
            .unwrap()
            .authorize(ObserverScope::owner(kid))
            .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            authorized.ingest(&mut conn, t0 + 100).await.unwrap();
        }
        let live = summarize_totals(&pool).await.unwrap();
        assert_eq!(live.runners.len(), MAX_RUNNERS);

        // Execute actual migration 0029 down + up SQL and verify reconstructed
        // rollup matches live ingestion identically.
        let down_sql =
            include_str!("../../migrations/0029_compatible_job_observation_rollups.down.sql");
        let up_sql =
            include_str!("../../migrations/0029_compatible_job_observation_rollups.up.sql");
        sqlx::raw_sql(down_sql).execute(&pool).await.unwrap();
        let during_down = summarize_totals(&pool).await.unwrap();
        assert_eq!(during_down, live);
        sqlx::raw_sql(up_sql).execute(&pool).await.unwrap();
        let rebuilt = summarize_totals(&pool).await.unwrap();
        assert_eq!(rebuilt, live);
    }
}
