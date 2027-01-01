//! Persisted pipeline Health, computed from the SQLite interval
//! projections in one read transaction.
//!
//! This never reads lab-gate files, `$HOME` or `/proc`, so remote kitchens get
//! real numbers instead of zeros. Attempts and unique deliveries are counted
//! separately. Infrastructure loss (an `infra*` failure category, a lost worker
//! or a stale open interval) is excluded from test and model quality.
//! Utilization is reported only against an observed capacity sample.

use std::collections::{BTreeMap, HashMap, HashSet};

use order_up_core::builder::Coverage;
use serde::Serialize;
use sqlx::{Row, SqliteConnection, SqlitePool};

/// An open interval with no heartbeat for this long is a lost worker.
const STALE_NS: i64 = 300_000_000_000;
const MAX_INTERVALS: i64 = 50_000;
const MAX_TEST_ROWS: i64 = 50_000;
const MAX_MODELS: usize = 16;
const MAX_FLAKY: usize = 20;
const MAX_CATEGORIES: usize = 12;
const BUCKETS: i64 = 12;

/// Duration percentiles for one pipeline phase, in milliseconds.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct LatencyStat {
    pub phase: &'static str,
    pub samples: usize,
    pub p50_ms: Option<i64>,
    pub p90_ms: Option<i64>,
    pub p95_ms: Option<i64>,
    pub max_ms: Option<i64>,
}

/// Attempts that finished and deliveries that landed in one window slice.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ThroughputBucket {
    pub start_ms: i64,
    pub attempts: usize,
    pub landed: usize,
}

/// How often one failure category ended an interval.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct FailureCount {
    pub category: String,
    pub count: usize,
    pub infra: bool,
}

/// Live attempt quality for one coding model, with infrastructure loss excluded.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ModelQuality {
    pub provider: Option<String>,
    pub model: String,
    pub attempts: usize,
    pub passed: usize,
    pub failed: usize,
    pub infra_excluded: usize,
    pub pass_rate_pct: Option<f64>,
}

/// A test case that both failed and passed (or was reported flaky) in one delivery.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct FlakyCase {
    pub repo: String,
    pub suite: String,
    pub case_name: String,
    pub attempts: usize,
}

/// Test outcomes from `test_case_results`, with infra-lost attempts excluded.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct TestQuality {
    pub cases: usize,
    pub passed: usize,
    pub failed: usize,
    pub flaky: usize,
    pub infra_excluded_rows: usize,
    pub flaky_cases: Vec<FlakyCase>,
}

/// Aggregated per-test-case runtime and flakiness telemetry for one repository
/// over a recent window, used by scheduled test-suite weeding audits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RepoTestCaseTiming {
    pub suite: String,
    pub case_name: String,
    pub avg_duration_ms: u64,
    pub max_duration_ms: u64,
    pub flaky_count: u64,
    pub run_count: u64,
}

/// Busy worker time against the latest kitchen capacity observed by the report cutoff.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Utilization {
    pub slots_total: i64,
    pub busy_slot_ms: i64,
    pub utilization_pct: f64,
    pub capacity_coverage: Coverage,
    pub capacity_observed_ms: i64,
}

/// Bounded persisted Health report. Every list keeps its full total.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct PersistedHealth {
    pub window_hours: u32,
    pub from_ms: i64,
    pub to_ms: i64,
    pub coverage: Coverage,
    pub observed_ms: Option<i64>,
    pub intervals: usize,
    pub truncated: bool,
    pub tests_truncated: bool,
    pub attempts: usize,
    pub unique_deliveries: usize,
    pub retried_deliveries: usize,
    pub retries: usize,
    pub landed_deliveries: usize,
    pub passed_attempts: usize,
    pub failed_attempts: usize,
    pub cancelled_attempts: usize,
    /// Terminal landing without a recognized verdict, excluded from pass rates.
    pub unknown_attempts: usize,
    pub infra_lost_attempts: usize,
    pub open_attempts: usize,
    pub lost_workers: usize,
    pub latency: Vec<LatencyStat>,
    pub throughput_bucket_minutes: i64,
    pub throughput: Vec<ThroughputBucket>,
    pub failure_categories: Vec<FailureCount>,
    pub failure_categories_total: usize,
    pub tests: TestQuality,
    pub flaky_cases_total: usize,
    pub utilization: Option<Utilization>,
    pub utilization_unavailable: Option<&'static str>,
    pub models: Vec<ModelQuality>,
    pub models_total: usize,
    /// GitHub Actions jobs the controller only watches. They never enter the
    /// attempt, quality or utilization numbers above.
    pub observed_ci: ObservedCi,
    /// Untrusted agent-reported worker job observations (`observer = 'gate'`).
    /// Never feeds verification, test health, or merge authority.
    pub worker_job_observations: crate::controller_events::WorkerJobObservations,
}

/// Observed (not dispatched) Actions jobs in the window, bounded to
/// [`MAX_OBSERVED`] rows with `truncated` set beyond that.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct ObservedCi {
    pub jobs: usize,
    pub queued: usize,
    pub running: usize,
    /// Open with no recent poll: the job never reported completion.
    pub stale: usize,
    pub passed: usize,
    pub failed: usize,
    /// Cancelled, timed out or concluded without a recognised verdict.
    pub other: usize,
    pub queue_p50_ms: Option<i64>,
    pub queue_p90_ms: Option<i64>,
    pub run_p50_ms: Option<i64>,
    pub run_p90_ms: Option<i64>,
    pub truncated: bool,
}

const MAX_OBSERVED: i64 = 5_000;

async fn read_observed_ci(
    conn: &mut SqliteConnection,
    from: i64,
    now_ns: i64,
) -> sqlx::Result<ObservedCi> {
    let rows = sqlx::query(
        "SELECT kind, started_at_ns, finished_at_ns, last_observed_at_ns, end_reason, failure_category
         FROM execution_intervals
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
           AND provider = 'github-actions' AND started_at_ns <= ?2
           AND COALESCE(finished_at_ns, last_observed_at_ns) >= ?1
         ORDER BY started_at_ns DESC, interval_id LIMIT ?3",
    )
    .bind(from)
    .bind(now_ns)
    .bind(MAX_OBSERVED + 1)
    .fetch_all(conn)
    .await?;
    let mut out = ObservedCi {
        truncated: rows.len() as i64 > MAX_OBSERVED,
        ..Default::default()
    };
    let (mut queue, mut run) = (Vec::new(), Vec::new());
    for row in rows.into_iter().take(MAX_OBSERVED as usize) {
        let kind: String = row.try_get("kind")?;
        let started: i64 = row.try_get("started_at_ns")?;
        let finished: Option<i64> = row.try_get("finished_at_ns")?;
        let seen: i64 = row.try_get("last_observed_at_ns")?;
        let fresh = now_ns.saturating_sub(seen) <= STALE_NS;
        let is_queue = kind == "queue";
        if !is_queue {
            out.jobs += 1;
        }
        let Some(finished) = finished else {
            match (is_queue, fresh) {
                (_, false) => out.stale += usize::from(!is_queue),
                (true, true) => out.queued += 1,
                (false, true) => out.running += 1,
            }
            continue;
        };
        let duration = finished.saturating_sub(started).max(0);
        if is_queue {
            queue.push(duration);
            continue;
        }
        run.push(duration);
        let reason: Option<String> = row.try_get("end_reason")?;
        let category: Option<String> = row.try_get("failure_category")?;
        match (reason.as_deref(), category.as_deref()) {
            (Some("success" | "neutral" | "skipped"), None) => out.passed += 1,
            (_, Some("ci_failed")) => out.failed += 1,
            _ => out.other += 1,
        }
    }
    queue.sort_unstable();
    run.sort_unstable();
    out.queue_p50_ms = percentile_ms(&queue, 0.50);
    out.queue_p90_ms = percentile_ms(&queue, 0.90);
    out.run_p50_ms = percentile_ms(&run, 0.50);
    out.run_p90_ms = percentile_ms(&run, 0.90);
    Ok(out)
}

struct Interval {
    repo: String,
    delivery: String,
    attempt: i64,
    kind: String,
    runtime: String,
    claim: Option<String>,
    lost_verifier: bool,
    provider: Option<String>,
    model: Option<String>,
    started: i64,
    finished: Option<i64>,
    observed: i64,
    end_reason: Option<String>,
    failure_category: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Open,
    Lost,
    Infra,
    Cancelled,
    Unknown,
    Failed,
    Passed,
}

fn is_infra(label: &str) -> bool {
    let l = label.trim();
    (l.len() >= 5 && l.as_bytes()[..5].eq_ignore_ascii_case(b"infra"))
        || l.eq_ignore_ascii_case("provision_failed")
        || is_worker_loss(l)
}

fn is_worker_loss(label: &str) -> bool {
    let l = label.trim();
    l.eq_ignore_ascii_case("worker_lost")
        || l.eq_ignore_ascii_case("lost")
        || l.eq_ignore_ascii_case("sandbox_lost")
        || l.eq_ignore_ascii_case("node_lost")
        || l.eq_ignore_ascii_case("heartbeat_lost")
        || l.eq_ignore_ascii_case("evicted")
        || l.eq_ignore_ascii_case("preempted")
        || l.eq_ignore_ascii_case("claim_expired")
        || l.eq_ignore_ascii_case("lease_expired")
}

fn is_cancel(label: &str) -> bool {
    let l = label.trim();
    l.eq_ignore_ascii_case("cancelled")
        || l.eq_ignore_ascii_case("canceled")
        || l.eq_ignore_ascii_case("deferred")
        || l.eq_ignore_ascii_case("superseded")
        || l.eq_ignore_ascii_case("aborted")
}

fn is_failure_reason(label: &str) -> bool {
    let l = label.trim();
    l.eq_ignore_ascii_case("failed")
        || l.eq_ignore_ascii_case("failure")
        || l.eq_ignore_ascii_case("error")
        || l.eq_ignore_ascii_case("stage_failed")
        || l.eq_ignore_ascii_case("rejected")
        || l.eq_ignore_ascii_case("changes_requested")
        || l.eq_ignore_ascii_case("timeout")
        || l.eq_ignore_ascii_case("timed_out")
}

impl Interval {
    fn outcome(&self, now: i64) -> Outcome {
        if self.finished.is_none() {
            return if !matches!(self.kind.as_str(), "queue" | "cleanup")
                && now.saturating_sub(self.observed) > STALE_NS
            {
                Outcome::Lost
            } else {
                Outcome::Open
            };
        }
        let labels = [self.failure_category.as_deref(), self.end_reason.as_deref()];
        if labels.iter().flatten().any(|l| is_infra(l)) {
            Outcome::Infra
        } else if labels.iter().flatten().any(|l| is_cancel(l)) {
            Outcome::Cancelled
        } else if self.failure_category.is_some()
            || self.end_reason.as_deref().is_some_and(is_failure_reason)
        {
            Outcome::Failed
        } else if self.kind == "land"
            && !self.end_reason.as_deref().is_some_and(|reason| {
                let r = reason.trim();
                r.eq_ignore_ascii_case("passed")
                    || r.eq_ignore_ascii_case("success")
                    || r.eq_ignore_ascii_case("succeeded")
                    || r.eq_ignore_ascii_case("merged")
                    || r.eq_ignore_ascii_case("landed")
            })
        {
            // A terminal event only says that work stopped. It need not have landed.
            Outcome::Unknown
        } else {
            Outcome::Passed
        }
    }

    fn duration(&self) -> Option<i64> {
        self.finished.map(|f| f.saturating_sub(self.started).max(0))
    }

    /// The label recorded for a failure, if this interval failed.
    fn failure_label(&self, outcome: Outcome) -> Option<String> {
        match outcome {
            Outcome::Lost => Some("lost_heartbeat".to_owned()),
            Outcome::Infra | Outcome::Failed => self
                .failure_category
                .as_deref()
                .or(self.end_reason.as_deref())
                .map(|l| l.trim().to_ascii_lowercase()),
            _ => None,
        }
    }
}

fn attempt_outcome_iter(outcomes: impl Iterator<Item = Outcome>) -> Outcome {
    let mut has_open = false;
    let mut has_failed = false;
    let mut has_cancelled = false;
    let mut has_unknown = false;
    for o in outcomes {
        match o {
            Outcome::Lost | Outcome::Infra => return Outcome::Infra,
            Outcome::Open => has_open = true,
            Outcome::Failed => has_failed = true,
            Outcome::Cancelled => has_cancelled = true,
            Outcome::Unknown => has_unknown = true,
            Outcome::Passed => {}
        }
    }
    if has_open {
        Outcome::Open
    } else if has_failed {
        Outcome::Failed
    } else if has_cancelled {
        Outcome::Cancelled
    } else if has_unknown {
        Outcome::Unknown
    } else {
        Outcome::Passed
    }
}

#[cfg(test)]
fn attempt_outcome(outcomes: &[Outcome]) -> Outcome {
    attempt_outcome_iter(outcomes.iter().copied())
}

/// Nearest-rank percentile over durations in nanoseconds, returned in milliseconds.
fn percentile_ms(sorted: &[i64], p: f64) -> Option<i64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p * sorted.len() as f64 - 1e-9).ceil() as usize).clamp(1, sorted.len());
    Some(sorted[rank - 1] / 1_000_000)
}

fn latency(phase: &'static str, mut samples: Vec<i64>) -> LatencyStat {
    samples.sort_unstable();
    LatencyStat {
        phase,
        samples: samples.len(),
        p50_ms: percentile_ms(&samples, 0.50),
        p90_ms: percentile_ms(&samples, 0.90),
        p95_ms: percentile_ms(&samples, 0.95),
        max_ms: samples.last().map(|ns| ns / 1_000_000),
    }
}

/// Disjoint exclusions and the total excluded time before each one.
/// A coding interval needs just two binary searches, regardless of how many
/// queue, provisioning and setup intervals its attempt contains.
struct TimeUnion {
    spans: Vec<Span>,
    total: i64,
}

struct Span {
    start: i64,
    end: i64,
    before: i64,
}

impl TimeUnion {
    fn new(mut ranges: Vec<(i64, i64)>) -> Self {
        ranges.sort_unstable();
        let mut spans: Vec<Span> = Vec::new();
        let mut total = 0;
        for (start, end) in ranges {
            if end <= start {
                continue;
            }
            if let Some(last) = spans.last_mut().filter(|last| start <= last.end) {
                if end > last.end {
                    total += end - last.end;
                    last.end = end;
                }
            } else {
                spans.push(Span {
                    start,
                    end,
                    before: total,
                });
                total += end - start;
            }
        }
        Self { spans, total }
    }

    fn covered_before(&self, at: i64) -> i64 {
        let n = self.spans.partition_point(|span| span.start < at);
        self.spans[..n]
            .last()
            .map_or(0, |span| span.before + (at.min(span.end) - span.start))
    }

    fn uncovered(&self, start: i64, end: i64) -> i64 {
        if end <= start {
            return 0;
        }
        end - start - (self.covered_before(end) - self.covered_before(start))
    }
}

fn coverage_of(observed: Option<i64>, now: i64) -> Coverage {
    match observed {
        None => Coverage::Missing,
        Some(at) if at > now || now.saturating_sub(at) > STALE_NS => Coverage::Stale,
        Some(_) => Coverage::Fresh,
    }
}

type AttemptKey<'a> = (&'a str, &'a str, i64);

type Attempts<'a> = BTreeMap<AttemptKey<'a>, Vec<usize>>;

async fn read_intervals(
    conn: &mut SqliteConnection,
    from: i64,
    now_ns: i64,
) -> sqlx::Result<(Vec<Interval>, bool)> {
    // Every interval of every delivery that touched the window, so retries and
    // intake time that began before the window still count once. Cleanup
    // overlaps independently, without bringing an old delivery back into scope.
    // The verifier's end event distinguishes loss of a bound worker (no exit)
    // from invalid evidence (an observed exit). Both are infra_loss. Read the
    // indexed event ledger so this works before the private receipt table too.
    let rows = sqlx::query(
        "WITH k AS (SELECT kitchen_id FROM kitchen_identity WHERE id=1),
         touched AS (
             SELECT DISTINCT repo, COALESCE(run_id, contribution_id, interval_id) AS delivery
             FROM execution_intervals
             WHERE kitchen_id = (SELECT kitchen_id FROM k) AND started_at_ns <= ?2
               AND kind <> 'cleanup' AND COALESCE(provider, '') NOT IN ('github-actions', 'kubernetes')
               AND COALESCE(finished_at_ns, last_observed_at_ns) >= ?1
         )
         SELECT i.repo, COALESCE(i.run_id, i.contribution_id, i.interval_id) AS delivery,
                COALESCE(i.attempt, 0) AS attempt, i.kind, i.runtime,
                COALESCE(i.claim_uid, i.worker) AS claim, i.provider, i.model,
                i.started_at_ns, i.finished_at_ns, i.last_observed_at_ns,
                i.end_reason, i.failure_category,
                CASE WHEN i.kind = 'verify' AND i.runtime = 'remote'
                          AND i.claim_uid IS NOT NULL AND i.end_reason = 'infra_loss'
                     THEN EXISTS (
                       SELECT 1 FROM controller_events e
                       WHERE e.interval_id = i.interval_id AND e.source_time_ns = i.finished_at_ns
                         AND e.kitchen_id = i.kitchen_id AND e.repo = i.repo
                         AND e.observer = 'verifier' AND e.kind = 'end'
                         AND json_extract(e.payload_json, '$.end_reason') = 'infra_loss'
                         AND json_extract(e.payload_json, '$.exit_code') IS NULL
                     ) ELSE 0 END AS lost_verifier
         FROM execution_intervals i
         LEFT JOIN touched t ON t.repo = i.repo
                            AND t.delivery = COALESCE(i.run_id, i.contribution_id, i.interval_id)
         WHERE i.kitchen_id = (SELECT kitchen_id FROM k) AND i.started_at_ns <= ?2
           AND COALESCE(i.provider, '') <> 'github-actions'
           AND (t.delivery IS NOT NULL OR
                ((i.kind = 'cleanup' OR i.provider = 'kubernetes')
                 AND COALESCE(i.finished_at_ns, i.last_observed_at_ns) >= ?1))
         ORDER BY i.started_at_ns DESC, i.interval_id
         LIMIT ?3",
    )
    .bind(from)
    .bind(now_ns)
    .bind(MAX_INTERVALS + 1)
    .fetch_all(conn)
    .await?;
    let truncated = rows.len() as i64 > MAX_INTERVALS;
    let mut intervals = Vec::with_capacity(rows.len().min(MAX_INTERVALS as usize));
    for row in rows.into_iter().take(MAX_INTERVALS as usize) {
        intervals.push(Interval {
            repo: row.try_get("repo")?,
            delivery: row.try_get("delivery")?,
            attempt: row.try_get("attempt")?,
            kind: row.try_get("kind")?,
            runtime: row.try_get("runtime")?,
            claim: row.try_get("claim")?,
            lost_verifier: row.try_get("lost_verifier")?,
            provider: row.try_get("provider")?,
            model: row.try_get("model")?,
            started: row.try_get("started_at_ns")?,
            finished: row.try_get("finished_at_ns")?,
            observed: row.try_get("last_observed_at_ns")?,
            end_reason: row.try_get("end_reason")?,
            failure_category: row.try_get("failure_category")?,
        });
    }

    Ok((intervals, truncated))
}

fn group_attempts(intervals: &[Interval]) -> Attempts<'_> {
    let mut attempts = Attempts::new();
    for (idx, i) in intervals.iter().enumerate() {
        if i.kind == "cleanup" || i.provider.as_deref() == Some("kubernetes") {
            continue;
        }
        attempts
            .entry((i.repo.as_str(), i.delivery.as_str(), i.attempt))
            .or_default()
            .push(idx);
    }
    attempts
}

fn classify_attempts<'a>(
    attempts: &Attempts<'a>,
    outcomes: &[Outcome],
) -> HashMap<AttemptKey<'a>, Outcome> {
    attempts
        .iter()
        .map(|(&key, members)| {
            (
                key,
                attempt_outcome_iter(members.iter().map(|&m| outcomes[m])),
            )
        })
        .collect()
}

fn model_quality<'a>(
    intervals: &[Interval],
    attempts: &Attempts<'a>,
    attempt_outcomes: &HashMap<AttemptKey<'a>, Outcome>,
) -> Vec<ModelQuality> {
    // Live model quality from coding intervals, infra loss excluded.
    let mut models: BTreeMap<(Option<&str>, &str), ModelQuality> = BTreeMap::new();
    let mut pairs: HashSet<(Option<&str>, &str)> = HashSet::new();
    for (key, members) in attempts {
        let outcome = attempt_outcomes[key];
        pairs.clear();
        for &m in members {
            let i = &intervals[m];
            if i.kind == "coding" {
                if let Some(model) = i.model.as_deref() {
                    pairs.insert((i.provider.as_deref(), model));
                }
            }
        }
        for &(provider, model) in &pairs {
            let row = models
                .entry((provider, model))
                .or_insert_with(|| ModelQuality {
                    provider: provider.map(str::to_owned),
                    model: model.to_owned(),
                    attempts: 0,
                    passed: 0,
                    failed: 0,
                    infra_excluded: 0,
                    pass_rate_pct: None,
                });
            row.attempts += 1;
            match outcome {
                Outcome::Passed => row.passed += 1,
                Outcome::Failed => row.failed += 1,
                Outcome::Infra | Outcome::Lost => row.infra_excluded += 1,
                Outcome::Open | Outcome::Cancelled | Outcome::Unknown => {}
            }
        }
    }
    models
        .into_values()
        .map(|mut m| {
            let decided = m.passed + m.failed;
            m.pass_rate_pct =
                (decided > 0).then(|| ((m.passed as f64 / decided as f64) * 1000.0).round() / 10.0);
            m
        })
        .collect()
}

/// Compute all live model rows in the same bounded interval sample as Health.
/// Skip the Health-only latency, utilization and test scans for scorecard callers.
pub async fn live_models(
    pool: &SqlitePool,
    now_ns: i64,
    window_hours: u32,
) -> sqlx::Result<Vec<ModelQuality>> {
    let from = now_ns.saturating_sub(window_ns(window_hours));
    let (intervals, _) = {
        let mut conn = pool.acquire().await?;
        read_intervals(&mut conn, from, now_ns).await?
    };
    let outcomes: Vec<_> = intervals.iter().map(|i| i.outcome(now_ns)).collect();
    let attempts = group_attempts(&intervals);
    let attempt_outcomes = classify_attempts(&attempts, &outcomes);
    Ok(model_quality(&intervals, &attempts, &attempt_outcomes))
}

fn window_ns(hours: u32) -> i64 {
    i64::from(hours.clamp(1, 168)) * 3_600_000_000_000
}

/// Aggregate recent per-test-case runtime and flakiness telemetry for `repo`
/// from `test_case_results` (bounded by `window_days` and `limit`).
pub async fn repo_test_case_timings(
    pool: &SqlitePool,
    repo: &str,
    now_ns: i64,
    window_days: u32,
    limit: i64,
) -> sqlx::Result<Vec<RepoTestCaseTiming>> {
    let days = i64::from(window_days.clamp(1, 90));
    let from_ns = now_ns.saturating_sub(days.saturating_mul(86_400).saturating_mul(1_000_000_000));
    let cap = limit.clamp(1, 500);
    let rows = sqlx::query(
        "SELECT suite, case_name,
                COALESCE(CAST(ROUND(AVG(duration_ms)) AS INTEGER), 0) AS avg_ms,
                COALESCE(MAX(duration_ms), 0) AS max_ms,
                SUM(CASE WHEN outcome = 'flaky' THEN 1 ELSE 0 END) AS flaky_count,
                COUNT(*) AS run_count
         FROM test_case_results
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
           AND repo = ?1
           AND observed_at_ns >= ?2 AND observed_at_ns <= ?3
         GROUP BY suite, case_name
         ORDER BY max_ms DESC, flaky_count DESC, suite ASC, case_name ASC
         LIMIT ?4",
    )
    .bind(repo)
    .bind(from_ns)
    .bind(now_ns)
    .bind(cap)
    .fetch_all(pool)
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let avg_ms: i64 = row.try_get("avg_ms").unwrap_or(0);
        let max_ms: i64 = row.try_get("max_ms").unwrap_or(0);
        let flaky_count: i64 = row.try_get("flaky_count").unwrap_or(0);
        let run_count: i64 = row.try_get("run_count").unwrap_or(0);
        out.push(RepoTestCaseTiming {
            suite: row.try_get("suite")?,
            case_name: row.try_get("case_name")?,
            avg_duration_ms: avg_ms.max(0) as u64,
            max_duration_ms: max_ms.max(0) as u64,
            flaky_count: flaky_count.max(0) as u64,
            run_count: run_count.max(0) as u64,
        });
    }
    Ok(out)
}

/// Average total test-case runtime (in milliseconds) per `(run_id, attempt)`
/// across recent recorded runs for `repo` in `test_case_results`.
///
/// Comparable apples-to-apples against [`run_test_case_duration_ms`] for a
/// single verification attempt.
pub async fn repo_baseline_test_suite_duration_ms(
    pool: &SqlitePool,
    repo: &str,
    now_ns: i64,
    window_days: u32,
) -> sqlx::Result<Option<u64>> {
    let days = i64::from(window_days.clamp(1, 90));
    let from_ns = now_ns.saturating_sub(days.saturating_mul(86_400).saturating_mul(1_000_000_000));
    let avg_ms: Option<i64> = sqlx::query_scalar(
        "SELECT CAST(ROUND(AVG(run_total_ms)) AS INTEGER)
         FROM (
             SELECT SUM(COALESCE(duration_ms, 0)) AS run_total_ms
             FROM test_case_results
             WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
               AND repo = ?1
               AND observed_at_ns >= ?2 AND observed_at_ns <= ?3
               AND duration_ms IS NOT NULL
             GROUP BY run_id, attempt
         )",
    )
    .bind(repo)
    .bind(from_ns)
    .bind(now_ns)
    .fetch_one(pool)
    .await?;
    Ok(avg_ms.map(|ms| ms.max(0) as u64))
}

/// Exact total test-case runtime (in milliseconds) recorded in `test_case_results`
/// for one `(repo, run_id, attempt)` verification pass. Returns `None` if no
/// per-test durations were recorded for that attempt.
pub async fn run_test_case_duration_ms(
    pool: &SqlitePool,
    repo: &str,
    run_id: &str,
    attempt: i64,
) -> sqlx::Result<Option<u64>> {
    let row = sqlx::query(
        "SELECT COUNT(duration_ms) AS sample_count,
                COALESCE(SUM(duration_ms), 0) AS total_ms
         FROM test_case_results
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
           AND repo = ?1
           AND run_id = ?2
           AND attempt = ?3",
    )
    .bind(repo)
    .bind(run_id)
    .bind(attempt)
    .fetch_one(pool)
    .await?;
    let sample_count: i64 = row.try_get("sample_count").unwrap_or(0);
    if sample_count <= 0 {
        return Ok(None);
    }
    let total_ms: i64 = row.try_get("total_ms").unwrap_or(0);
    Ok(Some(total_ms.max(0) as u64))
}

/// Build the persisted Health report for the `window_hours` ending at `now_ns`.
pub async fn report(
    pool: &SqlitePool,
    now_ns: i64,
    window_hours: u32,
) -> sqlx::Result<PersistedHealth> {
    let window_hours = window_hours.clamp(1, 168);
    let window_ns = window_ns(window_hours);
    let from = now_ns.saturating_sub(window_ns);
    let mut tx = pool.begin().await?;

    let observed: Option<i64> = sqlx::query_scalar(
        "SELECT MAX(last_observed_at_ns) FROM execution_intervals
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
           AND COALESCE(provider, '') <> 'github-actions'",
    )
    .fetch_one(&mut *tx)
    .await?;
    let observed_ci = read_observed_ci(&mut tx, from, now_ns).await?;
    let worker_job_observations =
        crate::controller_events::summarize_job_observations_in_tx(&mut tx, from, now_ns).await?;

    let (intervals, truncated) = read_intervals(&mut tx, from, now_ns).await?;

    let test_rows = sqlx::query(
        "SELECT repo, run_id, attempt, suite, case_name, outcome FROM test_case_results
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
           AND observed_at_ns >= ?1 AND observed_at_ns <= ?2
         ORDER BY observed_at_ns DESC, id DESC LIMIT ?3",
    )
    .bind(from)
    .bind(now_ns)
    .bind(MAX_TEST_ROWS + 1)
    .fetch_all(&mut *tx)
    .await?;

    let capacity = sqlx::query(
        "SELECT slots_total, observed_at_ns FROM capacity_samples
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
           AND scope = 'kitchen' AND observed_at_ns <= ?1
         ORDER BY observed_at_ns DESC, id DESC LIMIT 1",
    )
    .bind(now_ns)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;

    let in_window = |at: i64| at >= from && at <= now_ns;
    let outcomes: Vec<Outcome> = intervals.iter().map(|i| i.outcome(now_ns)).collect();

    // Claim cleanup can outlive the recorded verdict (e.g. a retried DELETE).
    // Keep its occupied time for utilization, outside attempts and deliveries.
    let attempts = group_attempts(&intervals);
    let attempt_outcomes = classify_attempts(&attempts, &outcomes);
    let mut deliveries: BTreeMap<(&str, &str), Vec<usize>> = BTreeMap::new();
    for (&(repo, delivery, _), members) in &attempts {
        deliveries
            .entry((repo, delivery))
            .or_default()
            .extend(members);
    }
    let count = |want: Outcome| attempt_outcomes.values().filter(|o| **o == want).count();

    let mut retried_deliveries = 0usize;
    let mut retries = 0usize;
    let mut prev_delivery: Option<(&str, &str)> = None;
    let mut group_count = 0usize;
    for &(repo, delivery, _) in attempts.keys() {
        if prev_delivery == Some((repo, delivery)) {
            group_count += 1;
        } else {
            if group_count > 1 {
                retried_deliveries += 1;
                retries += group_count - 1;
            }
            prev_delivery = Some((repo, delivery));
            group_count = 1;
        }
    }
    if group_count > 1 {
        retried_deliveries += 1;
        retries += group_count - 1;
    }

    // Phase latencies over intervals that finished inside the window.
    let mut by_phase: BTreeMap<&'static str, Vec<i64>> = BTreeMap::new();
    let mut coding_net: HashMap<usize, i64> = HashMap::new();
    for members in attempts.values() {
        let mut exclusions = None;
        for &idx in members {
            let i = &intervals[idx];
            let Some(finished) = i.finished else { continue };
            if !matches!(outcomes[idx], Outcome::Passed | Outcome::Failed) || !in_window(finished) {
                continue;
            }
            let duration = i.duration().unwrap_or(0);
            let phase = match i.kind.as_str() {
                "queue" => "queue",
                "admit" | "provision" => "provisioning",
                "setup" => "setup",
                "verify" | "run" => "gate_verify",
                "review" => "review",
                "land" => "landing",
                "coding" => {
                    // Provisioning, setup and queueing inside a coding interval are not coding time.
                    let cover = exclusions.get_or_insert_with(|| {
                        TimeUnion::new(
                            members
                                .iter()
                                .map(|&m| &intervals[m])
                                .filter(|o| {
                                    matches!(
                                        o.kind.as_str(),
                                        "queue" | "admit" | "provision" | "setup"
                                    )
                                })
                                .map(|o| (o.started, o.finished.unwrap_or(o.observed)))
                                .collect(),
                        )
                    });
                    let net = cover.uncovered(i.started, finished);
                    coding_net.insert(idx, net);
                    by_phase.entry("coding").or_default().push(net);
                    continue;
                }
                _ => continue,
            };
            by_phase.entry(phase).or_default().push(duration);
        }
    }

    // Rework: coding after the first attempt of a retried delivery.
    // Intake to landing: first observed start to the passing land.
    let mut rework = Vec::new();
    let mut intake_to_landing = Vec::new();
    let mut landed_at: Vec<i64> = Vec::new();
    for members in deliveries.values() {
        let first_attempt = members.iter().map(|&m| intervals[m].attempt).min();
        let later: i64 = members
            .iter()
            .filter(|&&m| Some(intervals[m].attempt) != first_attempt)
            .filter_map(|m| coding_net.get(m))
            .sum();
        if later > 0 {
            rework.push(later);
        }
        let land = members
            .iter()
            .filter(|&&m| intervals[m].kind == "land" && outcomes[m] == Outcome::Passed)
            .filter_map(|&m| intervals[m].finished)
            .min();
        if let Some(land) = land {
            landed_at.push(land);
            if in_window(land) {
                let intake = members.iter().map(|&m| intervals[m].started).min();
                if let Some(intake) = intake {
                    intake_to_landing.push(land.saturating_sub(intake).max(0));
                }
            }
        }
    }
    let mut latency_rows = vec![latency("intake_to_landing", intake_to_landing)];
    for phase in [
        "queue",
        "provisioning",
        "setup",
        "coding",
        "gate_verify",
        "review",
    ] {
        latency_rows.push(latency(phase, by_phase.remove(phase).unwrap_or_default()));
    }
    latency_rows.push(latency("rework", rework));
    latency_rows.push(latency(
        "landing",
        by_phase.remove("landing").unwrap_or_default(),
    ));

    // Throughput per window slice.
    let bucket_ns = (window_ns / BUCKETS).max(1);
    let mut throughput: Vec<ThroughputBucket> = (0..BUCKETS)
        .map(|b| ThroughputBucket {
            start_ms: (from + b * bucket_ns) / 1_000_000,
            attempts: 0,
            landed: 0,
        })
        .collect();
    let slot = |at: i64| ((at - from) / bucket_ns).clamp(0, BUCKETS - 1) as usize;
    for members in attempts.values() {
        // A missing heartbeat implies loss, but gives no completion timestamp.
        if members.iter().any(|&m| intervals[m].finished.is_none()) {
            continue;
        }
        let end = members.iter().filter_map(|&m| intervals[m].finished).max();
        if let Some(end) = end.filter(|e| in_window(*e)) {
            throughput[slot(end)].attempts += 1;
        }
    }
    for at in landed_at.iter().copied().filter(|at| in_window(*at)) {
        throughput[slot(at)].landed += 1;
    }

    // Failure categories and lost workers.
    let mut categories: BTreeMap<String, usize> = BTreeMap::new();
    let mut lost_workers = HashSet::new();
    for (idx, i) in intervals.iter().enumerate() {
        let outcome = outcomes[idx];
        if let Some(claim) = &i.claim {
            let lost = i.lost_verifier
                || outcome == Outcome::Lost
                || [i.failure_category.as_deref(), i.end_reason.as_deref()]
                    .into_iter()
                    .flatten()
                    .any(is_worker_loss);
            if lost {
                lost_workers.insert(claim);
            }
        }
        if let Some(label) = i.failure_label(outcome) {
            *categories.entry(label).or_default() += 1;
        }
    }
    let mut failure_categories: Vec<FailureCount> = categories
        .into_iter()
        .map(|(category, count)| FailureCount {
            infra: category == "lost_heartbeat" || is_infra(&category),
            category,
            count,
        })
        .collect();
    failure_categories.sort_by(|a, b| b.count.cmp(&a.count).then(a.category.cmp(&b.category)));
    let failure_categories_total = failure_categories.len();
    failure_categories.truncate(MAX_CATEGORIES);

    // Test quality: one verdict per (repo, run, suite, case) across non-infra attempts.
    #[derive(Clone, Copy, Default)]
    struct CaseAcc {
        attempts: usize,
        any_failed: bool,
        any_passed: bool,
        any_flaky: bool,
        any_non_skipped: bool,
    }
    let mut tests_q = TestQuality::default();
    let mut cases: BTreeMap<(&str, &str, &str, &str), CaseAcc> = BTreeMap::new();
    for row in test_rows.iter().take(MAX_TEST_ROWS as usize) {
        let repo: &str = row.try_get("repo")?;
        let run_id: &str = row.try_get("run_id")?;
        let attempt: i64 = row.try_get("attempt")?;
        if attempt_outcomes.get(&(repo, run_id, attempt)) == Some(&Outcome::Infra) {
            tests_q.infra_excluded_rows += 1;
            continue;
        }
        let outcome: &str = row.try_get("outcome")?;
        let suite: &str = row.try_get("suite")?;
        let case_name: &str = row.try_get("case_name")?;
        let entry = cases.entry((repo, run_id, suite, case_name)).or_default();
        // The projection enforces one row per case and attempt.
        entry.attempts += 1;
        match outcome {
            "failed" | "error" => {
                entry.any_failed = true;
                entry.any_non_skipped = true;
            }
            "passed" => {
                entry.any_passed = true;
                entry.any_non_skipped = true;
            }
            "flaky" => {
                entry.any_flaky = true;
                entry.any_non_skipped = true;
            }
            "skipped" => {}
            _ => {
                entry.any_non_skipped = true;
            }
        }
    }
    let mut flaky_cases = Vec::new();
    for ((repo, _run, suite, case_name), acc) in cases {
        if !acc.any_non_skipped {
            continue;
        }
        tests_q.cases += 1;
        if acc.any_flaky || (acc.any_failed && acc.any_passed) {
            tests_q.flaky += 1;
            if flaky_cases.len() < MAX_FLAKY {
                flaky_cases.push(FlakyCase {
                    repo: repo.to_owned(),
                    suite: suite.to_owned(),
                    case_name: case_name.to_owned(),
                    attempts: acc.attempts,
                });
            }
        } else if acc.any_failed {
            tests_q.failed += 1;
        } else {
            tests_q.passed += 1;
        }
    }
    let flaky_cases_total = tests_q.flaky;
    tests_q.flaky_cases = flaky_cases;

    // Utilization only against an observed slot capacity, never host `/proc`.
    let (utilization, utilization_unavailable) = match capacity {
        None => (None, Some("no capacity sample observed")),
        Some(row) => {
            let slots: Option<i64> = row.try_get("slots_total")?;
            let at: i64 = row.try_get("observed_at_ns")?;
            match slots.filter(|s| *s > 0) {
                None => (None, Some("capacity sample has no slot total")),
                Some(slots_total) => {
                    let mut by_claim: HashMap<&str, Vec<(i64, i64)>> = HashMap::new();
                    for i in intervals
                        .iter()
                        .filter(|i| i.runtime == "remote" && i.kind != "queue")
                    {
                        let Some(claim) = i.claim.as_deref() else {
                            continue;
                        };
                        let start = i.started.max(from);
                        let end = i.finished.unwrap_or(i.observed).min(now_ns);
                        if end > start {
                            by_claim.entry(claim).or_default().push((start, end));
                        }
                    }
                    let busy: i64 = by_claim
                        .into_values()
                        .map(|r| TimeUnion::new(r).total)
                        .sum();
                    let pct = (busy as f64 / (slots_total as f64 * window_ns as f64) * 100.0)
                        .clamp(0.0, 100.0);
                    (
                        Some(Utilization {
                            slots_total,
                            busy_slot_ms: busy / 1_000_000,
                            utilization_pct: (pct * 10.0).round() / 10.0,
                            capacity_coverage: coverage_of(Some(at), now_ns),
                            capacity_observed_ms: at / 1_000_000,
                        }),
                        None,
                    )
                }
            }
        }
    };

    let mut models = model_quality(&intervals, &attempts, &attempt_outcomes);
    models.sort_by(|a, b| b.attempts.cmp(&a.attempts).then(a.model.cmp(&b.model)));
    let models_total = models.len();
    models.truncate(MAX_MODELS);

    let coverage = if outcomes.contains(&Outcome::Lost) {
        Coverage::Stale
    } else {
        coverage_of(observed, now_ns)
    };

    Ok(PersistedHealth {
        window_hours,
        from_ms: from / 1_000_000,
        to_ms: now_ns / 1_000_000,
        coverage,
        observed_ms: observed.map(|ns| ns / 1_000_000),
        intervals: intervals.len(),
        truncated,
        tests_truncated: test_rows.len() as i64 > MAX_TEST_ROWS,
        attempts: attempts.len(),
        unique_deliveries: deliveries.len(),
        retried_deliveries,
        retries,
        landed_deliveries: landed_at.len(),
        passed_attempts: count(Outcome::Passed),
        failed_attempts: count(Outcome::Failed),
        cancelled_attempts: count(Outcome::Cancelled),
        unknown_attempts: count(Outcome::Unknown),
        infra_lost_attempts: count(Outcome::Infra),
        open_attempts: count(Outcome::Open),
        lost_workers: lost_workers.len(),
        latency: latency_rows,
        throughput_bucket_minutes: bucket_ns / 60_000_000_000,
        throughput,
        failure_categories,
        failure_categories_total,
        tests: tests_q,
        flaky_cases_total,
        utilization,
        utilization_unavailable,
        models,
        models_total,
        observed_ci,
        worker_job_observations,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coding_excludes_nested_provisioning_and_setup() {
        let cover = TimeUnion::new(vec![(50, 150), (0, 100), (70, 80), (400, 500), (500, 600)]);
        assert_eq!(cover.uncovered(0, 1_000), 650);
        assert_eq!(cover.uncovered(75, 450), 250);
        assert_eq!(cover.uncovered(150, 400), 250);
        assert_eq!(cover.uncovered(420, 550), 0);
        assert_eq!(cover.uncovered(600, 630), 30);
        assert_eq!(TimeUnion::new(Vec::new()).uncovered(200, 300), 100);
    }

    #[test]
    fn union_counts_overlapping_worker_time_once() {
        let ranges = vec![(0, 10), (5, 20), (30, 40)];
        assert_eq!(TimeUnion::new(ranges).total, 30);
    }

    #[test]
    fn nearest_rank_percentiles_are_exact_on_known_samples() {
        let samples: Vec<i64> = (1..=20).map(|s| s * 1_000_000_000).collect();
        let stat = latency("coding", samples);
        assert_eq!(stat.p50_ms, Some(10_000));
        assert_eq!(stat.p90_ms, Some(18_000));
        assert_eq!(stat.p95_ms, Some(19_000));
        assert_eq!(stat.max_ms, Some(20_000));
        assert_eq!(latency("coding", Vec::new()).p50_ms, None);
    }

    #[test]
    fn infra_and_lost_outrank_quality_failures() {
        assert_eq!(
            attempt_outcome(&[Outcome::Failed, Outcome::Lost]),
            Outcome::Infra
        );
        assert_eq!(
            attempt_outcome(&[Outcome::Passed, Outcome::Failed]),
            Outcome::Failed
        );
        assert!(is_infra("infra_loss") && is_infra("worker_lost") && !is_infra("stage_failed"));
    }

    #[tokio::test]
    async fn repo_test_case_timings_and_suite_duration_aggregate_apples_to_apples() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("health.db");
        let (db, writer) = crate::OrderUpWriteDb::open(&db_path, 4, None)
            .await
            .unwrap();
        let read = db.read_handle();
        let pool = read.readers();
        let write_pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();

        let kid: String =
            sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id = 1")
                .fetch_one(pool)
                .await
                .unwrap();
        let now_ns: i64 = 1_800_000_000_000_000_000;
        let inside_ns = now_ns - 3_600_000_000_000;
        let expired_ns = now_ns - 30 * 86_400 * 1_000_000_000;

        // Seed 2 recent runs for `example/app` (totals: 6000ms and 8000ms -> baseline avg 7000ms),
        // plus 1 expired row and 1 unrelated repo row that must be excluded.
        for (repo, run_id, attempt, suite, case_name, outcome, dur_ms, ts) in [
            (
                "example/app",
                "r1",
                1,
                "tests/e2e.rs",
                "slow_case",
                "passed",
                5500,
                inside_ns,
            ),
            (
                "example/app",
                "r1",
                1,
                "tests/unit.rs",
                "fast_case",
                "passed",
                500,
                inside_ns,
            ),
            (
                "example/app",
                "r2",
                1,
                "tests/e2e.rs",
                "slow_case",
                "flaky",
                7500,
                inside_ns,
            ),
            (
                "example/app",
                "r2",
                1,
                "tests/unit.rs",
                "fast_case",
                "passed",
                500,
                inside_ns,
            ),
            (
                "example/app",
                "r-old",
                1,
                "tests/e2e.rs",
                "old_case",
                "passed",
                99_000,
                expired_ns,
            ),
            (
                "other/repo",
                "r3",
                1,
                "tests/e2e.rs",
                "other_case",
                "passed",
                50_000,
                inside_ns,
            ),
        ] {
            sqlx::query(
                "INSERT INTO test_case_results
                 (kitchen_id, repo, run_id, attempt, interval_id, suite, case_name, outcome, duration_ms, observed_at_ns)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            )
            .bind(&kid)
            .bind(repo)
            .bind(run_id)
            .bind(attempt)
            .bind(format!("iv-{run_id}-{case_name}"))
            .bind(suite)
            .bind(case_name)
            .bind(outcome)
            .bind(dur_ms)
            .bind(ts)
            .execute(&write_pool)
            .await
            .unwrap();
        }
        write_pool.close().await;

        let timings = repo_test_case_timings(pool, "example/app", now_ns, 14, 50)
            .await
            .unwrap();
        assert_eq!(timings.len(), 2);
        assert_eq!(timings[0].case_name, "slow_case");
        assert_eq!(timings[0].avg_duration_ms, 6500);
        assert_eq!(timings[0].max_duration_ms, 7500);
        assert_eq!(timings[0].flaky_count, 1);
        assert_eq!(timings[0].run_count, 2);

        let baseline_ms = repo_baseline_test_suite_duration_ms(pool, "example/app", now_ns, 14)
            .await
            .unwrap();
        assert_eq!(baseline_ms, Some(7000));

        assert_eq!(
            run_test_case_duration_ms(pool, "example/app", "r1", 1)
                .await
                .unwrap(),
            Some(6000)
        );
        assert_eq!(
            run_test_case_duration_ms(pool, "example/app", "missing", 1)
                .await
                .unwrap(),
            None
        );

        drop(db);
        drop(writer);
    }
}
