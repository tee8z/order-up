//! Durable record of the GitHub Actions jobs the Land Queue already polls (LAB-255).
//!
//! This is a read-only side channel: it turns one `commit_checks` report into
//! `observer = 'gate'` events (observed CI, not work this kitchen dispatched).
//! It never decides anything, never touches `land_queue` or
//! `verification_receipts`, and every failure is logged and dropped, so a
//! recording problem cannot fail or stall a landing.
//!
//! The caller owns the fetch and hands the report in, so one waiting poll makes
//! one `commit_checks` request whether or not a named gate also reads it.
//!
//! Known limitation: `CommitChecksReport::actions_runs` is keyed by job name, so
//! two jobs with the same name in different workflows are already collapsed
//! upstream and this records one of them. Rekeying that map belongs with the
//! gate path that shares it, not here.

use std::time::Duration;

use order_up_adapters::github::{ActionsCheckRun, CommitChecksReport};
use order_up_db::controller_events::{ObservedGateBatch, ObservedGateJob};
use order_up_db::OrderUpWriteDb;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// Upper bound on the extra read and the write together.
const RECORD_TIMEOUT: Duration = Duration::from_secs(20);
/// A pathological check list must not grow one poll's write unboundedly.
const MAX_JOBS: usize = 128;

/// What one recording attempt did, for the caller to log and for tests to
/// assert on. Recording is best-effort by design, so this is the only place a
/// dropped record becomes visible.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Recorded {
    /// Jobs written.
    pub jobs: usize,
    /// Jobs dropped because `MAX_JOBS` was reached. Silent truncation would
    /// make an undercount indistinguishable from a quiet CI.
    pub truncated: usize,
    /// Runs skipped for a reason that is normal (no check run id yet, or a
    /// stale head), counted so a persistent skip is visible.
    pub skipped: usize,
}

fn parse_ns(raw: Option<&str>) -> Option<i64> {
    let at = OffsetDateTime::parse(raw?, &Rfc3339).ok()?;
    i64::try_from(at.unix_timestamp_nanos())
        .ok()
        .filter(|n| *n > 0)
}

fn job(name: &str, run: &ActionsCheckRun, required: &[String]) -> Option<ObservedGateJob> {
    let is_required = required.iter().any(|r| r == name);
    let sanitized = order_up_core::expediter::sanitize_display_text(name);
    let display_name = if sanitized.is_empty() {
        "check".to_owned()
    } else {
        sanitized
    };
    Some(ObservedGateJob {
        check_run_id: run.check_run_id?,
        workflow_run_id: run.workflow_run_id,
        run_attempt: run.run_attempt,
        name: display_name,
        status: run.status.clone(),
        conclusion: run.conclusion.clone(),
        started_at_ns: parse_ns(run.started_at.as_deref()),
        completed_at_ns: parse_ns(run.completed_at.as_deref()),
        required: is_required,
    })
}

/// Convert a report into the batch to record. Only runs of the exact `head`
/// that carry a check run id are recorded.
pub(crate) fn batch_from_report(
    repo: &str,
    pr_number: u64,
    head: &str,
    report: &CommitChecksReport,
    required: &[String],
) -> (ObservedGateBatch, Recorded) {
    let considered: Vec<_> = report
        .actions_runs
        .iter()
        .filter(|(_, run)| run.head_sha == head)
        .collect();
    let skipped = considered.len()
        - considered
            .iter()
            .filter(|(_, r)| r.check_run_id.is_some())
            .count();
    let jobs: Vec<_> = considered
        .iter()
        .filter_map(|(name, run)| job(name, run, required))
        .collect();
    let truncated = jobs.len().saturating_sub(MAX_JOBS);
    let stats = Recorded {
        jobs: jobs.len().min(MAX_JOBS),
        truncated,
        skipped: skipped + report.actions_runs.len() - considered.len(),
    };
    (
        ObservedGateBatch {
            repo: repo.to_owned(),
            pr_number: Some(pr_number),
            head_sha: head.to_owned(),
            jobs: jobs.into_iter().take(MAX_JOBS).collect(),
        },
        stats,
    )
}

/// Record the Actions jobs in `report`. Never fails: a recording problem must
/// not fail or stall a landing, so every error is logged and dropped here.
///
/// Logged at `warn`, not `debug`: dropping a record is not routine, and the
/// only cost of a landing that proceeds on a failed write is a gap in the
/// timing history, which nothing else will report.
pub(crate) async fn record_waiting_pr(
    db: &OrderUpWriteDb,
    repo: &str,
    pr_number: u64,
    head: &str,
    report: &CommitChecksReport,
    required: &[String],
) -> Recorded {
    let (batch, stats) = batch_from_report(repo, pr_number, head, report, required);
    if stats.truncated > 0 {
        tracing::warn!(
            repo,
            pr = pr_number,
            truncated = stats.truncated,
            max = MAX_JOBS,
            "order-up observed CI: job list truncated, timing is an undercount"
        );
    }
    if stats.skipped > 0 {
        tracing::debug!(
            repo,
            pr = pr_number,
            skipped = stats.skipped,
            "order-up observed CI: runs without a check run id or off this head"
        );
    }
    if batch.jobs.is_empty() {
        return stats;
    }
    match tokio::time::timeout(RECORD_TIMEOUT, db.record_observed_gate_jobs(batch)).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(
            repo,
            pr = pr_number,
            error = %error,
            "order-up observed CI: recording failed, timing history has a gap"
        ),
        Err(_) => tracing::warn!(
            repo,
            pr = pr_number,
            timeout_s = RECORD_TIMEOUT.as_secs(),
            "order-up observed CI: recording timed out, timing history has a gap"
        ),
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn run(head: &str, check_run_id: Option<u64>) -> ActionsCheckRun {
        ActionsCheckRun {
            head_sha: head.to_owned(),
            status: "in_progress".to_owned(),
            conclusion: None,
            check_run_id,
            workflow_run_id: Some(7),
            run_attempt: Some(1),
            started_at: Some("2026-12-16T00:00:00Z".to_owned()),
            completed_at: None,
        }
    }

    fn report(runs: Vec<(&str, ActionsCheckRun)>) -> CommitChecksReport {
        CommitChecksReport {
            actions_runs: runs
                .into_iter()
                .map(|(name, run)| (name.to_owned(), run))
                .collect::<BTreeMap<_, _>>(),
            ..Default::default()
        }
    }

    #[test]
    fn only_runs_on_this_exact_head_are_recorded() {
        // A report can carry runs for a stale revision. Recording those would
        // attribute another commit's timing to this one, and the Land Queue
        // only ever reasons about the exact head it verified.
        let head = "a".repeat(40);
        let other = "b".repeat(40);
        let (batch, stats) = batch_from_report(
            "o/r",
            1,
            &head,
            &report(vec![
                ("mine", run(&head, Some(1))),
                ("theirs", run(&other, Some(2))),
            ]),
            &[],
        );
        assert_eq!(
            batch
                .jobs
                .iter()
                .map(|j| j.check_run_id)
                .collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(stats.jobs, 1);
        assert_eq!(stats.skipped, 1, "the off-head run is counted, not hidden");
    }

    #[test]
    fn a_run_without_a_check_run_id_is_skipped_and_counted() {
        // GitHub reports a queued job before it has an id. It cannot be keyed
        // idempotently, so it waits for the next poll rather than being written
        // under a guessed identity.
        let head = "a".repeat(40);
        let (batch, stats) = batch_from_report(
            "o/r",
            1,
            &head,
            &report(vec![("pending", run(&head, None))]),
            &[],
        );
        assert!(batch.jobs.is_empty());
        assert_eq!(
            stats,
            Recorded {
                jobs: 0,
                truncated: 0,
                skipped: 1
            }
        );
    }

    #[test]
    fn a_pathological_job_list_is_truncated_and_says_so() {
        // The bound keeps one poll's write finite; reporting the overflow keeps
        // the resulting undercount from reading as a quiet CI.
        let head = "a".repeat(40);
        let runs: Vec<_> = (0..MAX_JOBS + 5)
            .map(|i| (format!("job-{i:04}"), run(&head, Some(i as u64 + 1))))
            .collect();
        let (batch, stats) = batch_from_report(
            "o/r",
            1,
            &head,
            &report(runs.iter().map(|(n, r)| (n.as_str(), r.clone())).collect()),
            &[],
        );
        assert_eq!(batch.jobs.len(), MAX_JOBS);
        assert_eq!(stats.jobs, MAX_JOBS);
        assert_eq!(stats.truncated, 5);
    }

    #[test]
    fn required_checks_are_marked_so_observed_and_gating_jobs_stay_apart() {
        let head = "a".repeat(40);
        let (batch, _) = batch_from_report(
            "o/r",
            1,
            &head,
            &report(vec![
                ("gate", run(&head, Some(1))),
                ("extra", run(&head, Some(2))),
            ]),
            &["gate".to_owned()],
        );
        let marked: Vec<_> = batch
            .jobs
            .iter()
            .map(|j| (j.name.clone(), j.required))
            .collect();
        assert_eq!(
            marked,
            vec![("extra".to_owned(), false), ("gate".to_owned(), true)]
        );
    }

    #[test]
    fn observed_ci_sanitizes_protocol_relative_userinfo_after_matching_required_raw_name() {
        let head = "a".repeat(40);
        let raw_name = "deploy //alice:example@ci.example/job";
        let (batch, stats) = batch_from_report(
            "o/r",
            1,
            &head,
            &report(vec![(raw_name, run(&head, Some(77)))]),
            &[raw_name.to_owned()],
        );
        assert_eq!(stats.jobs, 1);
        assert_eq!(batch.jobs.len(), 1);
        assert!(
            batch.jobs[0].required,
            "required-job membership must match exact raw name before display sanitization"
        );
        assert!(
            batch.jobs[0].name.contains("deploy")
                && batch.jobs[0].name.contains("ci.example/job")
                && !batch.jobs[0].name.contains("alice:")
                && !batch.jobs[0].name.contains("example@"),
            "protocol-relative userinfo must be sanitized in observed_ci job name: {}",
            batch.jobs[0].name
        );
    }
}
