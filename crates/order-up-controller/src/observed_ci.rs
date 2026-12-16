//! Durable record of the GitHub Actions jobs the Land Queue already polls (LAB-255).
//!
//! This is a read-only side channel: it turns one `commit_checks` report into
//! `observer = 'gate'` events (observed CI, not work this kitchen dispatched).
//! It never decides anything, never touches `land_queue` or
//! `verification_receipts`, and every failure is logged and dropped, so a
//! recording problem cannot fail or stall a landing.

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

fn parse_ns(raw: Option<&str>) -> Option<i64> {
    let at = OffsetDateTime::parse(raw?, &Rfc3339).ok()?;
    i64::try_from(at.unix_timestamp_nanos())
        .ok()
        .filter(|n| *n > 0)
}

fn job(name: &str, run: &ActionsCheckRun, required: &[String]) -> Option<ObservedGateJob> {
    Some(ObservedGateJob {
        check_run_id: run.check_run_id?,
        workflow_run_id: run.workflow_run_id,
        run_attempt: run.run_attempt,
        name: name.to_owned(),
        status: run.status.clone(),
        conclusion: run.conclusion.clone(),
        started_at_ns: parse_ns(run.started_at.as_deref()),
        completed_at_ns: parse_ns(run.completed_at.as_deref()),
        required: required.iter().any(|r| r == name),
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
) -> ObservedGateBatch {
    ObservedGateBatch {
        repo: repo.to_owned(),
        pr_number: Some(pr_number),
        head_sha: head.to_owned(),
        jobs: report
            .actions_runs
            .iter()
            .filter(|(_, run)| run.head_sha == head)
            .filter_map(|(name, run)| job(name, run, required))
            .take(MAX_JOBS)
            .collect(),
    }
}

/// Fetch and record the current Actions jobs for `head`. Never fails.
pub(crate) async fn record_waiting_pr(
    db: &OrderUpWriteDb,
    github: &dyn order_up_adapters::github::GitHub,
    repo: &str,
    pr_number: u64,
    head: &str,
    required: &[String],
) {
    let work = async {
        let report = github
            .commit_checks(repo, head)
            .await
            .map_err(|e| e.to_string())?;
        let batch = batch_from_report(repo, pr_number, head, &report, required);
        if batch.jobs.is_empty() {
            return Ok(());
        }
        db.record_observed_gate_jobs(batch)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    match tokio::time::timeout(RECORD_TIMEOUT, work).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::debug!(
            repo,
            pr = pr_number,
            error,
            "order-up observed CI: recording skipped"
        ),
        Err(_) => tracing::debug!(
            repo,
            pr = pr_number,
            "order-up observed CI: recording timed out"
        ),
    }
}
