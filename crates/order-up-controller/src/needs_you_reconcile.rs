//! Close `needs_you` runs whose work shipped or was replaced elsewhere.
//!
//! A run that waits on the owner stays in `needs_you` until someone acts on
//! it. Work often lands by another path first, so the inbox fills with runs
//! that no longer need anything. This sweep checks each waiting run against
//! local and external evidence, in order of cost:
//!
//! 1. A newer implementation run for the same identifier and target holds a
//!    verified candidate, is publishing, or delivered.
//! 2. The run's pull request is merged. For a PR review run, a closed PR also
//!    counts.
//! 3. The tracker issue for the run's identifier is `done` or `cancelled`,
//!    and the tracker shows it changed after the run was created.
//!
//! A failed or uncertain lookup leaves the run in `needs_you`. Closed runs
//! use the `closed` history stage with a summary that names the evidence.

use anyhow::Result;
use order_up_adapters::github::{GitHub, PullRequestState};
use order_up_adapters::tracker::{Issue, Tracker};
use order_up_core::format_utc_seconds;
use order_up_core::model::RunRow;
use order_up_core::needs_you::{
    is_implementation_run, is_pr_review_run, is_tracker_ref, replaces_older_run, IssueResolved,
    NeedsYouResolution, PrResolved, Superseded,
};
use order_up_db::OrderUpWriteDb;
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// Seconds between production sweeps.
pub const SWEEP_INTERVAL_SECS: i64 = 600;

/// Upper bound on runs inspected per sweep. Each run costs at most one GitHub
/// call and two tracker calls.
pub const SWEEP_LIMIT: usize = 50;

/// Wall-clock budget for one sweep.
pub const SWEEP_TIMEOUT_SECS: u64 = 300;

/// Outcome of one sweep.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    pub inspected: usize,
    pub closed: usize,
    pub lookup_errors: usize,
    /// Run id to resume after on the next sweep, when the limit cut this one
    /// short. `None` starts the next sweep from the beginning.
    pub next_after: Option<String>,
}

/// Inspect up to `limit` `needs_you` runs and close each one that has
/// evidence of resolution.
///
/// Runs are visited in id order starting after `after`, wrapping around, so
/// unresolved runs cannot hold the window and starve the rest.
pub async fn sweep(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    tracker: &dyn Tracker,
    owned: &std::collections::HashSet<String>,
    limit: usize,
    after: Option<&str>,
) -> Result<SweepReport> {
    if let Some(value) = db.setting_value("execution_hold").await? {
        let hold = serde_json::from_value::<order_up_core::settings::ExecutionHoldSetting>(value);
        if !matches!(hold, Ok(setting) if !setting.enabled) {
            return Ok(SweepReport::default());
        }
    }
    let mut waiting = db.runs_in_stages(&["needs_you"]).await?;
    waiting.retain(|run| !run.is_cancelled() && !owned.contains(&run.id));
    let window = rotation_window(waiting, limit, after);

    let mut report = SweepReport {
        next_after: window.next_after,
        ..SweepReport::default()
    };
    for run in window.runs {
        report.inspected += 1;
        let (resolution, errors) = resolve(db, github, tracker, &run).await;
        report.lookup_errors += errors;
        let Some(resolution) = resolution else {
            continue;
        };
        let reason = resolution.reason();
        match db
            .close_resolved_needs_you(run.id.clone(), run.attempt, resolution)
            .await
        {
            Ok(true) => {
                report.closed += 1;
                tracing::info!(run_id = %run.id, identifier = %run.identifier, reason, "closed resolved needs_you run");
            }
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(run_id = %run.id, error = %err, "could not close resolved needs_you run");
            }
        }
    }
    Ok(report)
}

struct Window {
    runs: Vec<RunRow>,
    next_after: Option<String>,
}

/// Up to `limit` runs in id order, starting after `after` and wrapping.
fn rotation_window(mut runs: Vec<RunRow>, limit: usize, after: Option<&str>) -> Window {
    runs.sort_by(|a, b| a.id.cmp(&b.id));
    let start = after.map_or(0, |after| {
        runs.partition_point(|run| run.id.as_str() <= after)
    });
    runs.rotate_left(start);
    let truncated = runs.len() > limit;
    runs.truncate(limit);
    let next_after = truncated
        .then(|| runs.last().map(|run| run.id.clone()))
        .flatten();
    Window { runs, next_after }
}

/// Find evidence that `run` no longer needs the owner. Returns the evidence,
/// if any, and the number of lookups that failed.
async fn resolve(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    tracker: &dyn Tracker,
    run: &RunRow,
) -> (Option<NeedsYouResolution>, usize) {
    let mut errors = 0;

    match superseded_by(db, run).await {
        Ok(Some(found)) => return (Some(NeedsYouResolution::Superseded(found)), errors),
        Ok(None) => {}
        Err(err) => {
            errors += 1;
            tracing::debug!(run_id = %run.id, error = %err, "needs_you replacement lookup failed");
        }
    }

    if let Some(url) = run.pr_url.as_deref().filter(|u| !u.trim().is_empty()) {
        match github.view_pr(url).await {
            Ok(view) => {
                let resolved = match view.state {
                    PullRequestState::Merged => Some((true, view.merged_at)),
                    PullRequestState::Closed if is_pr_review_run(run.task_spec.as_deref()) => {
                        Some((false, view.closed_at))
                    }
                    PullRequestState::Closed | PullRequestState::Open => None,
                };
                if let Some((merged, at)) = resolved {
                    return (
                        Some(NeedsYouResolution::PrResolved(PrResolved {
                            pr_url: url.to_owned(),
                            merged,
                            at: at.map(format_utc_seconds),
                        })),
                        errors,
                    );
                }
            }
            Err(err) => {
                errors += 1;
                tracing::debug!(run_id = %run.id, error = %err, "needs_you PR lookup failed");
            }
        }
        // A linked PR needs its own evidence. Tracker completion cannot
        // settle an open draft, a failed lookup or an abandoned implementation.
        return (None, errors);
    }

    match issue_resolution(tracker, run).await {
        Ok(found) => (found.map(NeedsYouResolution::IssueResolved), errors),
        Err(err) => {
            tracing::debug!(run_id = %run.id, error = %err, "needs_you tracker lookup failed");
            (None, errors + 1)
        }
    }
}

/// A newer implementation run for the same identifier and target that holds a
/// verified candidate, is publishing, or delivered.
async fn superseded_by(db: &OrderUpWriteDb, run: &RunRow) -> Result<Option<Superseded>> {
    if !is_implementation_run(run.feedback_parent.as_deref(), run.task_spec.as_deref()) {
        return Ok(None);
    }
    let siblings = db.read_handle().runs_for_issue_ref(&run.identifier).await?;
    Ok(siblings
        .into_iter()
        .filter(|other| {
            other.id != run.id
                && other.target_id == run.target_id
                && other.created > run.created
                && !other.is_cancelled()
                && replaces_older_run(&other.stage)
                && is_implementation_run(
                    other.feedback_parent.as_deref(),
                    other.task_spec.as_deref(),
                )
        })
        .max_by(|a, b| a.created.cmp(&b.created))
        .map(|newer| Superseded {
            replacement_run_id: newer.id,
            replacement_identifier: newer.identifier,
            replacement_stage: newer.stage,
        }))
}

/// Tracker evidence for runs whose identifier is a real tracker reference.
///
/// Trackerless runs carry a synthetic negative `issue_id`, so the identifier is
/// resolved first when it has the `PROJECT-123` shape. Feedback runs follow up
/// on finished work and are never closed by the tracker status.
async fn issue_resolution(tracker: &dyn Tracker, run: &RunRow) -> Result<Option<IssueResolved>> {
    if run.feedback_parent.is_some() {
        return Ok(None);
    }
    let issue_id = if run.issue_id > 0 {
        run.issue_id
    } else if is_tracker_ref(&run.identifier) {
        let resolved: Value = tracker.resolve(&run.identifier).await?;
        match resolved.get("id").and_then(Value::as_i64) {
            Some(id) if id > 0 => id,
            _ => return Ok(None),
        }
    } else {
        return Ok(None);
    };
    let issue = tracker.issue(issue_id, None).await?;
    if issue.identifier != run.identifier && run.issue_id <= 0 {
        // The tracker resolved a different issue; do not trust it.
        return Ok(None);
    }
    if !changed_after_run_created(&issue, run) {
        // Either the owner started this run on an issue that was already
        // closed, or the tracker gave no usable timestamp. Leave it waiting.
        return Ok(None);
    }
    Ok(IssueResolved::from_status(&run.identifier, &issue.status))
}

/// Whether the tracker last changed the issue at or after run creation. A
/// missing or unreadable timestamp counts as no evidence.
fn changed_after_run_created(issue: &Issue, run: &RunRow) -> bool {
    let updated = issue
        .extra
        .get("updated_at")
        .and_then(Value::as_str)
        .and_then(parse_stamp);
    match (updated, parse_stamp(&run.created)) {
        (Some(updated), Some(created)) => updated >= created,
        _ => false,
    }
}

/// Parses RFC 3339, or the tracker's `YYYY-MM-DD HH:MM:SS` UTC form.
fn parse_stamp(raw: &str) -> Option<OffsetDateTime> {
    const SPACED: &[time::format_description::FormatItem<'static>] =
        time::macros::format_description!("[year]-[month]-[day] [hour]:[minute]:[second]");
    let raw = raw.trim();
    OffsetDateTime::parse(raw, &Rfc3339).ok().or_else(|| {
        time::PrimitiveDateTime::parse(raw, SPACED)
            .ok()
            .map(time::PrimitiveDateTime::assume_utc)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str) -> RunRow {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "issue_id": 1,
            "identifier": "LAB-1",
            "title": "t",
            "stage": "needs_you",
            "attempt": 1,
            "created": "2026-12-25T10:00:00+00:00",
            "updated": "2026-12-25T12:00:00+00:00",
            "head": null,
            "summary": "",
            "pr_url": null,
            "cancel": 0,
            "target_id": "demo",
            "profile_hash": "h",
            "stage_id": "",
            "feedback_parent": null,
            "order_id": null,
        }))
        .expect("run row fixture")
    }

    fn ids(window: &Window) -> Vec<&str> {
        window.runs.iter().map(|r| r.id.as_str()).collect()
    }

    #[test]
    fn rotation_window_resumes_after_the_cursor_and_wraps() {
        let runs = || vec![row("d"), row("a"), row("c"), row("b")];

        let first = rotation_window(runs(), 2, None);
        assert_eq!(ids(&first), ["a", "b"]);
        assert_eq!(first.next_after.as_deref(), Some("b"));

        let second = rotation_window(runs(), 2, first.next_after.as_deref());
        assert_eq!(ids(&second), ["c", "d"]);
        assert_eq!(second.next_after.as_deref(), Some("d"));

        let third = rotation_window(runs(), 2, second.next_after.as_deref());
        assert_eq!(ids(&third), ["a", "b"]);

        // A cursor whose run already closed still resumes in order.
        let gap = rotation_window(runs(), 3, Some("bb"));
        assert_eq!(ids(&gap), ["c", "d", "a"]);

        let all = rotation_window(runs(), 10, Some("c"));
        assert_eq!(ids(&all), ["d", "a", "b", "c"]);
        assert_eq!(all.next_after, None);
    }

    #[test]
    fn issue_status_counts_only_when_the_tracker_changed_it_after_the_run() {
        let run = row("r");
        let mut issue: Issue = serde_json::from_value(serde_json::json!({
            "id": 1, "identifier": "LAB-1", "project_id": 1, "title": "t", "status": "done",
        }))
        .unwrap();
        assert!(
            !changed_after_run_created(&issue, &run),
            "no timestamp: no evidence"
        );
        for (stamp, after) in [
            ("2026-12-25 09:00:00", false),
            ("2026-12-25T09:00:00Z", false),
            ("2026-12-25 11:00:00", true),
            ("2026-12-25T10:00:00+00:00", true),
            ("not a time", false),
        ] {
            issue.extra.insert("updated_at".into(), stamp.into());
            assert_eq!(changed_after_run_created(&issue, &run), after, "{stamp}");
        }
    }
}
