//! Open PR lifecycle observer, CI diagnostics, owner feedback refresher, and
//! late abandoned-publication watcher (`pipeline.py::watch_open_prs` &
//! `watch_abandoned_publication`).

use std::collections::BTreeMap;

use anyhow::Result;
use serde_json::{json, Value};
use time::OffsetDateTime;

use order_up_adapters::github::{
    detect_successful_rerun, CheckRunSummary, GitHub, OwnerReview, PullRequestState,
};
use order_up_adapters::tracker::{CreateIssueRequest, Tracker};
use order_up_core::config::ProjectRegistry;
use order_up_core::forge::PrRef;
use order_up_core::format_utc_seconds;
use order_up_db::{
    OrderUpWriteDb, PrFlakeCheckRequest, RecordTerminalPrRequest, RecordTestOutcomeRequest,
    RecordWorkLessonRequest, UpdateRunFieldsRequest, UpsertDeliveryPrRequest,
    UpsertPrCiObservationRequest, UpsertPrOwnerFeedbackRequest,
};

use crate::pipeline::clip_lesson_summary;

/// Owner `CHANGES_REQUESTED` feedback observed on an open PR during [`watch_open_prs`].
#[derive(Debug, Clone)]
pub struct OwnerChangesObserved {
    pub run_id: String,
    pub identifier: String,
    pub target_id: String,
    pub pr_number: u64,
    pub pr_url: String,
    pub tracked_head: String,
    pub title: String,
    pub reviews: Vec<OwnerReview>,
}

/// Outcome of one [`watch_open_prs`] pass.
#[derive(Debug, Default)]
pub struct PrWatchOutcome {
    pub settled: usize,
    pub owner_changes: Vec<OwnerChangesObserved>,
}

/// Inspect all runs currently in `pr_open`: settle merged/closed PRs atomically,
/// refresh owner reviews + required CI diagnostics, record flaky test reruns, and
/// return owner `CHANGES_REQUESTED` observations for bounded `pr-revise` advancement.
pub async fn watch_open_prs(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    tracker: &dyn Tracker,
    registry: &ProjectRegistry,
    owner: &str,
    now: OffsetDateTime,
) -> Result<PrWatchOutcome> {
    let open_runs = db.runs_in_stages(&["pr_open"]).await?;
    let mut settled = 0usize;
    let mut owner_changes: Vec<OwnerChangesObserved> = Vec::new();
    let observed_str = format_utc_seconds(now);
    let now_unix = now.unix_timestamp() as f64;
    let mut cached_projects: Option<BTreeMap<String, i64>> = None;

    for run in open_runs {
        let Some(ref url) = run.pr_url else {
            continue;
        };
        let Ok(pr) = github.view_pr(url).await else {
            continue;
        };

        if pr.state == PullRequestState::Open {
            let tracked_head = run
                .published_head
                .as_deref()
                .or(run.head.as_deref())
                .unwrap_or_default();
            if tracked_head.len() != 40 {
                continue;
            }
            let Some(pr_ref) = PrRef::parse_github_pr(url) else {
                continue;
            };
            let Some(profile) = registry.targets.get(&run.target_id) else {
                continue;
            };
            if !profile
                .repository
                .eq_ignore_ascii_case(pr_ref.repo().path().as_str())
            {
                continue;
            }
            let number = pr_ref.number();

            if pr.head_ref_oid.len() == 40 {
                let observed_head = pr.head_ref_oid.as_str();
                let has_pending_branch_update = db
                    .pending_pr_branch_update(&run.id, run.attempt)
                    .await
                    .ok()
                    .flatten()
                    .is_some();
                if observed_head != tracked_head && !has_pending_branch_update {
                    // PR was cleanly rebased (or updated); keep tracking its live tip instead
                    // of going blind on CI diagnostics, owner feedback, and flake detection.
                    let _ = db
                        .update_run_fields(UpdateRunFieldsRequest {
                            run_id: run.id.clone(),
                            published_head: Some(observed_head.to_owned()),
                            ..Default::default()
                        })
                        .await;
                }
                let tracked_head = observed_head;
                if let Ok(feedback) = github
                    .owner_reviews(&profile.repository, number, tracked_head, owner)
                    .await
                {
                    let reviews_json = serde_json::to_string(&feedback.reviews)?;
                    let _ = db
                        .upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
                            run_id: run.id.clone(),
                            attempt: run.attempt,
                            head: tracked_head.to_owned(),
                            pr_url: url.clone(),
                            owner: owner.to_owned(),
                            observed: observed_str.clone(),
                            reviews_json,
                        })
                        .await;

                    let mut pr_lessons = Vec::new();
                    for review in &feedback.reviews {
                        let explicitness = if review.state.eq_ignore_ascii_case("CHANGES_REQUESTED")
                        {
                            "instructed"
                        } else {
                            "stated"
                        };
                        let created_at = (!review.submitted_at.trim().is_empty()).then(|| {
                            OffsetDateTime::parse(
                                review.submitted_at.trim(),
                                &time::format_description::well_known::Rfc3339,
                            )
                            .map(format_utc_seconds)
                            .unwrap_or_else(|_| review.submitted_at.trim().to_owned())
                        });
                        let review_body = clip_lesson_summary(&review.body, 800);
                        if !review_body.is_empty() {
                            pr_lessons.push(RecordWorkLessonRequest {
                                id: Some(format!(
                                    "pr-review:{}:{}:{}",
                                    run.id, run.attempt, review.id
                                )),
                                target_id: run.target_id.clone(),
                                run_id: Some(run.id.clone()),
                                attempt: Some(run.attempt),
                                issue_ref: (!run.identifier.is_empty())
                                    .then(|| run.identifier.clone()),
                                pr_url: Some(url.clone()),
                                source_kind: "pr_comment".to_owned(),
                                explicitness: explicitness.to_owned(),
                                scope: "repo".to_owned(),
                                rule_ref: None,
                                repeat_violation: false,
                                deterministic_check_candidate: false,
                                summary: format!("PR review ({}): {review_body}", review.state),
                                area: None,
                                file_path: None,
                                created_at: created_at.clone(),
                            });
                        }
                        for comment in &review.comments {
                            let body = clip_lesson_summary(&comment.body, 800);
                            if body.is_empty() {
                                continue;
                            }
                            let (scope, area) = crate::area_brief::lesson_scope_for_file(
                                comment.path.as_deref().unwrap_or_default(),
                                &profile.areas,
                            );
                            pr_lessons.push(RecordWorkLessonRequest {
                                id: Some(format!(
                                    "pr-comment:{}:{}:{}",
                                    run.id, run.attempt, comment.id
                                )),
                                target_id: run.target_id.clone(),
                                run_id: Some(run.id.clone()),
                                attempt: Some(run.attempt),
                                issue_ref: (!run.identifier.is_empty())
                                    .then(|| run.identifier.clone()),
                                pr_url: Some(url.clone()),
                                source_kind: "pr_comment".to_owned(),
                                explicitness: explicitness.to_owned(),
                                scope: scope.to_owned(),
                                area,
                                rule_ref: None,
                                repeat_violation: false,
                                deterministic_check_candidate: false,
                                summary: body,
                                file_path: comment.path.clone(),
                                created_at: created_at.clone(),
                            });
                        }
                    }
                    if !pr_lessons.is_empty() {
                        if let Err(err) = db.record_work_lessons(pr_lessons).await {
                            tracing::warn!(
                                run_id = %run.id,
                                %err,
                                "failed to record pr_comment work lessons"
                            );
                        }
                    }
                    let change_requests: Vec<OwnerReview> = feedback
                        .reviews
                        .iter()
                        .filter(|r| r.state.eq_ignore_ascii_case("CHANGES_REQUESTED"))
                        .cloned()
                        .collect();
                    if !change_requests.is_empty() {
                        owner_changes.push(OwnerChangesObserved {
                            run_id: run.id.clone(),
                            identifier: run.identifier.clone(),
                            target_id: run.target_id.clone(),
                            pr_number: number,
                            pr_url: url.clone(),
                            tracked_head: tracked_head.to_owned(),
                            title: run.title.clone(),
                            reviews: change_requests,
                        });
                    }
                }

                if let Ok(ci_report) = github
                    .required_ci_checks(&profile.repository, number, tracked_head)
                    .await
                {
                    let mut checks: BTreeMap<String, Value> = BTreeMap::new();
                    for check in &ci_report.single_job_failures {
                        let reason = github
                            .diagnose_ci_failure(&profile.repository, tracked_head, check)
                            .await
                            .ok()
                            .flatten();
                        let name_clipped = scrub_and_clip_check_name(&check.name);
                        checks.insert(
                            check.database_id.to_string(),
                            json!({
                                "completed": check.completed_at,
                                "name": name_clipped,
                                "url": check.details_url,
                                "reason": reason.map(|r| r.as_str()),
                                "retry_after": if reason.is_some() { 0.0 } else { now.unix_timestamp() as f64 + 900.0 },
                                "active_failure": true,
                            }),
                        );
                    }
                    // Retain failed checks also when a rerun already exists (for review-escape
                    // attribution), but mark `active_failure` true only when the group's latest
                    // check run is still a completed FAILURE with no in-flight rerun.
                    for jobs in ci_report.groups.values() {
                        let active_failure_id = latest_active_failure_id(jobs);
                        for check in jobs.iter().filter(|c| {
                            c.status == "COMPLETED" && c.conclusion.as_deref() == Some("FAILURE")
                        }) {
                            let is_active = active_failure_id == Some(check.database_id);
                            let safe_name = scrub_and_clip_check_name(&check.name);
                            checks
                                .entry(check.database_id.to_string())
                                .and_modify(|existing| {
                                    if let Some(obj) = existing.as_object_mut() {
                                        obj.insert("active_failure".to_owned(), json!(is_active));
                                    }
                                })
                                .or_insert_with(|| {
                                    json!({
                                        "completed": check.completed_at,
                                        "name": safe_name,
                                        "url": check.details_url,
                                        "active_failure": is_active,
                                    })
                                });
                        }
                    }
                    let checks_json = serde_json::to_string(&checks)?;
                    let _ = db
                        .upsert_pr_ci_observation(UpsertPrCiObservationRequest {
                            run_id: run.id.clone(),
                            attempt: run.attempt,
                            head: tracked_head.to_owned(),
                            pr_url: url.clone(),
                            observed: observed_str.clone(),
                            checks_json,
                        })
                        .await;

                    // Detect tests that failed on attempt N-1 and passed on rerun N.
                    for jobs in ci_report.groups.values() {
                        let Some(passed) = detect_successful_rerun(jobs) else {
                            continue;
                        };
                        let check_id = passed.database_id as i64;
                        let job_attempt = passed.run_attempt.unwrap_or(0) as i64;
                        if let Ok(Some(retry_after)) = db
                            .pr_flake_check_retry_after(
                                &run.id,
                                run.attempt,
                                tracked_head,
                                check_id,
                                job_attempt,
                            )
                            .await
                        {
                            if retry_after == 0.0 || now_unix < retry_after {
                                continue;
                            }
                        }

                        match github
                            .investigate_flaky_rerun(&profile.repository, tracked_head, passed)
                            .await
                        {
                            Err(_) => {
                                let _ = db
                                    .upsert_pr_flake_check(PrFlakeCheckRequest {
                                        run_id: run.id.clone(),
                                        attempt: run.attempt,
                                        head: tracked_head.to_owned(),
                                        check_id,
                                        job_attempt,
                                        retry_after: now_unix + 900.0,
                                    })
                                    .await;
                            }
                            Ok(matches) => {
                                let _ = db
                                    .upsert_pr_flake_check(PrFlakeCheckRequest {
                                        run_id: run.id.clone(),
                                        attempt: run.attempt,
                                        head: tracked_head.to_owned(),
                                        check_id,
                                        job_attempt,
                                        retry_after: 0.0,
                                    })
                                    .await;
                                if matches.is_empty() {
                                    continue;
                                }

                                let outcomes: Vec<RecordTestOutcomeRequest> = matches
                                    .iter()
                                    .map(|m| RecordTestOutcomeRequest {
                                        repository: profile.repository.clone(),
                                        test_name: m.test.clone(),
                                        source: "github_rerun_flake".to_owned(),
                                        outcome: "flaky".to_owned(),
                                        head: Some(tracked_head.to_owned()),
                                        branch: run.published_branch.clone(),
                                        run_id: Some(run.id.clone()),
                                        detail_url: Some(m.passed_job_url.clone()),
                                        observed_at: observed_str.clone(),
                                    })
                                    .collect();
                                let _ = db.record_test_outcomes(outcomes).await;

                                for m in &matches {
                                    let source_key = format!(
                                        "order-up:flake:{}:{}",
                                        profile.repository.to_ascii_lowercase(),
                                        m.test
                                    );
                                    if let Ok(Some(existing)) =
                                        db.pr_flake_proposal(&source_key).await
                                    {
                                        if existing.issue.as_deref().is_some_and(|s| !s.is_empty())
                                            || now_unix < existing.retry_after
                                        {
                                            continue;
                                        }
                                    }

                                    let proposal_json = serde_json::to_string(&json!({
                                        "repository": profile.repository,
                                        "target_id": run.target_id,
                                        "project": profile.project,
                                        "profile_name": profile.name,
                                        "source_issue": run.identifier,
                                        "test": m.test,
                                        "head": tracked_head,
                                        "pr_url": url,
                                        "failed_job_url": m.failed_job_url,
                                        "passed_job_url": m.passed_job_url,
                                        "attempt": m.attempt,
                                    }))?;

                                    if cached_projects.is_none() {
                                        if let Ok(projects) = tracker.projects().await {
                                            let map: BTreeMap<String, i64> = projects
                                                .into_iter()
                                                .map(|p| (p.identifier.to_ascii_uppercase(), p.id))
                                                .collect();
                                            cached_projects = Some(map);
                                        }
                                    }
                                    let project_id = cached_projects.as_ref().and_then(|map| {
                                        map.get(&profile.project.to_ascii_uppercase()).copied()
                                    });

                                    let mut created_ref: Option<String> = None;
                                    let mut retry_after = now_unix + 900.0;
                                    if let Some(pid) = project_id {
                                        let req = CreateIssueRequest {
                                            project_id: pid,
                                            title: format!(
                                                "Fix flaky test `{}` ({})",
                                                m.test, profile.name
                                            ),
                                            description: format!(
                                                "Detected flaky test `{}` in `{}`.\n\n\
                                                 - Commit: `{}`\n\
                                                 - Pull request: {}\n\
                                                 - Source issue: {}\n\
                                                 - Failed attempt: {}\n\
                                                 - Passed rerun (attempt {}): {}\n",
                                                m.test,
                                                profile.repository,
                                                tracked_head,
                                                url,
                                                run.identifier,
                                                m.failed_job_url,
                                                m.attempt,
                                                m.passed_job_url,
                                            ),
                                            source: source_key.clone(),
                                            labels: vec!["kitchen-proposed".to_owned()],
                                        };
                                        if let Ok(created) = tracker.create_issue(&req).await {
                                            created_ref = Some(created.identifier);
                                            retry_after = 0.0;
                                        }
                                    }
                                    let _ = db
                                        .upsert_pr_flake_proposal(
                                            source_key,
                                            proposal_json,
                                            created_ref,
                                            retry_after,
                                        )
                                        .await;
                                }
                            }
                        }
                    }
                }
            }
            continue;
        }

        // PR reached terminal state (MERGED or CLOSED).
        let terminal_stage = match pr.state {
            PullRequestState::Merged => "merged",
            PullRequestState::Closed => "closed",
            PullRequestState::Open => unreachable!(),
        };
        let (Some(opened), Some(finished)) = (
            pr.created_at,
            if terminal_stage == "merged" {
                pr.merged_at
            } else {
                pr.closed_at
            },
        ) else {
            continue;
        };

        let delivery = PrRef::parse_github_pr(url).map(|pr_ref| UpsertDeliveryPrRequest {
            issue_ref: run.identifier.clone(),
            repository: pr_ref.repo().path().as_str().to_owned(),
            number: pr_ref.number() as i64,
            opened_at: format_utc_seconds(opened),
            merged_at: pr.merged_at.map(format_utc_seconds),
            closed_at: pr.closed_at.map(format_utc_seconds),
            url: url.clone(),
            observed_at: observed_str.clone(),
        });

        let accepted = db
            .settle_terminal_pr(
                RecordTerminalPrRequest {
                    run_id: run.id.clone(),
                    attempt: run.attempt,
                    expected_stage: run.stage.clone(),
                    expected_pr_url: run.pr_url.clone(),
                    merged_head: Some(pr.head_ref_oid.clone()),
                    terminal_stage: terminal_stage.to_owned(),
                    pr_url: url.clone(),
                    opened_at: format_utc_seconds(opened),
                    finished_at: format_utc_seconds(finished),
                },
                delivery,
            )
            .await?;

        if accepted {
            settled += 1;
        }
    }

    // Independently retry any transiently failed flake issue proposals once `retry_after` elapses.
    if let Ok(due) = db.due_pr_flake_proposals(now_unix).await {
        for row in due {
            let Ok(val) = serde_json::from_str::<Value>(&row.proposal) else {
                continue;
            };
            let (Some(repo), Some(test_name)) = (
                val.get("repository").and_then(Value::as_str),
                val.get("test").and_then(Value::as_str),
            ) else {
                continue;
            };
            let target_id = val
                .get("target_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let project_code = val
                .get("project")
                .and_then(Value::as_str)
                .or_else(|| registry.targets.get(target_id).map(|p| p.project.as_str()));
            let Some(project_code) = project_code else {
                continue;
            };
            if cached_projects.is_none() {
                if let Ok(projects) = tracker.projects().await {
                    let map: BTreeMap<String, i64> = projects
                        .into_iter()
                        .map(|p| (p.identifier.to_ascii_uppercase(), p.id))
                        .collect();
                    cached_projects = Some(map);
                }
            }
            let Some(pid) = cached_projects
                .as_ref()
                .and_then(|map| map.get(&project_code.to_ascii_uppercase()).copied())
            else {
                let _ = db
                    .upsert_pr_flake_proposal(row.source, row.proposal, None, now_unix + 900.0)
                    .await;
                continue;
            };
            let profile_name = val
                .get("profile_name")
                .and_then(Value::as_str)
                .or_else(|| registry.targets.get(target_id).map(|p| p.name.as_str()))
                .unwrap_or(repo);
            let req = CreateIssueRequest {
                project_id: pid,
                title: format!("Fix flaky test `{test_name}` ({profile_name})"),
                description: format!(
                    "Detected flaky test `{test_name}` in `{repo}`.\n\n\
                     - Commit: `{}`\n\
                     - Pull request: {}\n\
                     - Source issue: {}\n\
                     - Failed attempt: {}\n\
                     - Passed rerun (attempt {}): {}\n",
                    val.get("head").and_then(Value::as_str).unwrap_or_default(),
                    val.get("pr_url")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                    val.get("source_issue")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                    val.get("failed_job_url")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                    val.get("attempt").and_then(Value::as_u64).unwrap_or(2),
                    val.get("passed_job_url")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                ),
                source: row.source.clone(),
                labels: vec!["kitchen-proposed".to_owned()],
            };
            match tracker.create_issue(&req).await {
                Ok(created) => {
                    let _ = db
                        .upsert_pr_flake_proposal(
                            row.source,
                            row.proposal,
                            Some(created.identifier),
                            0.0,
                        )
                        .await;
                }
                Err(_) => {
                    let _ = db
                        .upsert_pr_flake_proposal(row.source, row.proposal, None, now_unix + 900.0)
                        .await;
                }
            }
        }
    }

    Ok(PrWatchOutcome {
        settled,
        owner_changes,
    })
}

/// Inspect the oldest due abandoned publication for a late-appearing PR on GitHub.
pub async fn watch_abandoned_publication(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    now_unix: f64,
) -> Result<bool> {
    let Some(claim) = db.next_due_abandoned_publication(now_unix - 60.0).await? else {
        return Ok(false);
    };
    db.mark_abandoned_checked(claim.run_id.clone(), now_unix)
        .await?;
    if let Some(found) = github
        .find_branch_pr(
            &claim.repository,
            &claim.base_ref,
            &claim.branch,
            &claim.head,
        )
        .await?
    {
        db.record_late_abandoned_pr(
            claim.run_id,
            found.url,
            found.state.as_str().to_ascii_lowercase(),
        )
        .await?;
        return Ok(true);
    }
    Ok(false)
}

/// Scrub credentials from an externally supplied GitHub CI check name before
/// clipping and persisting it into `pr_ci_observations.checks`.
fn scrub_and_clip_check_name(name: &str) -> String {
    order_up_core::land_queue::scrub_secrets(name)
        .chars()
        .take(150)
        .collect()
}

/// Returns the `database_id` of the latest check run in `jobs` iff no rerun is
/// currently in flight and the latest completed run ended in `FAILURE`.
///
/// Historical failures that were later recovered by a `SUCCESS` rerun or
/// superseded by an in-progress rerun return `None`, allowing `pr_ci_observations`
/// to keep historical records for review-escape attribution while preventing the
/// Expediter from raising stale CI revision proposals.
fn latest_active_failure_id(jobs: &[CheckRunSummary]) -> Option<u64> {
    if jobs.is_empty() || jobs.iter().any(|j| j.status != "COMPLETED") {
        return None;
    }
    // Order primarily by completion timestamp and workflow run identity so a
    // newer workflow's attempt 1 outranks an older workflow's attempt 2 on the
    // same commit, while attempts within the same workflow compare by run_attempt.
    let latest = jobs.iter().max_by_key(|j| {
        (
            j.completed_at.as_deref().unwrap_or(""),
            j.workflow_run_id.unwrap_or(0),
            j.run_attempt.unwrap_or(0),
            j.database_id,
        )
    })?;
    (latest.conclusion.as_deref() == Some("FAILURE")).then_some(latest.database_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job_in_workflow(
        database_id: u64,
        workflow_run_id: u64,
        attempt: u64,
        status: &str,
        conclusion: Option<&str>,
        completed_at: Option<&str>,
    ) -> CheckRunSummary {
        CheckRunSummary {
            database_id,
            name: "cargo-test".to_owned(),
            status: status.to_owned(),
            conclusion: conclusion.map(str::to_owned),
            completed_at: completed_at.map(str::to_owned),
            details_url: format!("https://example.invalid/{database_id}"),
            workflow_run_id: Some(workflow_run_id),
            run_attempt: Some(attempt),
        }
    }

    fn job(
        database_id: u64,
        attempt: u64,
        status: &str,
        conclusion: Option<&str>,
        completed_at: Option<&str>,
    ) -> CheckRunSummary {
        job_in_workflow(database_id, 77, attempt, status, conclusion, completed_at)
    }

    #[test]
    fn latest_active_failure_id_clears_recovered_and_in_flight_reruns() {
        // Attempt 1 failed, attempt 2 succeeded -> no active failure.
        let recovered = vec![
            job(
                10,
                1,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:00:00Z"),
            ),
            job(
                20,
                2,
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-29T10:05:00Z"),
            ),
        ];
        assert_eq!(latest_active_failure_id(&recovered), None);

        // Attempt 1 failed, attempt 2 still running -> no active failure yet.
        let in_flight = vec![
            job(
                10,
                1,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:00:00Z"),
            ),
            job(20, 2, "IN_PROGRESS", None, None),
        ];
        assert_eq!(latest_active_failure_id(&in_flight), None);

        // Attempt 1 failed, attempt 2 also failed -> attempt 2 is the active failure.
        let still_failing = vec![
            job(
                10,
                1,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:00:00Z"),
            ),
            job(
                20,
                2,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:05:00Z"),
            ),
        ];
        assert_eq!(latest_active_failure_id(&still_failing), Some(20));

        // Older workflow attempt 2 failed, newer distinct workflow attempt 1 succeeded -> recovered.
        let newer_workflow_recovered = vec![
            job_in_workflow(
                100,
                1000,
                2,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:00:00Z"),
            ),
            job_in_workflow(
                200,
                2000,
                1,
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-29T10:05:00Z"),
            ),
        ];
        assert_eq!(latest_active_failure_id(&newer_workflow_recovered), None);

        // Older workflow attempt 2 failed, newer distinct workflow attempt 1 also failed -> newer wins.
        let newer_workflow_failed = vec![
            job_in_workflow(
                100,
                1000,
                2,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:00:00Z"),
            ),
            job_in_workflow(
                200,
                2000,
                1,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:05:00Z"),
            ),
        ];
        assert_eq!(latest_active_failure_id(&newer_workflow_failed), Some(200));

        // Equal completion timestamps across distinct workflows: newer workflow_run_id
        // must outrank older workflow's higher attempt number and higher database_id.
        let equal_ts_newer_workflow = vec![
            job_in_workflow(
                999,
                1000,
                2,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:00:00Z"),
            ),
            job_in_workflow(
                100,
                2000,
                1,
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-29T10:00:00Z"),
            ),
        ];
        assert_eq!(latest_active_failure_id(&equal_ts_newer_workflow), None);
    }

    #[test]
    fn scrub_and_clip_check_name_redacts_before_clipping() {
        let raw = format!(
            "deploy API_KEY=super_secret_ci_val_99 ghp_ci_check_token_123456 {}",
            "x".repeat(200)
        );
        let clipped = scrub_and_clip_check_name(&raw);
        assert!(clipped.chars().count() <= 150);
        assert!(!clipped.contains("super_secret_ci_val_99"));
        assert!(!clipped.contains("ghp_ci_check_token_123456"));
        assert!(clipped.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn owner_review_lowercase_t_z_canonicalizes_for_sqlite_review_escapes() {
        use order_up_adapters::github::{reduce_owner_reviews, RawOwnerReview};
        use order_up_db::{InsertRunRequest, RecordRoundRequest};

        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let writer_task = tokio::spawn({
            let c = cancel.clone();
            async move { writer.run(c).await }
        });
        let head = "a".repeat(40);
        let run = db
            .insert_run(InsertRunRequest {
                run_id: Some("r-canonical-ts".to_owned()),
                issue_id: 77,
                identifier: "EX-77".to_owned(),
                title: "Canonical timestamp check".to_owned(),
                instructions: "test".to_owned(),
                fingerprint: "fp-canonical-ts".to_owned(),
                target_id: "demo".to_owned(),
                profile_hash: "ph".to_owned(),
                stage_id: String::new(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "queued".to_owned(),
                initial_summary: String::new(),
            })
            .await
            .unwrap();
        db.record_round(RecordRoundRequest {
            run_id: run.run_id.clone(),
            attempt: 1,
            round: 1,
            kind: "review".to_owned(),
            head: Some(head.clone()),
            started: "2026-12-30T11:58:00Z".to_owned(),
            finished: Some("2026-12-30T11:59:00Z".to_owned()),
            outcome: Some("pass".to_owned()),
            detail: None,
            reviewer_provider: Some("codex".to_owned()),
        })
        .await
        .unwrap();
        db.update_run_fields(UpdateRunFieldsRequest {
            run_id: run.run_id.clone(),
            stage: Some("pr_open".to_owned()),
            head: Some(head.clone()),
            pr_url: Some("https://github.com/example/demo/pull/42".to_owned()),
            published_head: Some(head.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

        // Control: raw lowercase `t`/`z` stored directly is ignored by SQLite `julianday()`.
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: run.run_id.clone(),
            attempt: 1,
            head: head.clone(),
            pr_url: "https://github.com/example/demo/pull/42".to_owned(),
            owner: "operator".to_owned(),
            observed: "2026-12-30T12:01:00+00:00".to_owned(),
            reviews_json: serde_json::json!([{
                "id": 9,
                "body": "",
                "submitted_at": "2026-12-30t12:00:00.500z",
                "state": "CHANGES_REQUESTED",
                "comments": []
            }])
            .to_string(),
        })
        .await
        .unwrap();
        let before = db.read_handle().metrics_snapshot_data().await.unwrap();
        assert_eq!(before.rounds.len(), 1);
        assert_eq!(before.rounds[0].signals, None);

        // Reduced through the adapter boundary: lowercase `t`/`z` is canonicalized to uppercase
        // UTC RFC 3339 (`2026-12-30T12:00:00.5Z`) and recognized by SQLite `review_escapes::forge`.
        let summary = reduce_owner_reviews(
            vec![RawOwnerReview {
                id: 9,
                body: None,
                submitted_at: "2026-12-30t12:00:00.500z".to_owned(),
                state: "CHANGES_REQUESTED".to_owned(),
            }],
            Vec::new(),
            0,
        )
        .unwrap();
        assert_eq!(summary.reviews.len(), 1);
        assert_eq!(summary.reviews[0].submitted_at, "2026-12-30T12:00:00.5Z");
        db.upsert_pr_owner_feedback(UpsertPrOwnerFeedbackRequest {
            run_id: run.run_id.clone(),
            attempt: 1,
            head: head.clone(),
            pr_url: "https://github.com/example/demo/pull/42".to_owned(),
            owner: "operator".to_owned(),
            observed: "2026-12-30T12:02:00+00:00".to_owned(),
            reviews_json: serde_json::to_string(&summary.reviews).unwrap(),
        })
        .await
        .unwrap();
        let after = db.read_handle().metrics_snapshot_data().await.unwrap();
        assert_eq!(after.rounds.len(), 1);
        assert_eq!(after.rounds[0].signals.as_deref(), Some("owner"));
        cancel.cancel();
        writer_task.await.unwrap().unwrap();
    }
}
