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
    RecordWorkLessonRequest, UpsertDeliveryPrRequest, UpsertPrCiObservationRequest,
    UpsertPrOwnerFeedbackRequest,
};

use crate::controller::KeyedAsyncLocks;
use crate::pipeline::clip_lesson_summary;

/// Verify that a `pr_open` run has no pending/unresolved branch-update intent (failing closed
/// on any DB or decoding error) and that its `(stage, attempt, head, published_head)` still
/// matches the snapshot observed by `watch_open_prs`.
async fn pr_watch_run_is_unblocked(
    db: &OrderUpWriteDb,
    run_id: &str,
    attempt: i64,
    expected_head: Option<&str>,
    expected_published_head: Option<&str>,
) -> bool {
    match db.pending_pr_branch_update(run_id, attempt).await {
        Ok(Some(_)) => return false,
        Err(err) => {
            tracing::warn!(
                run_id,
                attempt,
                %err,
                "failing closed in watch_open_prs: unreadable pending PR branch-update state"
            );
            return false;
        }
        Ok(None) => {}
    }
    match db.read_handle().run_by_id(run_id).await {
        Ok(Some(fresh)) => {
            fresh.stage == "pr_open"
                && fresh.attempt == attempt
                && fresh.head.as_deref() == expected_head
                && fresh.published_head.as_deref() == expected_published_head
        }
        Ok(None) => false,
        Err(err) => {
            tracing::warn!(
                run_id,
                attempt,
                %err,
                "failing closed in watch_open_prs: unable to re-verify run state"
            );
            false
        }
    }
}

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
    watch_open_prs_with_locks(db, github, tracker, registry, owner, now, None).await
}

/// Same as [`watch_open_prs`], optionally acquiring the controller's per-PR lock
/// to serialize open-PR tracking with `update_branch` RPCs and delayed reconciliation.
pub(crate) async fn watch_open_prs_with_locks(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    tracker: &dyn Tracker,
    registry: &ProjectRegistry,
    owner: &str,
    now: OffsetDateTime,
    pr_locks: Option<&KeyedAsyncLocks<(String, u64)>>,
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
        let parsed_pr_ref = PrRef::parse_github_pr(url);
        let _pr_guard = match (pr_locks, parsed_pr_ref.as_ref()) {
            (Some(locks), Some(pr_ref)) => Some(
                locks
                    .lock((
                        pr_ref.repo().path().as_str().to_ascii_lowercase(),
                        pr_ref.number(),
                    ))
                    .await,
            ),
            _ => None,
        };
        if !pr_watch_run_is_unblocked(
            db,
            &run.id,
            run.attempt,
            run.head.as_deref(),
            run.published_head.as_deref(),
        )
        .await
        {
            continue;
        }
        let Ok(pr) = github.view_pr(url).await else {
            continue;
        };
        if !pr_watch_run_is_unblocked(
            db,
            &run.id,
            run.attempt,
            run.head.as_deref(),
            run.published_head.as_deref(),
        )
        .await
        {
            continue;
        }

        if pr.state == PullRequestState::Open {
            let tracked_head = run
                .published_head
                .as_deref()
                .or(run.head.as_deref())
                .unwrap_or_default();
            if tracked_head.len() != 40 {
                continue;
            }
            let Some(pr_ref) = parsed_pr_ref else {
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
                let mut current_published_head = run.published_head.clone();
                if observed_head != tracked_head {
                    // PR was cleanly rebased (or updated); atomically advance published_head
                    // only when no pending/unresolved branch-update intent exists and the run
                    // snapshot is still current.
                    match db
                        .advance_pr_watch_published_head(
                            run.id.clone(),
                            run.attempt,
                            run.head.clone(),
                            current_published_head.clone(),
                            observed_head.to_owned(),
                        )
                        .await
                    {
                        Ok(true) => {
                            current_published_head = Some(observed_head.to_owned());
                        }
                        Ok(false) => continue,
                        Err(err) => {
                            tracing::warn!(
                                run_id = %run.id,
                                attempt = run.attempt,
                                %err,
                                "failing closed in watch_open_prs: failed to advance published_head"
                            );
                            continue;
                        }
                    }
                }
                let tracked_head = observed_head;
                if let Ok(feedback) = github
                    .owner_reviews(&profile.repository, number, tracked_head, owner)
                    .await
                {
                    if !pr_watch_run_is_unblocked(
                        db,
                        &run.id,
                        run.attempt,
                        run.head.as_deref(),
                        current_published_head.as_deref(),
                    )
                    .await
                    {
                        continue;
                    }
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
                    if !pr_watch_run_is_unblocked(
                        db,
                        &run.id,
                        run.attempt,
                        run.head.as_deref(),
                        current_published_head.as_deref(),
                    )
                    .await
                    {
                        continue;
                    }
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
    let mut parsed = Vec::with_capacity(jobs.len());
    for job in jobs {
        let completed_at = match job.completed_at.as_deref() {
            None => None,
            Some(raw) => match order_up_adapters::github::parse_rfc3339_utc(raw) {
                Ok(ts) => Some(ts),
                Err(_) => {
                    // Cannot prove chronological order across an invalid completion timestamp:
                    // keep the latest failing job active rather than falsely clearing it.
                    return jobs
                        .iter()
                        .filter(|j| j.conclusion.as_deref() == Some("FAILURE"))
                        .max_by_key(|j| {
                            (
                                j.workflow_run_id.unwrap_or(0),
                                j.run_attempt.unwrap_or(0),
                                j.database_id,
                            )
                        })
                        .map(|j| j.database_id);
                }
            },
        };
        parsed.push((job, completed_at));
    }
    // Order primarily by parsed UTC completion instant and workflow run identity so a
    // newer workflow's attempt 1 outranks an older workflow's attempt 2 on the
    // same commit, while attempts within the same workflow compare by run_attempt.
    let (latest, _) = parsed.into_iter().max_by_key(|(j, ts)| {
        (
            *ts,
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
    fn latest_active_failure_id_orders_by_utc_instant_across_subseconds_and_offsets() {
        // Attempt 1 failed at .000Z (canonicalized without fraction), attempt 2 succeeded at .1Z:
        // UTC instant ordering must treat .1Z as newer than whole-second Z -> recovered.
        let recovered_same_second = vec![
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
                Some("2026-12-29T10:00:00.1Z"),
            ),
        ];
        assert_eq!(latest_active_failure_id(&recovered_same_second), None);

        // Reverse outcome within the same second: .000Z success followed by .1Z failure -> active.
        let later_failure_same_second = vec![
            job(
                10,
                1,
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-29T10:00:00Z"),
            ),
            job(
                20,
                2,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:00:00.1Z"),
            ),
        ];
        assert_eq!(
            latest_active_failure_id(&later_failure_same_second),
            Some(20)
        );

        // Later failure at .1Z must outrank earlier success at .000Z even if attempt is lower.
        let earlier_success_same_second = vec![
            job(
                10,
                1,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T10:00:00.1Z"),
            ),
            job(
                20,
                2,
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-29T10:00:00Z"),
            ),
        ];
        assert_eq!(
            latest_active_failure_id(&earlier_success_same_second),
            Some(10)
        );

        // Equivalent UTC instants across offset representations tie-break by workflow/attempt/id.
        let offset_tie_newer_workflow = vec![
            job_in_workflow(
                999,
                1000,
                2,
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-29T12:00:00.100+02:00"),
            ),
            job_in_workflow(
                100,
                2000,
                1,
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-29T10:00:00.1Z"),
            ),
        ];
        assert_eq!(latest_active_failure_id(&offset_tie_newer_workflow), None);

        // Malformed completion timestamp fails closed by retaining the failure.
        let malformed_ts = vec![
            job(10, 1, "COMPLETED", Some("FAILURE"), Some("not-a-timestamp")),
            job(
                20,
                2,
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-29T10:05:00Z"),
            ),
        ];
        assert_eq!(latest_active_failure_id(&malformed_ts), Some(10));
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
        use order_up_db::{InsertRunRequest, RecordRoundRequest, UpdateRunFieldsRequest};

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

    mod branch_update_gating_tests {
        use super::*;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc, Mutex,
        };

        use async_trait::async_trait;
        use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec};
        use order_up_adapters::error::{AdapterError, AdapterResult};
        use order_up_adapters::github::{
            BranchPrMatch, CiFailureReason, CreateDraftPrRequest, FlakyTestMatch, GhCliClient,
            LandingPrInfo, OpenOrderUpPr, OwnerReviewSummary, PrLifecycleReceipt, PrMergeMethod,
            PullRequestView, RequiredCiReport,
        };
        use order_up_adapters::tracker::NoopTracker;
        use order_up_db::{
            controller_store::pending_pr_branch_update_key, InsertRunRequest,
            PendingPrBranchUpdate, PendingPrBranchUpdateStatus, RecordPrBranchUpdatedRequest,
            UpdateRunFieldsRequest,
        };
        use tempfile::TempDir;
        use tokio_util::sync::CancellationToken;

        const PR_URL: &str = "https://github.com/acme/demo/pull/42";
        const REPO: &str = "acme/demo";
        const TARGET_ID: &str = "demo";

        async fn close_writer(writer: sole_writer::Writer) {
            let shutdown = CancellationToken::new();
            shutdown.cancel();
            writer.run(shutdown).await.unwrap();
        }

        type RaceHook = Arc<
            dyn Fn(
                    &OrderUpWriteDb,
                )
                    -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
                + Send
                + Sync,
        >;

        struct ScriptedWatchGitHub {
            observed_head: Mutex<String>,
            view_calls: AtomicUsize,
            owner_review_calls: AtomicUsize,
            ci_calls: AtomicUsize,
            db: Option<OrderUpWriteDb>,
            on_view_pr: Mutex<Option<RaceHook>>,
            on_owner_reviews: Mutex<Option<RaceHook>>,
        }

        impl ScriptedWatchGitHub {
            fn new(observed_head: &str) -> Self {
                Self {
                    observed_head: Mutex::new(observed_head.to_owned()),
                    view_calls: AtomicUsize::new(0),
                    owner_review_calls: AtomicUsize::new(0),
                    ci_calls: AtomicUsize::new(0),
                    db: None,
                    on_view_pr: Mutex::new(None),
                    on_owner_reviews: Mutex::new(None),
                }
            }

            fn with_db(mut self, db: OrderUpWriteDb) -> Self {
                self.db = Some(db);
                self
            }

            fn set_observed_head(&self, head: &str) {
                *self.observed_head.lock().unwrap() = head.to_owned();
            }

            fn set_on_view_pr(&self, hook: Option<RaceHook>) {
                *self.on_view_pr.lock().unwrap() = hook;
            }

            fn set_on_owner_reviews(&self, hook: Option<RaceHook>) {
                *self.on_owner_reviews.lock().unwrap() = hook;
            }
        }

        #[async_trait]
        impl GitHub for ScriptedWatchGitHub {
            async fn view_pr(&self, url: &str) -> AdapterResult<PullRequestView> {
                self.view_calls.fetch_add(1, Ordering::SeqCst);
                let hook = self.on_view_pr.lock().unwrap().take();
                if let (Some(hook), Some(db)) = (hook, self.db.as_ref()) {
                    hook(db).await;
                }
                Ok(PullRequestView {
                    url: url.to_owned(),
                    state: PullRequestState::Open,
                    head_ref_oid: self.observed_head.lock().unwrap().clone(),
                    created_at: None,
                    merged_at: None,
                    closed_at: None,
                })
            }

            async fn owner_reviews(
                &self,
                _repository: &str,
                _number: u64,
                _head: &str,
                _owner: &str,
            ) -> AdapterResult<OwnerReviewSummary> {
                self.owner_review_calls.fetch_add(1, Ordering::SeqCst);
                let hook = self.on_owner_reviews.lock().unwrap().take();
                if let (Some(hook), Some(db)) = (hook, self.db.as_ref()) {
                    hook(db).await;
                }
                Ok(OwnerReviewSummary {
                    reviews: vec![OwnerReview {
                        id: 1,
                        state: "CHANGES_REQUESTED".to_owned(),
                        body: "Please adjust the guard".to_owned(),
                        submitted_at: "2026-12-30T21:00:00Z".to_owned(),
                        comments: Vec::new(),
                    }],
                    approved_at: None,
                    ignored_non_owner: 0,
                })
            }

            async fn required_ci_checks(
                &self,
                _repository: &str,
                _number: u64,
                _head: &str,
            ) -> AdapterResult<RequiredCiReport> {
                self.ci_calls.fetch_add(1, Ordering::SeqCst);
                let mut groups = BTreeMap::new();
                let failed = job(
                    501,
                    1,
                    "COMPLETED",
                    Some("FAILURE"),
                    Some("2026-12-30T21:00:00Z"),
                );
                groups.insert("cargo-test".to_owned(), vec![failed.clone()]);
                Ok(RequiredCiReport {
                    single_job_failures: vec![failed],
                    groups,
                })
            }

            async fn fetch_pr_lifecycle(
                &self,
                _repository: &str,
                _number: u64,
                _observed_at: OffsetDateTime,
            ) -> AdapterResult<PrLifecycleReceipt> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn find_branch_pr(
                &self,
                _repository: &str,
                _base_ref: &str,
                _branch: &str,
                _head: &str,
            ) -> AdapterResult<Option<BranchPrMatch>> {
                Ok(None)
            }

            async fn list_open_order_up_prs(
                &self,
                _repository: &str,
            ) -> AdapterResult<Vec<OpenOrderUpPr>> {
                Ok(Vec::new())
            }

            async fn create_draft_pr(&self, _req: &CreateDraftPrRequest) -> AdapterResult<String> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn set_commit_status(
                &self,
                _repository: &str,
                _head: &str,
                _state: &str,
                _context: &str,
                _description: &str,
            ) -> AdapterResult<()> {
                Ok(())
            }

            async fn diagnose_ci_failure(
                &self,
                _repository: &str,
                _head: &str,
                _check: &CheckRunSummary,
            ) -> AdapterResult<Option<CiFailureReason>> {
                Ok(None)
            }

            async fn investigate_flaky_rerun(
                &self,
                _repository: &str,
                _head: &str,
                _check: &CheckRunSummary,
            ) -> AdapterResult<Vec<FlakyTestMatch>> {
                Ok(Vec::new())
            }

            async fn inspect_pr_for_landing(
                &self,
                _repository: &str,
                _number: u64,
            ) -> AdapterResult<LandingPrInfo> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn merge_pr(
                &self,
                _repository: &str,
                _number: u64,
                _expected_head_sha: &str,
                _method: PrMergeMethod,
                _commit_body: Option<&str>,
            ) -> AdapterResult<()> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn open_pr_for_head_branch(
                &self,
                _repository: &str,
                _branch: &str,
            ) -> AdapterResult<Option<u64>> {
                Ok(None)
            }

            async fn mark_pr_ready(
                &self,
                _repository: &str,
                _number: u64,
                _expected_head_sha: &str,
            ) -> AdapterResult<()> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn update_pr_body(
                &self,
                _repository: &str,
                _number: u64,
                _body: &str,
            ) -> AdapterResult<()> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn comment_pr(
                &self,
                _repository: &str,
                _number: u64,
                _body: &str,
            ) -> AdapterResult<()> {
                Err(AdapterError::refused(None, "unexpected"))
            }
        }

        fn test_registry() -> ProjectRegistry {
            ProjectRegistry::from_toml_str(
                "version = 2\n[targets.demo]\nname = \"Demo\"\nproject = \"DEMO\"\nrepository = \"acme/demo\"\nbranch = \"main\"\ndeployment = \"Open a PR for review.\"\n",
            )
            .unwrap()
        }

        fn sample_intent(
            run_id: &str,
            previous_head: &str,
            expected_base_oid: &str,
            status: PendingPrBranchUpdateStatus,
        ) -> PendingPrBranchUpdate {
            PendingPrBranchUpdate {
                run_id: run_id.to_owned(),
                attempt: 1,
                target_id: TARGET_ID.to_owned(),
                profile_hash: "profile-hash".to_owned(),
                repository: REPO.to_owned(),
                pr_url: PR_URL.to_owned(),
                pr_number: 42,
                branch: "order-up/feat".to_owned(),
                base_branch: "main".to_owned(),
                previous_head: previous_head.to_owned(),
                expected_base_oid: expected_base_oid.to_owned(),
                expected_is_draft: true,
                actor_owner: "tee8z".to_owned(),
                server_id: "srv-1".to_owned(),
                conversation_agent_id: "agent-1".to_owned(),
                submission_id: "sub-1".to_owned(),
                status,
                observed_head: None,
                reason: None,
            }
        }

        async fn seed_open_pr_run(db: &OrderUpWriteDb, run_id: &str, head: &str, base: &str) {
            static NEXT_ISSUE: std::sync::atomic::AtomicI64 =
                std::sync::atomic::AtomicI64::new(500);
            let issue_id = NEXT_ISSUE.fetch_add(1, Ordering::SeqCst);
            db.insert_run(InsertRunRequest {
                run_id: Some(run_id.to_owned()),
                issue_id,
                identifier: format!("DEMO-{issue_id}"),
                title: "Test PR".to_owned(),
                instructions: "Test instructions".to_owned(),
                fingerprint: format!("fp-{run_id}"),
                target_id: TARGET_ID.to_owned(),
                profile_hash: "profile-hash".to_owned(),
                stage_id: String::new(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "pr_open".to_owned(),
                initial_summary: "Open PR".to_owned(),
            })
            .await
            .unwrap();
            db.update_run_fields(UpdateRunFieldsRequest {
                run_id: run_id.to_owned(),
                head: Some(head.to_owned()),
                tree: Some("t".repeat(40)),
                base: Some(base.to_owned()),
                pr_url: Some(PR_URL.to_owned()),
                published_head: Some(head.to_owned()),
                published_branch: Some("order-up/feat".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        }

        async fn count_feedback_and_ci(db: &OrderUpWriteDb, run_id: &str) -> (usize, usize) {
            let inputs = db
                .read_handle()
                .collect_expediter_inputs(&test_registry())
                .await
                .unwrap();
            let entry = inputs.run_inputs.iter().find(|r| r.run_id == run_id);
            let fb = usize::from(entry.is_some_and(|r| r.has_unhandled_owner_changes));
            let ci = entry.map_or(0, |r| r.failing_ci_checks.len());
            (fb, ci)
        }

        #[tokio::test]
        async fn watch_open_prs_fails_closed_on_pending_branch_update_read_error() {
            let tmp = TempDir::new().unwrap();
            let (db, writer) = OrderUpWriteDb::open(&tmp.path().join("db.sqlite"), 16, None)
                .await
                .unwrap();
            let head_old = "1".repeat(40);
            let head_unverified = "9".repeat(40);
            let base = "0".repeat(40);
            seed_open_pr_run(&db, "run-read-err", &head_old, &base).await;

            // Corrupt the persisted pending_pr_branch_update setting so reading it returns Err.
            db.set_setting(
                pending_pr_branch_update_key("run-read-err", 1),
                json!({ "corrupted": true }),
            )
            .await
            .unwrap();

            let gh = ScriptedWatchGitHub::new(&head_unverified);
            let out = watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                OffsetDateTime::now_utc(),
            )
            .await
            .unwrap();

            assert!(
                out.owner_changes.is_empty(),
                "read error must not emit owner_changes on unverified head"
            );
            let run = db
                .read_handle()
                .run_by_id("run-read-err")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                run.published_head.as_deref(),
                Some(head_old.as_str()),
                "read error must not advance published_head to unverified head"
            );
            assert_eq!(count_feedback_and_ci(&db, "run-read-err").await, (0, 0));
            assert_eq!(gh.owner_review_calls.load(Ordering::SeqCst), 0);
            assert_eq!(gh.ci_calls.load(Ordering::SeqCst), 0);

            close_writer(writer).await;
        }

        #[tokio::test]
        async fn watch_open_prs_blocks_side_effects_while_pending_or_unresolved_then_resumes() {
            let tmp = TempDir::new().unwrap();
            let (db, writer) = OrderUpWriteDb::open(&tmp.path().join("db.sqlite"), 16, None)
                .await
                .unwrap();
            let head_old = "1".repeat(40);
            let head_unverified = "7".repeat(40);
            let head_confirmed = "2".repeat(40);
            let base = "0".repeat(40);
            seed_open_pr_run(&db, "run-pending", &head_old, &base).await;

            // 1. Pending intent blocks tracking, owner feedback, owner_changes, and CI.
            db.create_pending_pr_branch_update(sample_intent(
                "run-pending",
                &head_old,
                &base,
                PendingPrBranchUpdateStatus::Pending,
            ))
            .await
            .unwrap();
            let gh = ScriptedWatchGitHub::new(&head_unverified);
            let out = watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                OffsetDateTime::now_utc(),
            )
            .await
            .unwrap();
            assert!(out.owner_changes.is_empty());
            assert_eq!(
                db.read_handle()
                    .run_by_id("run-pending")
                    .await
                    .unwrap()
                    .unwrap()
                    .published_head
                    .as_deref(),
                Some(head_old.as_str())
            );
            assert_eq!(count_feedback_and_ci(&db, "run-pending").await, (0, 0));
            assert_eq!(gh.owner_review_calls.load(Ordering::SeqCst), 0);
            assert_eq!(gh.ci_calls.load(Ordering::SeqCst), 0);

            // 2. Unresolved unrelated-head intent also blocks all side effects.
            db.set_setting(
                pending_pr_branch_update_key("run-pending", 1),
                serde_json::to_value(sample_intent(
                    "run-pending",
                    &head_old,
                    &base,
                    PendingPrBranchUpdateStatus::UnresolvedUnrelatedHead,
                ))
                .unwrap(),
            )
            .await
            .unwrap();
            let out = watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                OffsetDateTime::now_utc(),
            )
            .await
            .unwrap();
            assert!(out.owner_changes.is_empty());
            assert_eq!(
                db.read_handle()
                    .run_by_id("run-pending")
                    .await
                    .unwrap()
                    .unwrap()
                    .published_head
                    .as_deref(),
                Some(head_old.as_str())
            );
            assert_eq!(count_feedback_and_ci(&db, "run-pending").await, (0, 0));

            // 3. Once confirmed and intent cleared, normal tracking resumes on confirmed head.
            let run = db
                .read_handle()
                .run_by_id("run-pending")
                .await
                .unwrap()
                .unwrap();
            db.record_pr_branch_updated(RecordPrBranchUpdatedRequest {
                expected: run,
                previous_head: head_old.clone(),
                new_head: head_confirmed.clone(),
                new_base: Some(base.clone()),
                pr_url: PR_URL.to_owned(),
                pr_number: 42,
                branch: "order-up/feat".to_owned(),
                base_branch: "main".to_owned(),
                is_draft: true,
                actor_owner: "tee8z".to_owned(),
                server_id: "srv-1".to_owned(),
                conversation_agent_id: "agent-1".to_owned(),
                submission_id: "sub-1".to_owned(),
            })
            .await
            .unwrap();
            gh.set_observed_head(&head_confirmed);
            let out = watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                OffsetDateTime::now_utc(),
            )
            .await
            .unwrap();
            assert_eq!(out.owner_changes.len(), 1);
            assert_eq!(out.owner_changes[0].tracked_head, head_confirmed);
            assert_eq!(count_feedback_and_ci(&db, "run-pending").await, (1, 1));

            close_writer(writer).await;
        }

        #[tokio::test]
        async fn watch_open_prs_protects_against_stale_reads_racing_intent_or_reconciliation() {
            let tmp = TempDir::new().unwrap();
            let (db, writer) = OrderUpWriteDb::open(&tmp.path().join("db.sqlite"), 16, None)
                .await
                .unwrap();
            let head_old = "1".repeat(40);
            let head_unverified = "8".repeat(40);
            let head_confirmed = "3".repeat(40);
            let base = "0".repeat(40);

            // Case A: intent is created while view_pr is in flight.
            seed_open_pr_run(&db, "run-race-create", &head_old, &base).await;
            let gh = ScriptedWatchGitHub::new(&head_unverified).with_db(db.clone());
            let intent_a = sample_intent(
                "run-race-create",
                &head_old,
                &base,
                PendingPrBranchUpdateStatus::Pending,
            );
            gh.set_on_view_pr(Some(Arc::new(move |db| {
                let db = db.clone();
                let intent = intent_a.clone();
                Box::pin(async move {
                    db.create_pending_pr_branch_update(intent).await.unwrap();
                })
            })));
            let out = watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                OffsetDateTime::now_utc(),
            )
            .await
            .unwrap();
            assert!(out.owner_changes.is_empty());
            assert_eq!(
                db.read_handle()
                    .run_by_id("run-race-create")
                    .await
                    .unwrap()
                    .unwrap()
                    .published_head
                    .as_deref(),
                Some(head_old.as_str())
            );
            assert_eq!(count_feedback_and_ci(&db, "run-race-create").await, (0, 0));

            // Case B: reconciliation confirms head_old -> head_confirmed while view_pr returns stale head_old.
            let run_b = db
                .read_handle()
                .run_by_id("run-race-create")
                .await
                .unwrap()
                .unwrap();
            db.clear_pending_pr_branch_update("run-race-create".to_owned(), 1)
                .await
                .unwrap();
            gh.set_observed_head(&head_old);
            let head_old_b = head_old.clone();
            let head_confirmed_b = head_confirmed.clone();
            let base_b = base.clone();
            gh.set_on_view_pr(Some(Arc::new(move |db| {
                let db = db.clone();
                let run = run_b.clone();
                let head_old = head_old_b.clone();
                let head_confirmed = head_confirmed_b.clone();
                let base = base_b.clone();
                Box::pin(async move {
                    db.record_pr_branch_updated(RecordPrBranchUpdatedRequest {
                        expected: run,
                        previous_head: head_old,
                        new_head: head_confirmed,
                        new_base: Some(base),
                        pr_url: PR_URL.to_owned(),
                        pr_number: 42,
                        branch: "order-up/feat".to_owned(),
                        base_branch: "main".to_owned(),
                        is_draft: true,
                        actor_owner: "tee8z".to_owned(),
                        server_id: "srv-1".to_owned(),
                        conversation_agent_id: "agent-1".to_owned(),
                        submission_id: "sub-race-b".to_owned(),
                    })
                    .await
                    .unwrap();
                })
            })));
            let out = watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                OffsetDateTime::now_utc(),
            )
            .await
            .unwrap();
            assert!(
                out.owner_changes.is_empty(),
                "stale view_pr racing reconciliation must not emit owner_changes"
            );
            assert_eq!(
                db.read_handle()
                    .run_by_id("run-race-create")
                    .await
                    .unwrap()
                    .unwrap()
                    .published_head
                    .as_deref(),
                Some(head_confirmed.as_str()),
                "stale view_pr must not clobber reconciled published_head"
            );
            assert_eq!(count_feedback_and_ci(&db, "run-race-create").await, (0, 0));

            // Case C: intent is created while owner_reviews is in flight.
            gh.set_observed_head(&head_confirmed);
            let intent_c = sample_intent(
                "run-race-create",
                &head_confirmed,
                &base,
                PendingPrBranchUpdateStatus::Pending,
            );
            gh.set_on_owner_reviews(Some(Arc::new(move |db| {
                let db = db.clone();
                let intent = intent_c.clone();
                Box::pin(async move {
                    db.create_pending_pr_branch_update(intent).await.unwrap();
                })
            })));
            let out = watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                OffsetDateTime::now_utc(),
            )
            .await
            .unwrap();
            assert!(
                out.owner_changes.is_empty(),
                "intent created during owner_reviews must suppress owner_changes"
            );
            assert_eq!(count_feedback_and_ci(&db, "run-race-create").await, (0, 0));

            close_writer(writer).await;
        }

        struct ScriptedGhPages {
            pages: Mutex<std::collections::VecDeque<String>>,
        }

        impl ScriptedGhPages {
            fn new() -> Self {
                Self {
                    pages: Mutex::new(std::collections::VecDeque::new()),
                }
            }

            fn push_pages(&self, payloads: impl IntoIterator<Item = Value>) {
                let mut q = self.pages.lock().unwrap();
                q.clear();
                for p in payloads {
                    q.push_back(p.to_string());
                }
            }
        }

        #[async_trait]
        impl CommandRunner for ScriptedGhPages {
            async fn run(&self, _spec: CommandSpec) -> AdapterResult<CommandOutput> {
                let next =
                    self.pages.lock().unwrap().pop_front().ok_or_else(|| {
                        AdapterError::malformed("unexpected extra gh page request")
                    })?;
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: next.into_bytes(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(
                &self,
                spec: CommandSpec,
                _max_bytes: usize,
            ) -> AdapterResult<CommandOutput> {
                self.run(spec).await
            }
        }

        struct CiWatchGitHub {
            head: String,
            cli: GhCliClient,
        }

        #[async_trait]
        impl GitHub for CiWatchGitHub {
            async fn view_pr(&self, url: &str) -> AdapterResult<PullRequestView> {
                Ok(PullRequestView {
                    url: url.to_owned(),
                    state: PullRequestState::Open,
                    head_ref_oid: self.head.clone(),
                    created_at: None,
                    merged_at: None,
                    closed_at: None,
                })
            }

            async fn owner_reviews(
                &self,
                _repository: &str,
                _number: u64,
                _head: &str,
                _owner: &str,
            ) -> AdapterResult<OwnerReviewSummary> {
                Ok(OwnerReviewSummary::default())
            }

            async fn required_ci_checks(
                &self,
                repository: &str,
                number: u64,
                head: &str,
            ) -> AdapterResult<RequiredCiReport> {
                self.cli.required_ci_checks(repository, number, head).await
            }

            async fn fetch_pr_lifecycle(
                &self,
                _repository: &str,
                _number: u64,
                _observed_at: OffsetDateTime,
            ) -> AdapterResult<PrLifecycleReceipt> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn find_branch_pr(
                &self,
                _repository: &str,
                _base_ref: &str,
                _branch: &str,
                _head: &str,
            ) -> AdapterResult<Option<BranchPrMatch>> {
                Ok(None)
            }

            async fn list_open_order_up_prs(
                &self,
                _repository: &str,
            ) -> AdapterResult<Vec<OpenOrderUpPr>> {
                Ok(Vec::new())
            }

            async fn create_draft_pr(&self, _req: &CreateDraftPrRequest) -> AdapterResult<String> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn set_commit_status(
                &self,
                _repository: &str,
                _head: &str,
                _state: &str,
                _context: &str,
                _description: &str,
            ) -> AdapterResult<()> {
                Ok(())
            }

            async fn diagnose_ci_failure(
                &self,
                _repository: &str,
                _head: &str,
                _check: &CheckRunSummary,
            ) -> AdapterResult<Option<CiFailureReason>> {
                Ok(None)
            }

            async fn investigate_flaky_rerun(
                &self,
                _repository: &str,
                _head: &str,
                _check: &CheckRunSummary,
            ) -> AdapterResult<Vec<FlakyTestMatch>> {
                Ok(Vec::new())
            }

            async fn inspect_pr_for_landing(
                &self,
                _repository: &str,
                _number: u64,
            ) -> AdapterResult<LandingPrInfo> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn merge_pr(
                &self,
                _repository: &str,
                _number: u64,
                _expected_head_sha: &str,
                _method: PrMergeMethod,
                _commit_body: Option<&str>,
            ) -> AdapterResult<()> {
                Err(AdapterError::refused(None, "unexpected"))
            }

            async fn open_pr_for_head_branch(
                &self,
                _repository: &str,
                _branch: &str,
            ) -> AdapterResult<Option<u64>> {
                Ok(None)
            }

            async fn update_pr_base(
                &self,
                _repository: &str,
                _number: u64,
                _base: &str,
            ) -> AdapterResult<()> {
                Ok(())
            }

            async fn mark_pr_ready(
                &self,
                _repository: &str,
                _number: u64,
                _expected_head_sha: &str,
            ) -> AdapterResult<()> {
                Ok(())
            }

            async fn update_pr_body(
                &self,
                _repository: &str,
                _number: u64,
                _body: &str,
            ) -> AdapterResult<()> {
                Ok(())
            }

            async fn comment_pr(
                &self,
                _repository: &str,
                _number: u64,
                _body: &str,
            ) -> AdapterResult<()> {
                Ok(())
            }
        }

        #[tokio::test]
        async fn watch_open_prs_skips_ci_persistence_on_bad_page2_and_persists_valid_report() {
            let tmp = TempDir::new().unwrap();
            let (db, writer) = OrderUpWriteDb::open(&tmp.path().join("watch-ci.sqlite"), 16, None)
                .await
                .unwrap();
            let head = "a".repeat(40);
            let other_head = "b".repeat(40);
            let base = "c".repeat(40);
            seed_open_pr_run(&db, "run-watch-ci", &head, &base).await;

            let runner = Arc::new(ScriptedGhPages::new());
            let gh = CiWatchGitHub {
                head: head.clone(),
                cli: GhCliClient::new(runner.clone()),
            };
            let fail_node = json!({
                "__typename": "CheckRun",
                "databaseId": 500,
                "name": "cargo-test",
                "status": "COMPLETED",
                "conclusion": "FAILURE",
                "completedAt": "2026-12-30T21:00:00Z",
                "detailsUrl": "https://github.com/acme/demo/actions/runs/77/job/500",
                "isRequired": true,
                "checkSuite": {
                    "app": { "databaseId": 15368 },
                    "workflowRun": { "databaseId": 77, "runAttempt": 1 }
                }
            });
            let optional_fail = json!({
                "__typename": "CheckRun",
                "databaseId": 502,
                "name": "optional-lint",
                "status": "COMPLETED",
                "conclusion": "FAILURE",
                "completedAt": "2026-12-30T21:00:00Z",
                "detailsUrl": "https://github.com/acme/demo/actions/runs/77/job/502",
                "isRequired": false,
                "checkSuite": {
                    "app": { "databaseId": 15368 },
                    "workflowRun": { "databaseId": 77, "runAttempt": 1 }
                }
            });
            let pass_rerun = json!({
                "__typename": "CheckRun",
                "databaseId": 501,
                "name": "cargo-test",
                "status": "COMPLETED",
                "conclusion": "SUCCESS",
                "completedAt": "2026-12-30T21:05:00Z",
                "detailsUrl": "https://github.com/acme/demo/actions/runs/77/job/501",
                "isRequired": true,
                "checkSuite": {
                    "app": { "databaseId": 15368 },
                    "workflowRun": { "databaseId": 77, "runAttempt": 2 }
                }
            });
            let make_page = |repo_slug: &str,
                             pr_num: u64,
                             pr_head: &str,
                             has_next: bool,
                             cursor: Option<&str>,
                             nodes: Vec<Value>| {
                json!({
                    "data": {
                        "repository": {
                            "nameWithOwner": repo_slug,
                            "pullRequest": {
                                "number": pr_num,
                                "state": "OPEN",
                                "headRefOid": pr_head,
                                "commits": {
                                    "nodes": [{
                                        "commit": {
                                            "oid": pr_head,
                                            "statusCheckRollup": {
                                                "contexts": {
                                                    "pageInfo": {
                                                        "hasNextPage": has_next,
                                                        "endCursor": cursor
                                                    },
                                                    "nodes": nodes
                                                }
                                            }
                                        }
                                    }]
                                }
                            }
                        }
                    }
                })
            };
            let t0 = OffsetDateTime::from_unix_timestamp(1_798_664_500).unwrap();

            // Tick 1: valid page 1 followed by wrong-repository page 2 -> adapter error ->
            // watch_open_prs must persist ZERO CI observation rows.
            runner.push_pages([
                make_page(REPO, 42, &head, true, Some("c1"), vec![fail_node.clone()]),
                make_page("other/demo", 42, &head, false, None, vec![]),
            ]);
            watch_open_prs(&db, &gh, &NoopTracker, &test_registry(), "tee8z", t0)
                .await
                .unwrap();
            let inputs = db
                .read_handle()
                .collect_expediter_inputs(&test_registry())
                .await
                .unwrap();
            let entry = inputs
                .run_inputs
                .iter()
                .find(|r| r.run_id == "run-watch-ci")
                .unwrap();
            assert!(entry.failing_ci_checks.is_empty());
            assert_eq!(entry.ci_failed_since_unix, None);
            assert!(!entry.ci_observation_invalid);

            // Tick 2: clean single-failure report + optional failure -> only required failure persisted.
            runner.push_pages([make_page(
                REPO,
                42,
                &head,
                false,
                None,
                vec![fail_node.clone(), optional_fail.clone()],
            )]);
            watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                t0 + time::Duration::seconds(60),
            )
            .await
            .unwrap();
            let inputs = db
                .read_handle()
                .collect_expediter_inputs(&test_registry())
                .await
                .unwrap();
            let entry = inputs
                .run_inputs
                .iter()
                .find(|r| r.run_id == "run-watch-ci")
                .unwrap();
            assert_eq!(entry.failing_ci_checks, vec!["cargo-test".to_owned()]);
            assert!(entry.ci_failed_since_unix.is_some());
            assert!(!entry.ci_observation_invalid);

            // Tick 3: page 2 head drift -> adapter conflict error -> existing CI observation
            // is preserved untouched (never overwritten with empty `{}`).
            runner.push_pages([
                make_page(REPO, 42, &head, true, Some("c1"), vec![fail_node.clone()]),
                make_page(REPO, 42, &other_head, false, None, vec![]),
            ]);
            watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                t0 + time::Duration::seconds(120),
            )
            .await
            .unwrap();
            let inputs = db
                .read_handle()
                .collect_expediter_inputs(&test_registry())
                .await
                .unwrap();
            let entry = inputs
                .run_inputs
                .iter()
                .find(|r| r.run_id == "run-watch-ci")
                .unwrap();
            assert_eq!(entry.failing_ci_checks, vec!["cargo-test".to_owned()]);
            assert!(!entry.ci_observation_invalid);

            // Tick 4: failure followed by successful rerun -> active failure cleared cleanly.
            runner.push_pages([
                make_page(
                    REPO,
                    42,
                    &head,
                    true,
                    Some("c1"),
                    vec![fail_node, optional_fail],
                ),
                make_page(REPO, 42, &head, false, None, vec![pass_rerun]),
            ]);
            watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                t0 + time::Duration::seconds(180),
            )
            .await
            .unwrap();
            let inputs = db
                .read_handle()
                .collect_expediter_inputs(&test_registry())
                .await
                .unwrap();
            let entry = inputs
                .run_inputs
                .iter()
                .find(|r| r.run_id == "run-watch-ci")
                .unwrap();
            assert!(entry.failing_ci_checks.is_empty());
            assert!(!entry.ci_observation_invalid);

            // Tick 5: same-second fractional recovery (.000Z failure -> .100Z success) must
            // persist recovered state despite canonical "Z" > "." lexical order.
            let same_sec_fail = json!({
                "__typename": "CheckRun",
                "databaseId": 600,
                "name": "cargo-test",
                "status": "COMPLETED",
                "conclusion": "FAILURE",
                "completedAt": "2026-12-30T21:10:00.000Z",
                "detailsUrl": "https://github.com/acme/demo/actions/runs/78/job/600",
                "isRequired": true,
                "checkSuite": {
                    "app": { "databaseId": 15368 },
                    "workflowRun": { "databaseId": 78, "runAttempt": 1 }
                }
            });
            let same_sec_pass = json!({
                "__typename": "CheckRun",
                "databaseId": 601,
                "name": "cargo-test",
                "status": "COMPLETED",
                "conclusion": "SUCCESS",
                "completedAt": "2026-12-30T21:10:00.100Z",
                "detailsUrl": "https://github.com/acme/demo/actions/runs/78/job/601",
                "isRequired": true,
                "checkSuite": {
                    "app": { "databaseId": 15368 },
                    "workflowRun": { "databaseId": 78, "runAttempt": 2 }
                }
            });
            runner.push_pages([make_page(
                REPO,
                42,
                &head,
                false,
                None,
                vec![same_sec_fail, same_sec_pass],
            )]);
            watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                t0 + time::Duration::seconds(240),
            )
            .await
            .unwrap();
            let inputs = db
                .read_handle()
                .collect_expediter_inputs(&test_registry())
                .await
                .unwrap();
            let entry = inputs
                .run_inputs
                .iter()
                .find(|r| r.run_id == "run-watch-ci")
                .unwrap();
            assert!(entry.failing_ci_checks.is_empty());
            assert!(!entry.ci_observation_invalid);

            // Tick 6: reverse same-second order (.000Z success -> .100Z failure) must persist
            // active failure rather than falsely marking recovered.
            let same_sec_pass_first = json!({
                "__typename": "CheckRun",
                "databaseId": 610,
                "name": "cargo-test",
                "status": "COMPLETED",
                "conclusion": "SUCCESS",
                "completedAt": "2026-12-30T21:11:00.000Z",
                "detailsUrl": "https://github.com/acme/demo/actions/runs/79/job/610",
                "isRequired": true,
                "checkSuite": {
                    "app": { "databaseId": 15368 },
                    "workflowRun": { "databaseId": 79, "runAttempt": 2 }
                }
            });
            let same_sec_fail_later = json!({
                "__typename": "CheckRun",
                "databaseId": 611,
                "name": "cargo-test",
                "status": "COMPLETED",
                "conclusion": "FAILURE",
                "completedAt": "2026-12-30T21:11:00.100Z",
                "detailsUrl": "https://github.com/acme/demo/actions/runs/79/job/611",
                "isRequired": true,
                "checkSuite": {
                    "app": { "databaseId": 15368 },
                    "workflowRun": { "databaseId": 79, "runAttempt": 3 }
                }
            });
            runner.push_pages([make_page(
                REPO,
                42,
                &head,
                false,
                None,
                vec![same_sec_pass_first, same_sec_fail_later],
            )]);
            watch_open_prs(
                &db,
                &gh,
                &NoopTracker,
                &test_registry(),
                "tee8z",
                t0 + time::Duration::seconds(300),
            )
            .await
            .unwrap();
            let inputs = db
                .read_handle()
                .collect_expediter_inputs(&test_registry())
                .await
                .unwrap();
            let entry = inputs
                .run_inputs
                .iter()
                .find(|r| r.run_id == "run-watch-ci")
                .unwrap();
            assert_eq!(entry.failing_ci_checks, vec!["cargo-test".to_owned()]);
            assert!(!entry.ci_observation_invalid);

            close_writer(writer).await;
        }
    }
}
