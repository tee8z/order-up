//! `needs_you` runs close automatically when their work shipped elsewhere.

use super::*;
use order_up_core::needs_you::{NeedsYouResolution, PrResolved};
use order_up_db::paseo_threads::{AnswerRunQuestionRequest, CreateRunQuestionRequest};
use order_up_db::{InsertRunRequest, UpdateRunFieldsRequest};

const PR_URL: &str = "https://github.com/example/demo/pull/7";

async fn insert_run(
    h: &TestHarness,
    issue_id: i64,
    identifier: &str,
    stage: &str,
    fingerprint: &str,
    task_spec: Option<String>,
) -> String {
    let registry =
        order_up_core::config::ProjectRegistry::from_file(&h._tmp.path().join("projects.toml"))
            .unwrap();
    h.db.insert_run(InsertRunRequest {
        run_id: None,
        issue_id,
        identifier: identifier.to_owned(),
        title: "Waiting on owner".to_owned(),
        instructions: "Test".to_owned(),
        fingerprint: fingerprint.to_owned(),
        target_id: "demo".to_owned(),
        profile_hash: registry.targets["demo"].digest(),
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec,
        feedback_parent: None,
        attach_kind: None,
        initial_stage: stage.to_owned(),
        initial_summary: "Owner decision needed.".to_owned(),
    })
    .await
    .unwrap()
    .run_id
}

async fn waiting_run(
    h: &TestHarness,
    issue_id: i64,
    identifier: &str,
    stage: &str,
    fingerprint: &str,
) -> String {
    insert_run(h, issue_id, identifier, stage, fingerprint, None).await
}

async fn set_pr(h: &TestHarness, run_id: &str) {
    h.db.update_run_fields(UpdateRunFieldsRequest {
        run_id: run_id.to_owned(),
        pr_url: Some(PR_URL.to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
}

async fn ask(h: &TestHarness, run_id: &str) -> String {
    h.db.create_run_question(CreateRunQuestionRequest {
        question_id: None,
        run_id: run_id.to_owned(),
        attempt: 1,
        worker_agent_id: None,
        prompt: "Keep the retained candidate?".to_owned(),
    })
    .await
    .unwrap()
    .question_id
}

async fn run(h: &TestHarness, run_id: &str) -> order_up_core::model::RunRow {
    h.db.read_handle().run_by_id(run_id).await.unwrap().unwrap()
}

fn done_issue(id: i64, identifier: &str, updated_at: &str) -> Issue {
    let mut extra = Map::new();
    extra.insert("updated_at".to_owned(), json!(updated_at));
    Issue {
        id,
        identifier: identifier.to_owned(),
        project_id: 1,
        title: "Shipped elsewhere".to_owned(),
        description: None,
        status: "done".to_owned(),
        seq: Some(id),
        source: None,
        labels: Vec::new(),
        waits: Vec::new(),
        extra,
    }
}

#[tokio::test]
async fn only_a_merged_pr_closes_an_implementation_run() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let id = waiting_run(&h, 92, "LAB-92", "needs_you", "fp-ny-pr").await;
    set_pr(&h, &id).await;
    let question = ask(&h, &id).await;

    // An open PR and a `todo` issue: nothing to close.
    let report = h.controller.reconcile_needs_you_now().await.unwrap();
    assert_eq!((report.inspected, report.closed), (1, 0));

    // A closed, unmerged PR may await a republish or retry: keep waiting.
    *h.github.pr_state.lock().unwrap() = PullRequestState::Closed;
    let report = h.controller.reconcile_needs_you_now().await.unwrap();
    assert_eq!((report.inspected, report.closed), (1, 0));
    assert_eq!(run(&h, &id).await.stage, "needs_you");

    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    let report = h.controller.reconcile_needs_you_now().await.unwrap();
    assert_eq!((report.inspected, report.closed), (1, 1));

    let row = run(&h, &id).await;
    assert_eq!(row.stage, "closed");
    assert!(!row.is_cancelled(), "auto-close is not an owner cancel");
    assert!(
        row.summary
            .starts_with(&format!("Closed automatically: {PR_URL} was merged at ")),
        "unexpected summary: {}",
        row.summary
    );
    let questions = h.db.read_handle().run_questions(&id).await.unwrap();
    let asked = questions
        .iter()
        .find(|q| q.question_id == question)
        .unwrap();
    assert_eq!(asked.status, "superseded");

    let mut conn = h.db.readers().acquire().await.unwrap();
    let events = order_up_db::paseo_threads::thread_events_since(&mut conn, &id, 0, 200)
        .await
        .unwrap();
    let saved: serde_json::Value =
        serde_json::from_str(&events.last().unwrap().payload_json).unwrap();
    assert_eq!(saved["previous_stage"], "needs_you");
    assert_eq!(saved["pr_url"], PR_URL);
    assert!(saved["previous_summary"].is_string());
    drop(conn);
    // Closed runs leave the inbox for good.
    let report = h.controller.reconcile_needs_you_now().await.unwrap();
    assert_eq!(report.inspected, 0);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn closed_pr_closes_a_pr_review_run() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let review_spec = json!({"inputs": {"kind": "pr-review", "pr_number": 7, "pr_url": PR_URL}});
    let id = insert_run(
        &h,
        -7,
        "PA-1e5d2a3f",
        "needs_you",
        "fp-ny-review",
        Some(review_spec.to_string()),
    )
    .await;
    set_pr(&h, &id).await;
    *h.github.pr_state.lock().unwrap() = PullRequestState::Closed;

    let report = h.controller.reconcile_needs_you_now().await.unwrap();
    assert_eq!((report.inspected, report.closed), (1, 1));
    let row = run(&h, &id).await;
    assert_eq!(row.stage, "closed");
    assert!(
        row.summary.contains("was closed"),
        "unexpected summary: {}",
        row.summary
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn closed_tracker_issue_closes_trackerless_run_by_identifier() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let shipped = waiting_run(&h, -418, "LAB-418", "needs_you", "fp-ny-done").await;
    let rework = waiting_run(&h, -417, "LAB-417", "needs_you", "fp-ny-rework").await;
    let synthetic = waiting_run(&h, -419, "PA-1e5d2a3f", "needs_you", "fp-ny-pa").await;
    let active = waiting_run(&h, 92, "LAB-92", "needs_you", "fp-ny-todo").await;
    let later = (OffsetDateTime::now_utc() + time::Duration::hours(1))
        .format(time::macros::format_description!(
            "[year]-[month]-[day] [hour]:[minute]:[second]"
        ))
        .unwrap();
    {
        let mut issues = h.tracker.issues.lock().unwrap();
        // Closed after the run started.
        issues.insert(418, done_issue(418, "LAB-418", &later));
        // Already closed when the owner started a rework run.
        issues.insert(417, done_issue(417, "LAB-417", "2020-01-01 00:00:00"));
    }

    let report = h.controller.reconcile_needs_you_now().await.unwrap();
    assert_eq!((report.inspected, report.closed), (4, 1));
    assert_eq!(report.lookup_errors, 0);

    let row = run(&h, &shipped).await;
    assert_eq!(row.stage, "closed");
    assert_eq!(
        row.summary,
        "Closed automatically: LAB-418 is done in the tracker."
    );
    for waiting in [&rework, &synthetic, &active] {
        assert_eq!(run(&h, waiting).await.stage, "needs_you");
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn only_a_newer_run_with_a_candidate_supersedes() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let older = waiting_run(&h, 92, "LAB-92", "needs_you", "fp-ny-old").await;
    // `created` has one-second resolution.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let asking = waiting_run(&h, 92, "LAB-92", "needs_you", "fp-ny-asking").await;
    let _failed = waiting_run(&h, 92, "LAB-92", "failed", "fp-ny-failed").await;

    // A newer run that also waits on the owner or failed replaces nothing.
    let report = h.controller.reconcile_needs_you_now().await.unwrap();
    assert_eq!((report.inspected, report.closed), (2, 0));

    tokio::time::sleep(Duration::from_millis(1100)).await;
    let ready = waiting_run(&h, 92, "LAB-92", "ready", "fp-ny-ready").await;
    let report = h.controller.reconcile_needs_you_now().await.unwrap();
    assert_eq!((report.inspected, report.closed), (2, 2));

    for id in [&older, &asking] {
        let row = run(&h, id).await;
        assert_eq!(row.stage, "closed");
        assert_eq!(
            row.summary,
            format!("Closed automatically: superseded by newer run LAB-92 ({ready}, ready).")
        );
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn close_only_applies_to_the_current_waiting_attempt() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let id = waiting_run(&h, 92, "LAB-92", "needs_you", "fp-ny-guard").await;
    let resolution = NeedsYouResolution::PrResolved(PrResolved {
        pr_url: "https://github.com/example/demo/pull/8".to_owned(),
        merged: true,
        at: None,
    });

    // A retry bumped the attempt after the sweep read the run.
    let closed =
        h.db.close_resolved_needs_you(id.clone(), 2, resolution.clone())
            .await
            .unwrap();
    assert!(!closed);
    assert_eq!(run(&h, &id).await.stage, "needs_you");

    // The owner answered and delivery to the worker may be in flight.
    let question = ask(&h, &id).await;
    h.db.answer_run_question(AnswerRunQuestionRequest {
        decision_issue_id: None,
        run_id: id.clone(),
        attempt: 1,
        question_id: question,
        owner: "owner".to_owned(),
        answer: "Keep it.".to_owned(),
        reply_id: None,
    })
    .await
    .unwrap();
    let closed =
        h.db.close_resolved_needs_you(id.clone(), 1, resolution.clone())
            .await
            .unwrap();
    assert!(!closed, "an answer on its way to the worker wins");
    assert_eq!(run(&h, &id).await.stage, "needs_you");

    // A later question reopens the wait, so the close applies again.
    ask(&h, &id).await;
    let closed =
        h.db.close_resolved_needs_you(id.clone(), 1, resolution.clone())
            .await
            .unwrap();
    assert!(closed);
    assert_eq!(run(&h, &id).await.stage, "closed");

    // The owner cancelled first.
    let cancelled = waiting_run(&h, 92, "LAB-92", "needs_you", "fp-ny-cancel").await;
    h.db.request_cancel(cancelled.clone()).await.unwrap();
    let closed =
        h.db.close_resolved_needs_you(cancelled.clone(), 1, resolution)
            .await
            .unwrap();
    assert!(!closed);
    assert_ne!(run(&h, &cancelled).await.stage, "closed");
    close_writer(h.writer).await;
}

#[tokio::test]
async fn trackerless_sweep_respects_hold_cancel_and_shared_pr() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let a = waiting_run(&h, -101, "PA-abc", "needs_you", "first").await;
    let b = waiting_run(&h, -102, "PA-def", "needs_you", "second").await;
    for id in [&a, &b] {
        set_pr(&h, id).await;
    }
    let owned = std::collections::HashSet::new();
    let sweep = || {
        order_up_controller::needs_you_reconcile::sweep(
            &h.db,
            h.github.as_ref(),
            &order_up_adapters::tracker::NoopTracker,
            &owned,
            50,
            None,
        )
    };
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    h.db.set_setting("execution_hold".into(), json!({"enabled":true}))
        .await
        .unwrap();
    assert_eq!(sweep().await.unwrap().inspected, 0);
    let evidence = NeedsYouResolution::PrResolved(PrResolved {
        pr_url: PR_URL.into(),
        merged: true,
        at: None,
    });
    assert!(!h
        .db
        .close_resolved_needs_you(a.clone(), 1, evidence)
        .await
        .unwrap());
    h.db.set_setting("execution_hold".into(), json!({"enabled":false}))
        .await
        .unwrap();
    let busy = std::collections::HashSet::from([a.clone(), b.clone()]);
    let report = order_up_controller::needs_you_reconcile::sweep(
        &h.db,
        h.github.as_ref(),
        &order_up_adapters::tracker::NoopTracker,
        &busy,
        50,
        None,
    )
    .await
    .unwrap();
    assert_eq!(report.inspected, 0);
    *h.github.fail_view.lock().unwrap() = true;
    let report = sweep().await.unwrap();
    assert_eq!((report.lookup_errors, report.closed), (2, 0));
    *h.github.fail_view.lock().unwrap() = false;
    *h.github.cancel_on_view.lock().unwrap() = Some((h.db.clone(), a.clone()));
    assert_eq!(sweep().await.unwrap().closed, 1);
    assert!(run(&h, &a).await.is_cancelled());
    assert_eq!(run(&h, &b).await.stage, "closed");
    close_writer(h.writer).await;
}
