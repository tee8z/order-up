//! `needs_you` runs close automatically when their work shipped elsewhere.

use super::*;
use order_up_controller::needs_you_reconcile::sweep;
use order_up_db::needs_you::{waiting, Observation, Stop};
use tokio::sync::Barrier;

use order_up_core::needs_you::{NeedsYouResolution, PrResolved};
use order_up_db::paseo_threads::{AnswerRunQuestionRequest, CreateRunQuestionRequest};
use order_up_db::{InsertRunRequest, UpdateRunFieldsRequest};

fn pause_lookup(h: &TestHarness) -> Arc<Barrier> {
    let b = Arc::new(Barrier::new(2));
    *h.github.view_barrier.lock().unwrap() = Some(b.clone());
    b
}

async fn stop(h: &TestHarness, id: &str) -> Stop {
    waiting(h.db.readers())
        .await
        .unwrap()
        .into_iter()
        .find(|s| s.run.id == id)
        .unwrap()
}

const PR_URL: &str = "https://github.com/example/demo/pull/7";

fn run_request(
    h: &TestHarness,
    issue_id: i64,
    identifier: &str,
    stage: &str,
    fingerprint: &str,
    task_spec: Option<String>,
) -> InsertRunRequest {
    let registry =
        order_up_core::config::ProjectRegistry::from_file(&h._tmp.path().join("projects.toml"))
            .unwrap();
    InsertRunRequest {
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
    }
}

async fn insert_run(
    h: &TestHarness,
    issue_id: i64,
    identifier: &str,
    stage: &str,
    fingerprint: &str,
    task_spec: Option<String>,
) -> String {
    h.db.insert_run(run_request(
        h,
        issue_id,
        identifier,
        stage,
        fingerprint,
        task_spec,
    ))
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

    let mut stale = stop(&h, &id).await;
    stale.run.attempt = 2;
    // A retry bumped the attempt after the sweep read the run.
    let closed =
        h.db.reconcile_needs_you(
            stale,
            Arc::new(|_| false),
            Observation::Close(resolution.clone()),
        )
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
        h.db.reconcile_needs_you(
            stop(&h, &id).await,
            Arc::new(|_| false),
            Observation::Close(resolution.clone()),
        )
        .await
        .unwrap();
    assert!(!closed, "an answer on its way to the worker wins");
    assert_eq!(run(&h, &id).await.stage, "needs_you");

    // A later question reopens the wait, so the close applies again.
    ask(&h, &id).await;
    let closed =
        h.db.reconcile_needs_you(
            stop(&h, &id).await,
            Arc::new(|_| false),
            Observation::Close(resolution.clone()),
        )
        .await
        .unwrap();
    assert!(closed);
    assert_eq!(run(&h, &id).await.stage, "closed");

    // The owner cancelled first.
    let cancelled = waiting_run(&h, 92, "LAB-92", "needs_you", "fp-ny-cancel").await;
    let before_cancel = stop(&h, &cancelled).await;
    h.db.request_cancel(cancelled.clone()).await.unwrap();
    let closed =
        h.db.reconcile_needs_you(
            before_cancel,
            Arc::new(|_| false),
            Observation::Close(resolution),
        )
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
    let before_hold = stop(&h, &a).await;
    let sweep = || {
        order_up_controller::needs_you_reconcile::sweep(
            &h.db,
            h.github.as_ref(),
            &order_up_adapters::tracker::NoopTracker,
            Arc::new(|_| false),
            50,
            Arc::default(),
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
        .reconcile_needs_you(
            before_hold,
            Arc::new(|_| false),
            Observation::Close(evidence)
        )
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
        Arc::new(move |id| busy.contains(id)),
        50,
        Arc::default(),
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

#[tokio::test]
async fn same_attempt_resume_and_live_ownership_defeat_stale_evidence() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let id = waiting_run(&h, 92, "LAB-92", "needs_you", "resume").await;
    let summary = "Invalid structured review: missing field";
    h.db.update_run_fields(UpdateRunFieldsRequest {
        run_id: id.clone(),
        head: Some("a".repeat(40)),
        base: Some("b".repeat(40)),
        tree: Some("c".repeat(40)),
        pr_url: Some(PR_URL.into()),
        summary: Some(summary.into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let first = run(&h, &id).await;
    h.db.record_round(order_up_db::RecordRoundRequest {
        run_id: id.clone(),
        attempt: first.attempt,
        round: 1,
        kind: "quick".into(),
        head: first.head.clone(),
        started: first.updated.clone(),
        finished: Some(first.updated.clone()),
        outcome: Some("pass".into()),
        detail: None,
        reviewer_provider: None,
    })
    .await
    .unwrap();
    *h.github.fail_view.lock().unwrap() = true;
    assert_eq!(
        h.controller
            .reconcile_needs_you_now()
            .await
            .unwrap()
            .lookup_errors,
        1
    );
    *h.github.fail_view.lock().unwrap() = false;
    let original_stop = stop(&h, &id).await;
    assert_eq!(
        original_stop.lookup_issue.as_deref(),
        Some("pr_unavailable")
    );
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    let barrier = pause_lookup(&h);
    let (report, ()) = tokio::join!(h.controller.reconcile_needs_you_now(), async {
        barrier.wait().await;
        h.db.resume_pr_verification(first.clone(), None)
            .await
            .unwrap();
        h.db.record_run_event(RecordRunEventRequest {
            run_id: id.clone(),
            stage: "needs_you".into(),
            summary: summary.into(),
            stamp: Some(first.updated.clone()),
            notice: None,
            emit_outbox: false,
        })
        .await
        .unwrap();
        assert_eq!(run(&h, &id).await, first);
        let next_stop = stop(&h, &id).await;
        assert!(next_stop.generation > original_stop.generation);
        assert!(next_stop.lookup_issue.is_none());
        let detail =
            h.db.read_handle()
                .run_detail(&id, &[])
                .await
                .unwrap()
                .unwrap();
        assert!(detail.reconciliation_issue.is_none());
        barrier.wait().await;
    });
    assert_eq!(report.unwrap().closed, 0);
    let busy = Arc::new(AtomicBool::new(false));
    let live = busy.clone();
    let barrier = pause_lookup(&h);
    let (report, ()) = tokio::join!(
        sweep(
            &h.db,
            h.github.as_ref(),
            h.tracker.as_ref(),
            Arc::new(move |_| live.load(Ordering::SeqCst)),
            50,
            Arc::default()
        ),
        async {
            barrier.wait().await;
            busy.store(true, Ordering::SeqCst);
            barrier.wait().await;
        }
    );
    assert_eq!(report.unwrap().closed, 0);
    assert_eq!(run(&h, &id).await, first);
    assert_eq!(
        h.controller.reconcile_needs_you_now().await.unwrap().closed,
        1
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn replacing_hold_during_lookup_fails_closed_on_corrupt_storage() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let id = waiting_run(&h, 92, "LAB-92", "needs_you", "hold").await;
    set_pr(&h, &id).await;
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    for sql in [
        r#"UPDATE settings SET value = '{enabled:false}' WHERE key = 'execution_hold'"#,
        r#"UPDATE settings SET value = '{"enabled":false,"enabled":true}' WHERE key = 'execution_hold'"#,
        r#"UPDATE settings SET value = '{"enabled":true}' WHERE key = 'execution_hold'"#,
    ] {
        h.db.set_setting("execution_hold".into(), json!({"enabled":false}))
            .await
            .unwrap();
        let barrier = pause_lookup(&h);
        let (report, ()) = tokio::join!(h.controller.reconcile_needs_you_now(), async {
            barrier.wait().await;
            order_up_db::create_sqlite_tables_for_test(&h.db_path, &[sql])
                .await
                .unwrap();
            barrier.wait().await;
        });
        assert_eq!(report.unwrap().closed, 0);
        assert_eq!(run(&h, &id).await.stage, "needs_you");
        assert_eq!(
            h.controller
                .reconcile_needs_you_now()
                .await
                .unwrap()
                .inspected,
            0
        );
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn hung_first_lookup_does_not_starve_run_51() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let mut ids = Vec::new();
    for n in 1..=51 {
        let id = waiting_run(
            &h,
            -n,
            &format!("PA-item{n}"),
            "needs_you",
            &format!("item-{n}"),
        )
        .await;
        set_pr(&h, &id).await;
        ids.push(id);
    }
    ids.sort();
    let slow = "https://github.com/example/demo/pull/8";
    h.db.update_run_fields(UpdateRunFieldsRequest {
        run_id: ids[0].clone(),
        pr_url: Some(slow.into()),
        ..Default::default()
    })
    .await
    .unwrap();
    *h.github.hung_url.lock().unwrap() = Some(slow.into());
    let cursor = Arc::default();
    let inspect = || {
        sweep(
            &h.db,
            h.github.as_ref(),
            h.tracker.as_ref(),
            Arc::new(|_| false),
            50,
            Arc::clone(&cursor),
        )
    };
    // Advance only the remote wait. SQLx needs the real clock for pool timeouts.
    let expire = || async {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            h.github.hung_lookup.notified(),
        )
        .await
        .unwrap();
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        tokio::time::resume();
    };
    let (first, ()) = tokio::join!(inspect(), expire());
    let first = first.unwrap();
    assert_eq!((first.inspected, first.lookup_errors), (50, 1));
    assert_eq!(first.next_after.as_ref(), Some(&ids[49]));
    assert_eq!(
        stop(&h, &ids[0]).await.lookup_issue.as_deref(),
        Some("pr_timeout")
    );
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    let (second, ()) = tokio::join!(inspect(), expire());
    assert_eq!(second.unwrap().closed, 49);
    assert_eq!(run(&h, &ids[50]).await.stage, "closed");
    assert_eq!(run(&h, &ids[0]).await.stage, "needs_you");

    // Drop a sweep mid-read as the outer deadline would. The previously
    // completed sweep left the cursor elsewhere, so this must be a checkpoint.
    tokio::select! {
        _ = h.github.hung_lookup.notified() => {}
        _ = inspect() => panic!("the first lookup should still be pending"),
    }
    assert_eq!(cursor.lock().unwrap().as_ref(), Some(&ids[0]));
    close_writer(h.writer).await;
}

// Exercise the adapter's actual draft projection and HTTP error mapping.
async fn inspect_response(
    h: &TestHarness,
    status: &str,
    body: serde_json::Value,
) -> order_up_controller::needs_you_reconcile::SweepReport {
    use order_up_adapters::github_http::{HttpGitHubClient, HttpGitHubConfig};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let github = HttpGitHubClient::new(HttpGitHubConfig {
        api_base_url: format!("http://{}", listener.local_addr().unwrap()),
        read_only: true,
        ..Default::default()
    })
    .unwrap();
    let serve = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut lines = BufReader::new(&mut socket).lines();
        assert!(lines
            .next_line()
            .await
            .unwrap()
            .unwrap()
            .starts_with("GET /repos/example/demo/pulls/7 "));
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.is_empty() {
                break;
            }
        }
        let reply = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{body}");
        socket.write_all(reply.as_bytes()).await.unwrap();
    };
    let inspect = sweep(
        &h.db,
        &github,
        h.tracker.as_ref(),
        Arc::new(|_| false),
        50,
        Arc::default(),
    );
    let (report, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(inspect, serve)
    })
    .await
    .unwrap();
    report.unwrap()
}

#[tokio::test]
async fn completed_issue_cannot_settle_open_draft_or_unavailable_pr() {
    use order_up_db::paseo_threads::CreatePaseoBindingRequest;
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let id =
        h.db.insert_run_with_paseo_binding(
            run_request(&h, 92, "LAB-92", "needs_you", "linked", None),
            CreatePaseoBindingRequest {
                owner: "owner".into(),
                paseo_server_id: "fixture".into(),
                conversation_agent_id: Uuid::new_v4().to_string(),
                workspace_id: None,
                submission_id: "linked".into(),
                mode: "managed".into(),
            },
        )
        .await
        .unwrap()
        .run_id;
    set_pr(&h, &id).await;
    h.tracker
        .issues
        .lock()
        .unwrap()
        .insert(92, done_issue(92, "LAB-92", "2099-01-01 00:00:00"));
    let original = run(&h, &id).await;
    assert_eq!(
        h.tracker.issues.lock().unwrap()[&original.issue_id].status,
        "done"
    );
    for draft in [false, true] {
        let report = inspect_response(
            &h,
            "200 OK",
            json!({
                "html_url":PR_URL,
                "state":"open",
                "draft":draft,
                "head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
            }),
        )
        .await;
        assert_eq!(
            (report.inspected, report.closed, report.lookup_errors),
            (1, 0, 0)
        );
    }
    for (status, expected) in [
        ("503 Service Unavailable", "pr_unavailable"),
        ("503 Service Unavailable", "pr_unavailable"),
        ("404 Not Found", "pr_not_found"),
    ] {
        let report = inspect_response(
            &h,
            status,
            json!({"message":"synthetic detail must stay private"}),
        )
        .await;
        assert_eq!((report.closed, report.lookup_errors), (0, 1));
        let detail =
            h.db.read_handle()
                .run_detail(&id, &[])
                .await
                .unwrap()
                .unwrap();
        let thread =
            h.db.read_handle()
                .run_thread_snapshot(&id, 0)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(detail.run, original);
        assert_eq!(thread.summary, original.summary);
        for json in [
            serde_json::to_value(detail).unwrap(),
            serde_json::to_value(thread).unwrap(),
        ] {
            assert_eq!(json["reconciliation_issue"], expected);
            assert!(!json.to_string().contains("synthetic detail"));
        }
    }
    *h.github.pr_state.lock().unwrap() = PullRequestState::Open;
    assert_eq!(
        h.controller.reconcile_needs_you_now().await.unwrap().closed,
        0
    );
    assert!(stop(&h, &id).await.lookup_issue.is_none());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn merged_pr_settles_both_stops_without_rewriting_their_heads() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let mut stops = vec![];
    for (n, head) in [(1, "a".repeat(40)), (2, "b".repeat(40))] {
        let id = waiting_run(
            &h,
            -n,
            &format!("PA-item{n}"),
            "needs_you",
            &format!("pr-{n}"),
        )
        .await;
        h.db.update_run_fields(UpdateRunFieldsRequest {
            run_id: id.clone(),
            head: Some(head.clone()),
            pr_url: Some(PR_URL.into()),
            ..Default::default()
        })
        .await
        .unwrap();
        stops.push((id, head));
    }
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    *h.github.head_sha.lock().unwrap() = "c".repeat(40);
    assert_eq!(
        h.controller.reconcile_needs_you_now().await.unwrap().closed,
        2
    );
    for (id, head) in stops {
        let row = run(&h, &id).await;
        assert_eq!(row.stage, "closed");
        assert_eq!(row.head, Some(head));
        assert!(row.summary.contains("was merged"));
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn field_updates_invalidate_old_lookups_on_reentry_or_changed_evidence() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let id = waiting_run(&h, 92, "LAB-92", "needs_you", "field-update").await;
    set_pr(&h, &id).await;
    let original = run(&h, &id).await;
    *h.github.fail_view.lock().unwrap() = true;
    let barrier = pause_lookup(&h);
    let (report, ()) = tokio::join!(h.controller.reconcile_needs_you_now(), async {
        barrier.wait().await;
        for stage in ["coding", "needs_you"] {
            h.db.update_run_fields(UpdateRunFieldsRequest {
                run_id: id.clone(),
                stage: Some(stage.into()),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        barrier.wait().await;
    });
    assert_eq!(report.unwrap().lookup_errors, 1);
    assert!(stop(&h, &id).await.lookup_issue.is_none());
    assert_eq!(
        h.controller
            .reconcile_needs_you_now()
            .await
            .unwrap()
            .lookup_errors,
        1
    );
    let before = stop(&h, &id).await;
    assert_eq!(before.lookup_issue.as_deref(), Some("pr_unavailable"));

    *h.github.fail_view.lock().unwrap() = false;
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    let barrier = pause_lookup(&h);
    let (report, ()) = tokio::join!(h.controller.reconcile_needs_you_now(), async {
        barrier.wait().await;
        h.db.update_run_fields(UpdateRunFieldsRequest {
            run_id: id.clone(),
            pr_url: Some("https://github.com/example/demo/pull/8".into()),
            ..Default::default()
        })
        .await
        .unwrap();
        barrier.wait().await;
    });
    assert_eq!(report.unwrap().closed, 0);
    let after = stop(&h, &id).await;
    assert_eq!(before.generation, after.generation);
    assert_eq!(after.run.summary, original.summary);
    assert!(after.lookup_issue.is_none());
    close_writer(h.writer).await;
}
