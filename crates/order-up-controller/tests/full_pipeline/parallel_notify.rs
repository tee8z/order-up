use std::time::Instant;

use super::*;
use order_up_controller::controller::ControllerLock;

async fn setup_remote_candidate_ready_to_verify(
    verifier: MockVerifier,
) -> (TestHarness, String, String) {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        verifier,
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.remote_verifier = order_up_controller::config::RemoteVerifier::ForgeCi;
        },
    )
    .await;
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "order-up/parallel-test",
        Some(&base),
        "src/parallel.rs",
        "pub fn double(x: i32) -> i32 { x * 2 }\n",
        "feat: add double helper",
    );
    *h.github.head_sha.lock().unwrap() = head.clone();
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: head.clone(),
            branch: "order-up/parallel-test".into(),
            pr_url: Some("https://github.com/example/demo/pull/101".into()),
        });
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "title": "Parallel verify and review",
            "instructions": "Add a pure double helper and verify the change."
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(&h, &run_id, "verification_queued", 6).await;
    assert_eq!(stage, "verification_queued", "{summary}");
    (h, run_id, head)
}

#[tokio::test]
async fn remote_ci_verify_and_review_run_in_parallel_and_join_fail_closed() {
    let verify_started = Arc::new(tokio::sync::Notify::new());
    let verify_release = Arc::new(tokio::sync::Notify::new());
    let review_started = Arc::new(tokio::sync::Notify::new());
    let review_release = Arc::new(tokio::sync::Notify::new());

    let verifier = MockVerifier::new(true)
        .with_verification_gate(verify_started.clone(), verify_release.clone());
    let (h, run_id, head) = setup_remote_candidate_ready_to_verify(verifier).await;
    *h.paseo.review_gate.lock().unwrap() = Some((review_started.clone(), review_release.clone()));

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let ctx = h.controller.pipeline_context();
    let step_task = tokio::spawn(async move {
        ctx.step_run(&row, CancellationToken::new()).await.unwrap();
    });

    // Proves true concurrency: BOTH CI verification and independent review start
    // BEFORE either gate is released (serial execution would time out here).
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(verify_started.notified(), review_started.notified());
    })
    .await
    .expect("CI verification and independent review must run concurrently");

    // Release review first and confirm the run does NOT advance past verify+review
    // while CI is still pending (fail-closed join invariant).
    review_release.notify_one();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mid =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        mid.stage, "checking",
        "run must stay in checking until CI also passes, got {}: {}",
        mid.stage, mid.summary
    );

    // Now release CI -> join succeeds and advances directly to `ready`.
    verify_release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), step_task)
        .await
        .expect("parallel verify+review join should finish promptly")
        .unwrap();

    let done =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(done.stage, "ready", "{}", done.summary);
    assert!(
        h.db.full_verification_pass_detail(&run_id, 1, &head)
            .await
            .unwrap()
            .is_some(),
        "passing full verification evidence must be recorded on exact head"
    );
    assert!(
        h.db.passing_review_detail(&run_id, 1, &head)
            .await
            .unwrap()
            .is_some(),
        "passing independent review evidence must be recorded on exact head"
    );
    assert_eq!(h.paseo.review_providers.lock().unwrap().len(), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn remote_ci_failure_while_review_running_cancels_and_cleans_up_review_session() {
    let verify_started = Arc::new(tokio::sync::Notify::new());
    let verify_release = Arc::new(tokio::sync::Notify::new());
    let review_started = Arc::new(tokio::sync::Notify::new());
    let review_release = Arc::new(tokio::sync::Notify::new());

    let mut verifier = MockVerifier::new(true)
        .with_verification_gate(verify_started.clone(), verify_release.clone());
    verifier.fail_phase = Some("verification".into());

    let (h, run_id, head) = setup_remote_candidate_ready_to_verify(verifier).await;
    *h.paseo.review_gate.lock().unwrap() = Some((review_started.clone(), review_release.clone()));

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let ctx = h.controller.pipeline_context();
    let step_task = tokio::spawn(async move {
        ctx.step_run(&row, CancellationToken::new()).await.unwrap();
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(verify_started.notified(), review_started.notified());
    })
    .await
    .expect("both verify and review should start concurrently");

    // CI fails while review is still blocked on `review_release` (never released!).
    verify_release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), step_task)
        .await
        .expect("CI failure must cancel in-flight review without waiting")
        .unwrap();

    let after =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(after.stage, "needs_you", "{}", after.summary);
    assert!(
        after.summary.contains("Verification stage"),
        "expected CI failure summary, got: {}",
        after.summary
    );
    assert!(
        h.db.full_verification_pass_detail(&run_id, 1, &head)
            .await
            .unwrap()
            .is_none(),
        "failed CI must never leave passing verification evidence"
    );
    assert!(
        h.db.passing_review_detail(&run_id, 1, &head)
            .await
            .unwrap()
            .is_none(),
        "cancelled review must not record a passing review"
    );
    assert!(
        !h.paseo.stopped_agents.lock().unwrap().is_empty(),
        "in-flight review agent must be stopped on CI failure"
    );
    assert!(
        !h.paseo.archived_agents.lock().unwrap().is_empty(),
        "in-flight review agent must be archived on CI failure"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn remote_ci_failure_after_review_pass_blocks_advancement_and_preserves_review_round() {
    let verify_started = Arc::new(tokio::sync::Notify::new());
    let verify_release = Arc::new(tokio::sync::Notify::new());
    let review_started = Arc::new(tokio::sync::Notify::new());
    let review_release = Arc::new(tokio::sync::Notify::new());

    let mut verifier = MockVerifier::new(true)
        .with_verification_gate(verify_started.clone(), verify_release.clone());
    verifier.fail_phase = Some("verification".into());

    let (h, run_id, head) = setup_remote_candidate_ready_to_verify(verifier).await;
    *h.paseo.review_gate.lock().unwrap() = Some((review_started.clone(), review_release.clone()));

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let ctx = h.controller.pipeline_context();
    let step_task = tokio::spawn(async move {
        ctx.step_run(&row, CancellationToken::new()).await.unwrap();
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(verify_started.notified(), review_started.notified());
    })
    .await
    .expect("both verify and review should start concurrently");

    // Review passes first while CI is still running, then CI fails.
    review_release.notify_one();
    tokio::time::sleep(Duration::from_millis(80)).await;
    verify_release.notify_one();

    tokio::time::timeout(Duration::from_secs(5), step_task)
        .await
        .expect("step_run should finish after CI fails")
        .unwrap();

    let after =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after.stage, "needs_you",
        "CI failure must block advancement even when review passed: {}",
        after.summary
    );
    assert!(
        h.db.full_verification_pass_detail(&run_id, 1, &head)
            .await
            .unwrap()
            .is_none(),
        "CI failure must not record full verification pass"
    );
    let review_rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
    assert_eq!(
        review_rounds.len(),
        1,
        "completed concurrent review round should be preserved"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn remote_review_changes_while_ci_running_cancels_ci_and_queues_revision() {
    let verify_started = Arc::new(tokio::sync::Notify::new());
    let verify_release = Arc::new(tokio::sync::Notify::new());
    let review_started = Arc::new(tokio::sync::Notify::new());
    let review_release = Arc::new(tokio::sync::Notify::new());

    let verifier = MockVerifier::new(true)
        .with_verification_gate(verify_started.clone(), verify_release.clone());
    let (h, run_id, _head) = setup_remote_candidate_ready_to_verify(verifier).await;
    h.paseo.push_verdict(json!({
        "verdict": "changes",
        "findings": [{
            "severity": "major",
            "file": "src/parallel.rs",
            "line": 1,
            "summary": "Handle integer overflow via checked_mul."
        }],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "Tests intact."
        },
        "within_task_scope": true
    }));
    *h.paseo.review_gate.lock().unwrap() = Some((review_started.clone(), review_release.clone()));

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let ctx = h.controller.pipeline_context();
    let step_task = tokio::spawn(async move {
        ctx.step_run(&row, CancellationToken::new()).await.unwrap();
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(verify_started.notified(), review_started.notified());
    })
    .await
    .expect("both verify and review should start concurrently");

    // Release review with `changes` while CI is still blocked on `verify_release` (never released!).
    review_release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), step_task)
        .await
        .expect("review changes must cancel CI polling and queue revision immediately")
        .unwrap();

    assert_eq!(
        h.verifier.cancelled_calls.load(Ordering::SeqCst),
        1,
        "CI verification must be cancelled when concurrent review rejects the candidate"
    );
    let after =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after.stage, "queued",
        "actionable review changes should queue bounded revision round, got {}: {}",
        after.stage, after.summary
    );
    assert_eq!(after.attempt, 2);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn controller_notify_wakeups_dispatch_enqueue_and_stage_transitions_without_poll_wait() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            // Huge 1-hour poll interval: any sub-second transition MUST come from `Notify`.
            cfg.tick_seconds = 3600;
        },
    )
    .await;

    let cancel = CancellationToken::new();
    let lock = ControllerLock::acquire(&h.controller.config().state).unwrap();
    let serve_controller = h.controller.clone();
    let serve_cancel = cancel.clone();
    let serve_task = tokio::spawn(async move {
        serve_controller
            .serve_with_lock(lock, serve_cancel)
            .await
            .unwrap();
    });

    // Wait briefly so the initial tick finishes and the loop parks on `select!`.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 1. Enqueue triggers `Notify` wakeup -> moves `queued -> coding` without 3600s sleep.
    let started = Instant::now();
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "title": "Notify wakeup test",
            "instructions": "Add a pure helper and verify."
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // Generous per-step bound so a loaded host cannot flake the test; it is still far
    // below the 3600s poll interval, so every transition must come from `Notify`.
    const STEP_TIMEOUT: Duration = Duration::from_secs(30);
    let wait_for_stage = |target: &'static str| {
        let db = h.db.clone();
        let run_id = run_id.clone();
        async move {
            tokio::time::timeout(STEP_TIMEOUT, async {
                loop {
                    if let Some(row) = db.read_handle().run_by_id(&run_id).await.unwrap() {
                        if row.stage == target {
                            return row;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for stage `{target}`"))
        }
    };

    wait_for_stage("coding").await;
    assert!(
        started.elapsed() < STEP_TIMEOUT,
        "enqueue_run must wake controller without waiting for the poll interval"
    );

    // 2. Coder exit is poll-observed by design: no notify fires when the coder finishes,
    // so `coding -> verification_queued` needs a tick or a wake. A single manual wake is
    // racy. While the `queued -> coding` supervisor task still owns the run (the row
    // already reads `coding`), dispatch ignores the run and nothing notifies, leaving the
    // loop parked on the 3600s tick. These wakes therefore model the poll tick for the
    // `coding` hop only. The test reads the stage first and wakes only while it is still
    // `coding`; there is no `.await` between the read and the wake. So no test wake is
    // issued after the run leaves `coding`, and no test permit can mask the product
    // notifies that chain `verification_queued -> review_queued -> ready` or the publish
    // wake in step 3.
    tokio::time::timeout(STEP_TIMEOUT, async {
        loop {
            let row = h.db.read_handle().run_by_id(&run_id).await.unwrap();
            if row.is_some_and(|row| row.stage != "coding") {
                return;
            }
            h.controller.wake();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("timed out waking controller to observe the finished coder");
    let ready_row = wait_for_stage("ready").await;
    let head = ready_row.head.expect("ready run must have head");

    // 3. Publish RPC triggers `Notify` wakeup -> `publish_queued -> pr_open`.
    h.controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": head,
        }))
        .await
        .unwrap();
    let open_row = wait_for_stage("pr_open").await;
    assert_eq!(open_row.stage, "pr_open");

    cancel.cancel();
    serve_task.await.unwrap();
    close_writer(h.writer).await;
}
