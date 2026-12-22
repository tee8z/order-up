use super::*;
use serde_json::Value;

fn origin(chat: &str) -> Value {
    json!({"owner":"owner","server_id":"paseo-test","conversation_agent_id":chat,
            "workspace_id":null,"submission_id":Uuid::new_v4().to_string()})
}

async fn bound_run(h: &TestHarness, chat: &str, pr: u64, stage: &str) -> String {
    let queued = h
        .controller
        .handle_rpc(json!({"action":"enqueue_run","target_id":"demo",
        "title":"Payments guide","instructions":"Correct the payments guide for this PR.",
        "_verified_paseo_origin":origin(chat)}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: id.into(),
        head: Some("a".repeat(40)),
        published_branch: Some(format!("order-up/guide-{pr}")),
        pr_url: Some(format!("https://github.com/example/demo/pull/{pr}")),
        ..Default::default()
    })
    .await
    .unwrap();
    transition(h, id, stage).await;
    id.into()
}

async fn transition(h: &TestHarness, id: &str, stage: &str) {
    h.db.record_run_event(RecordRunEventRequest {
        run_id: id.into(),
        stage: stage.into(),
        summary: format!("Prior result: {stage}"),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn description_edit_requires_current_draft_and_preserves_review_and_unrelated_text() {
    let h = landing_harness("merge='review'", false).await;
    let id = bound_run(&h, "engineering", 7, "needs_you").await;
    let head = "a".repeat(40);
    register_open_pr(&h.github, 7, "order-up/guide-7", &head);
    let mut req = json!({"action":"draft_description","run_id":id,"head":head,
        "_verified_paseo_origin":origin("engineering")});
    assert!(h.controller.handle_rpc(req.clone()).await.is_err());
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&7)
        .unwrap()
        .is_draft = true;
    let preview = h.controller.handle_rpc(req.clone()).await.unwrap();
    req["action"] = json!("edit_draft_description");
    req["old_text"] = json!("Wait for #5");
    req["new_text"] = json!("Merged in #6");
    req["body_sha256"] = preview["body_sha256"].clone();
    for (k, v) in [
        ("head", json!("b".repeat(40))),
        ("body_sha256", json!("bad")),
        ("_verified_paseo_origin", origin("other")),
        ("_verified_paseo_origin", Value::Null),
        ("old_text", json!("e")),
        ("old_text", json!("absent")),
        ("pr_url", json!("other")),
    ] {
        let mut bad = req.clone();
        bad[k] = v;
        assert!(h.controller.handle_rpc(bad).await.is_err(), "{k}");
    }
    assert!(h.github.updated_pr_bodies.lock().unwrap().is_empty());
    let response = h.controller.handle_rpc(req.clone()).await.unwrap();
    assert_eq!(response["status"], "description_updated");
    assert!(h.controller.handle_rpc(req).await.is_err());
    assert_eq!(
        *h.github.updated_pr_bodies.lock().unwrap(),
        vec![(7, "Guide\nMerged in #6\nChecks passed".into())]
    );
    assert!(h.github.ready_prs.lock().unwrap().is_empty());
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(run.stage, "needs_you");
    assert_eq!(run.head, Some(head));
    close_writer(h.writer).await;
}

#[tokio::test]
async fn replacement_waits_for_merge_and_preserves_unrelated_attention() {
    let h = landing_harness("merge='review'", false).await;
    let old = bound_run(&h, "engineering", 5, "failed").await;
    let other = bound_run(&h, "engineering", 5, "needs_you").await;
    let same = bound_run(&h, "engineering", 6, "interrupted").await;
    let active = bound_run(&h, "engineering", 6, "coding").await;
    let retry = bound_run(&h, "engineering", 5, "failed").await;
    let unrelated = bound_run(&h, "other", 6, "needs_you").await;
    let pending = bound_run(&h, "engineering", 6, "needs_you").await;
    let attempt =
        h.db.read_handle()
            .run_by_id(&pending)
            .await
            .unwrap()
            .unwrap()
            .attempt;
    h.db.create_run_question(order_up_db::CreateRunQuestionRequest {
        question_id: None,
        run_id: pending.clone(),
        attempt,
        worker_agent_id: None,
        prompt: "Which example?".into(),
    })
    .await
    .unwrap();
    let new = bound_run(&h, "engineering", 6, "pr_open").await;
    let link = |id: &str| {
        json!({"action":"link_replacement","run_id":id,"attempt":attempt,"replacement_run_id":new,
        "_verified_paseo_origin":origin("engineering")})
    };
    for id in [&active, &unrelated, &pending, &new] {
        assert!(h.controller.handle_rpc(link(id)).await.is_err());
    }
    for _ in 0..2 {
        assert_eq!(
            h.controller.handle_rpc(link(&old)).await.unwrap()["status"],
            "waiting_for_merge"
        );
    }
    assert_eq!(
        h.db.read_handle()
            .run_by_id(&old)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "failed"
    );
    h.controller.handle_rpc(link(&retry)).await.unwrap();
    let stopped = h.db.read_handle().run_by_id(&retry).await.unwrap().unwrap();
    h.db.queue_retry(retry.clone(), 10, stopped.profile_hash, stopped.fingerprint)
        .await
        .unwrap();
    transition(&h, &retry, "failed").await;
    // A delayed delivery of the first attempt's request must not retire its retry.
    assert!(h.controller.handle_rpc(link(&retry)).await.is_err());
    let current = h.db.read_handle().run_by_id(&new).await.unwrap().unwrap();
    let url = current.pr_url.clone().unwrap();
    assert!(h
        .db
        .settle_terminal_pr(
            order_up_db::RecordTerminalPrRequest {
                run_id: new.clone(),
                attempt: current.attempt,
                expected_stage: current.stage,
                expected_pr_url: Some(url.clone()),
                terminal_stage: "merged".into(),
                pr_url: url,
                opened_at: current.created,
                finished_at: order_up_core::format_utc_seconds(OffsetDateTime::now_utc())
            },
            None
        )
        .await
        .unwrap());
    for (id, stage) in [
        (&active, "coding"),
        (&retry, "failed"),
        (&unrelated, "needs_you"),
        (&pending, "needs_you"),
        (&other, "needs_you"),
    ] {
        assert_eq!(
            h.db.read_handle()
                .run_by_id(id)
                .await
                .unwrap()
                .unwrap()
                .stage,
            stage
        );
    }
    // Existing merged work can be linked retrospectively. Replays don't duplicate events.
    for id in [&other, &old] {
        assert_eq!(
            h.controller.handle_rpc(link(id)).await.unwrap()["status"],
            "superseded"
        );
    }
    for id in [&old, &same, &other] {
        let snapshot =
            h.db.read_handle()
                .run_thread_snapshot(id, 0)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(snapshot.stage, "closed");
        assert_eq!(snapshot.superseded_by.as_ref(), Some(&new));
        assert!(!snapshot.next_actions.iter().any(|a| a == "retry"));
        assert_eq!(
            snapshot
                .events
                .iter()
                .filter(|e| e.kind == "superseded")
                .count(),
            1
        );
        assert!(snapshot
            .events
            .iter()
            .all(|e| !e.record_in_history || e.delivered_to_chat));
        assert!(h
            .db
            .read_handle()
            .run_thread_snapshot(id, snapshot.latest_seq)
            .await
            .unwrap()
            .unwrap()
            .superseded_by
            .is_some());
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn stopped_dismissal_is_guarded_and_preserves_history() {
    let h = landing_harness("merge='review'", false).await;
    for stage in [
        "coding",
        "pr_open",
        "ready",
        "needs_you",
        "failed",
        "interrupted",
    ] {
        let id = bound_run(&h, "engineering", 72, stage).await;
        let row = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
        let mut req = json!({"action":"dismiss_stopped","run_id":id,"attempt":row.attempt,"updated":row.updated});
        if !order_up_core::workstreams::STALLED.contains(&stage) {
            assert!(h.controller.handle_rpc(req).await.is_err());
            continue;
        }
        req["attempt"] = json!(row.attempt + 1);
        assert!(h.controller.handle_rpc(req.clone()).await.is_err());
        req["attempt"] = json!(row.attempt);
        h.controller.handle_rpc(req.clone()).await.unwrap();
        assert!(h.controller.handle_rpc(req).await.is_err());
        let snapshot =
            h.db.read_handle()
                .run_thread_snapshot(&id, 0)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(snapshot.stage, "closed");
        assert!(snapshot.events.iter().any(|e| e.kind == "dismissed"));
        let board = h.db.read_handle().stored_workstreams_board().await.unwrap();
        assert!(!board.needs_you.iter().any(|item| item["runId"] == id));
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn github_hint_checks_actual_pr_and_replays_confirmed_replacements() {
    let h = landing_harness("merge='review'", false).await;
    let old = bound_run(&h, "engineering", 87, "needs_you").await;
    let row = h.db.read_handle().run_by_id(&old).await.unwrap().unwrap();
    let question =
        h.db.create_run_question(order_up_db::CreateRunQuestionRequest {
            question_id: None,
            run_id: old.clone(),
            attempt: row.attempt,
            worker_agent_id: None,
            prompt: "Still needed?".into(),
        })
        .await
        .unwrap();
    assert!(h.controller.handle_rpc(json!({"action":"dismiss_stopped","run_id":old,"attempt":row.attempt,"updated":row.updated})).await.is_err());
    let active = bound_run(&h, "engineering", 87, "pr_open").await;
    let hint = json!({"action":"github_pr_changed","repository":"example/demo","number":87,"state":"merged"});
    *h.github.pr_state.lock().unwrap() = PullRequestState::Open;
    assert_eq!(
        h.controller.handle_rpc(hint.clone()).await.unwrap()["settled"],
        0
    );
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    assert_eq!(
        h.controller
            .handle_rpc(json!({"action":"github_pr_changed","repository":"other/demo","number":87}))
            .await
            .unwrap()["settled"],
        0
    );
    assert_eq!(
        h.controller.handle_rpc(hint.clone()).await.unwrap()["settled"],
        1
    );
    assert_eq!(h.controller.handle_rpc(hint).await.unwrap()["settled"], 0);
    assert_eq!(
        h.db.read_handle()
            .run_by_id(&active)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "merged"
    );
    h.controller
        .handle_rpc(json!({"action":"clear_resolved"}))
        .await
        .unwrap();
    assert_eq!(
        h.db.read_handle()
            .run_by_id(&old)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "needs_you"
    );
    h.db.answer_run_question(order_up_db::AnswerRunQuestionRequest {
        run_id: old.clone(),
        attempt: row.attempt,
        question_id: question.question_id,
        owner: "owner".into(),
        answer: "Resolved by the merge.".into(),
        reply_id: None,
    })
    .await
    .unwrap();
    assert_eq!(h.db.clear_resolved().await.unwrap(), 1);
    assert_eq!(h.db.clear_resolved().await.unwrap(), 0);
    let snapshot =
        h.db.read_handle()
            .run_thread_snapshot(&old, 0)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(snapshot.superseded_by.as_ref(), Some(&active));
    close_writer(h.writer).await;
}
