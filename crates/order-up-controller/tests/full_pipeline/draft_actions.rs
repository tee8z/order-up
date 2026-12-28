use super::*;
use order_up_controller::paseo_origin::VerifiedPaseoOrigin;
use order_up_controller::rpc::{ControllerRpcRequest, TrustedRpcOrigin};
use serde_json::Value;

fn origin(chat: &str) -> VerifiedPaseoOrigin {
    VerifiedPaseoOrigin {
        owner: "owner".to_owned(),
        server_id: "paseo-test".to_owned(),
        conversation_agent_id: chat.to_owned(),
        workspace_id: None,
        submission_id: Uuid::new_v4().to_string(),
    }
}

fn trusted(chat: &str) -> TrustedRpcOrigin {
    TrustedRpcOrigin {
        verified_paseo_origin: Some(origin(chat)),
        paseo_thread: None,
    }
}

async fn rpc_with_origin(
    controller: &order_up_controller::Controller,
    payload: Value,
    origin: TrustedRpcOrigin,
) -> anyhow::Result<Value> {
    let typed = ControllerRpcRequest::from_value(payload)?;
    controller.handle_rpc_with_origin(typed, origin).await
}

async fn bound_run(h: &TestHarness, chat: &str, pr: u64, stage: &str) -> String {
    let queued = rpc_with_origin(
        &h.controller,
        json!({"action":"enqueue_run","target_id":"demo",
        "title":"Payments guide","instructions":"Correct the payments guide for this PR."}),
        trusted(chat),
    )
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
async fn draft_description_authorizes_the_stored_pr_and_returns_its_raw_url() {
    let h = landing_harness("merge='review'", false).await;
    let id = bound_run(&h, "engineering", 7, "needs_you").await;
    let head = "a".repeat(40);
    let mut draft = register_open_pr(&h.github, 7, "order-up/guide-7", &head);
    draft.is_draft = true;
    h.github.landing_prs.lock().unwrap().insert(7, draft);
    let req = json!({"action":"draft_description","run_id":id,"head":head});
    let set_url = |url: &str| {
        h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: id.clone(),
            pr_url: Some(url.to_owned()),
            ..Default::default()
        })
    };

    set_url(" https://github.com/Example/Demo/pull/7/")
        .await
        .unwrap();
    let unbound = rpc_with_origin(&h.controller, req.clone(), trusted("other"))
        .await
        .unwrap_err();
    assert_eq!(
        unbound.to_string(),
        "Use the conversation that submitted this run"
    );
    let invalid = rpc_with_origin(&h.controller, req.clone(), trusted("engineering"))
        .await
        .unwrap_err();
    assert!(matches!(
        invalid.downcast_ref::<AdapterError>(),
        Some(AdapterError::Malformed { message }) if message == "Expected a GitHub pull request URL"
    ));

    set_url("https://github.com/Other/Demo/pull/7/")
        .await
        .unwrap();
    let foreign = rpc_with_origin(&h.controller, req.clone(), trusted("engineering"))
        .await
        .unwrap_err();
    assert_eq!(
        foreign.to_string(),
        "Expected a stopped run or open PR with the current target, branch and full commit SHA"
    );

    let url = "https://github.com/Example/Demo/pull/7/";
    set_url(url).await.unwrap();
    let preview = rpc_with_origin(&h.controller, req, trusted("engineering"))
        .await
        .unwrap();
    assert_eq!(preview["pr_url"], url);
    assert!(h.github.updated_pr_bodies.lock().unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn description_edit_requires_current_draft_and_preserves_review_and_unrelated_text() {
    let h = landing_harness("merge='review'", false).await;
    let id = bound_run(&h, "engineering", 7, "needs_you").await;
    let head = "a".repeat(40);
    register_open_pr(&h.github, 7, "order-up/guide-7", &head);
    let mut req = json!({"action":"draft_description","run_id":id,"head":head});
    assert!(
        rpc_with_origin(&h.controller, req.clone(), trusted("engineering"))
            .await
            .is_err()
    );
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&7)
        .unwrap()
        .is_draft = true;

    // Raw `handle_rpc` must never promote body-supplied `_verified_paseo_origin` into trusted origin.
    let mut spoofed = req.clone();
    spoofed["_verified_paseo_origin"] = serde_json::to_value(origin("engineering")).unwrap();
    assert!(h.controller.handle_rpc(spoofed).await.is_err());
    let unbound_enqueue = h
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "title": "Spoofed origin check",
            "instructions": "Body-supplied _verified_paseo_origin must be ignored by handle_rpc.",
            "_verified_paseo_origin": serde_json::to_value(origin("engineering")).unwrap()
        }))
        .await
        .unwrap();
    let unbound_id = unbound_enqueue["run_id"].as_str().unwrap();
    assert!(h
        .db
        .read_handle()
        .paseo_binding_for_run(unbound_id)
        .await
        .unwrap()
        .is_none());

    let preview = rpc_with_origin(&h.controller, req.clone(), trusted("engineering"))
        .await
        .unwrap();
    req["action"] = json!("edit_draft_description");
    req["old_text"] = json!("Wait for #5");
    req["new_text"] = json!("Merged in #6");
    req["body_sha256"] = preview["body_sha256"].clone();
    for (k, v) in [
        ("head", json!("b".repeat(40))),
        ("body_sha256", json!("bad")),
        ("old_text", json!("e")),
        ("old_text", json!("absent")),
        ("pr_url", json!("other")),
    ] {
        let mut bad = req.clone();
        bad[k] = v;
        assert!(
            rpc_with_origin(&h.controller, bad, trusted("engineering"))
                .await
                .is_err(),
            "{k}"
        );
    }
    assert!(
        rpc_with_origin(&h.controller, req.clone(), trusted("other"))
            .await
            .is_err()
    );
    assert!(
        rpc_with_origin(&h.controller, req.clone(), TrustedRpcOrigin::default())
            .await
            .is_err()
    );
    assert!(h.github.updated_pr_bodies.lock().unwrap().is_empty());
    let response = rpc_with_origin(&h.controller, req.clone(), trusted("engineering"))
        .await
        .unwrap();
    assert_eq!(response["status"], "description_updated");
    assert!(
        rpc_with_origin(&h.controller, req.clone(), trusted("engineering"))
            .await
            .is_err()
    );
    assert_eq!(
        *h.github.updated_pr_bodies.lock().unwrap(),
        vec![(7, "Guide\nMerged in #6\nChecks passed".into())]
    );

    // Deleting a unique excerpt via empty `new_text: ""` must succeed while preserving
    // the non-empty-result guard.
    let mut delete_req = req.clone();
    delete_req["body_sha256"] = response["body_sha256"].clone();
    delete_req["old_text"] = json!("Merged in #6\n");
    delete_req["new_text"] = json!("");
    let deleted = rpc_with_origin(&h.controller, delete_req, trusted("engineering"))
        .await
        .unwrap();
    assert_eq!(deleted["status"], "description_updated");
    assert_eq!(
        h.github.updated_pr_bodies.lock().unwrap().last().unwrap().1,
        "Guide\nChecks passed"
    );
    let mut wipe_all = req;
    wipe_all["body_sha256"] = deleted["body_sha256"].clone();
    wipe_all["old_text"] = json!("Guide\nChecks passed");
    wipe_all["new_text"] = json!("");
    assert!(
        rpc_with_origin(&h.controller, wipe_all, trusted("engineering"))
            .await
            .is_err()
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
    let link = |id: &str| json!({"action":"link_replacement","run_id":id,"attempt":attempt,"replacement_run_id":new});
    for id in [&active, &unrelated, &pending, &new] {
        assert!(
            rpc_with_origin(&h.controller, link(id), trusted("engineering"))
                .await
                .is_err()
        );
    }
    for _ in 0..2 {
        assert_eq!(
            rpc_with_origin(&h.controller, link(&old), trusted("engineering"))
                .await
                .unwrap()["status"],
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
    rpc_with_origin(&h.controller, link(&retry), trusted("engineering"))
        .await
        .unwrap();
    let stopped = h.db.read_handle().run_by_id(&retry).await.unwrap().unwrap();
    h.db.queue_retry(
        retry.clone(),
        10,
        3,
        Default::default(),
        stopped.profile_hash,
        stopped.fingerprint,
    )
    .await
    .unwrap();
    transition(&h, &retry, "failed").await;
    // A delayed delivery of the first attempt's request must not retire its retry.
    assert!(
        rpc_with_origin(&h.controller, link(&retry), trusted("engineering"))
            .await
            .is_err()
    );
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
                merged_head: None,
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
            rpc_with_origin(&h.controller, link(id), trusted("engineering"))
                .await
                .unwrap()["status"],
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
