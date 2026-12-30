//! Regression tests for dedicated Lific-pilot (`ORDER_UP_LIFIC_PROJECT_ID`) intake
//! and execution guards. Runs in its own integration test binary so mutating
//! `ORDER_UP_LIFIC_PROJECT_ID` cannot race with parallel tests in other suites.

use std::sync::Arc;

use order_up_adapters::cluster::WorkerTaskRequest;
use order_up_controller::{Controller, ControllerConfig, ControllerDeps, LaunchEvalRequest};
use order_up_core::expediter::{
    ci_check_identity, ExpediterActionOutcome, ExpediterMode, ExpediterState,
    WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_db::{
    InsertRunRequest, OrderUpWriteDb, UpdateRunFieldsRequest, UpsertPrCiObservationRequest,
};
use serde_json::json;
use tempfile::TempDir;
use time::OffsetDateTime;

#[tokio::test]
async fn dedicated_lific_pilot_blocks_all_direct_run_insertion_rpcs_and_fails_closed_on_execution()
{
    std::env::set_var("ORDER_UP_LIFIC_PROJECT_ID", "42");

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let writer_handle = tokio::spawn({
        let cancel = cancel.clone();
        async move { writer.run(cancel).await }
    });
    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Remote test target."

[targets.demo.pr_advance]
auto_revise_on_owner_changes = true
"#,
    )
    .unwrap();

    let mut cfg: ControllerConfig = serde_json::from_value(json!({
        "state": tmp.path().join("state"),
        "runtime": "remote",
        "owner": "tee8z",
        "projects_file": projects_file,
        "remote_paseo_cwd": "/home/paseo/assistant",
        "expediter": {
            "mode": "active",
            "paseo_thread_enabled": false,
            "pr_ci_grace_secs": 300
        }
    }))
    .unwrap();
    cfg.github_write_enabled = false;
    let deps = ControllerDeps::production(cfg, Arc::new(db.clone())).unwrap();
    let controller = Controller::new(deps);

    let blocked_rpcs = [
        ("queue", json!({ "action": "queue", "issue_id": 1 })),
        (
            "enqueue_run",
            json!({
                "action": "enqueue_run",
                "target_id": "demo",
                "title": "Bypass attempt",
                "instructions": "Attempt to enqueue directly without signed Buzz reservation."
            }),
        ),
        (
            "promote_rule",
            json!({
                "action": "promote_rule",
                "target_id": "demo",
                "proposal_id": "00000000-0000-4000-8000-000000000001"
            }),
        ),
        (
            "consolidate_skills",
            json!({
                "action": "consolidate_skills",
                "target_id": "demo"
            }),
        ),
        (
            "bootstrap_verification",
            json!({
                "action": "bootstrap_verification",
                "target_id": "demo"
            }),
        ),
        (
            "attach_session",
            json!({
                "action": "attach_session",
                "target_id": "demo",
                "agent_id": "00000000-0000-4000-8000-000000000002",
                "title": "Attached session bypass attempt"
            }),
        ),
        (
            "pr_verify",
            json!({
                "action": "pr_verify",
                "target_id": "demo",
                "pr_number": 7
            }),
        ),
        (
            "builder_watcher.configure",
            json!({
                "action": "builder_watcher",
                "operation": "configure",
                "enabled": true
            }),
        ),
        (
            "builder_watcher.run_now",
            json!({
                "action": "builder_watcher",
                "operation": "run_now"
            }),
        ),
    ];

    for (name, req) in blocked_rpcs {
        let Err(err) = controller.handle_rpc(req).await else {
            panic!("{name} must fail when ORDER_UP_LIFIC_PROJECT_ID is set");
        };
        assert!(
            err.to_string().contains(
                "Queue through the signed owner reservation on this dedicated controller"
            ),
            "{name} returned unexpected error: {err:#}"
        );
    }

    // Read-only builder_watcher status remains allowed.
    let watcher_status = controller
        .handle_rpc(json!({ "action": "builder_watcher", "operation": "status" }))
        .await
        .expect("read-only builder_watcher status should remain allowed");
    assert!(watcher_status.get("builder_watcher").is_some());

    // Sibling HTTP-backed execution entrypoints (evals & cluster worker spawn) also fail closed.
    let eval_req: LaunchEvalRequest = serde_json::from_value(json!({
        "kind": "review_eval",
        "baseline_provider": "codex",
        "challenger_provider": "claude",
        "challenger_instructions": "Attempted bypass"
    }))
    .unwrap();
    let Err(eval_err) = controller.launch_eval_run(eval_req, &[]).await else {
        panic!("launch_eval_run must fail when ORDER_UP_LIFIC_PROJECT_ID is set");
    };
    assert!(
        eval_err
            .to_string()
            .contains("Queue through the signed owner reservation on this dedicated controller"),
        "launch_eval_run returned unexpected error: {eval_err:#}"
    );

    let worker_req = WorkerTaskRequest {
        task_id: "bypass-worker-1".to_owned(),
        focus: "Attempted worker spawn bypass".to_owned(),
        repository_url: "https://github.com/example/demo".to_owned(),
        base_branch: "main".to_owned(),
        runtime: "codex".to_owned(),
        minutes: 10,
        session_id: None,
    };
    let Err(worker_err) = controller.spawn_cluster_worker(&worker_req).await else {
        panic!("spawn_cluster_worker must fail when ORDER_UP_LIFIC_PROJECT_ID is set");
    };
    assert!(
        worker_err
            .to_string()
            .contains("Queue through the signed owner reservation on this dedicated controller"),
        "spawn_cluster_worker returned unexpected error: {worker_err:#}"
    );

    // Even if a non-Buzz run row already exists in SQLite, `buzz_execution_allowed` must fail closed.
    let run_id = "00000000-0000-4000-8000-000000000099".to_owned();
    db.insert_run(InsertRunRequest {
        run_id: Some(run_id.clone()),
        issue_id: 99,
        identifier: "DEMO-99".to_owned(),
        title: "Unapproved run".to_owned(),
        instructions: "Inserted without buzz_intents binding.".to_owned(),
        fingerprint: "fp-unapproved".to_owned(),
        target_id: "demo".to_owned(),
        profile_hash: "0".repeat(64),
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: None,
        feedback_parent: None,
        attach_kind: None,
        initial_stage: "queued".to_owned(),
        initial_summary: "seeded".to_owned(),
    })
    .await
    .unwrap();
    let run = db.read_handle().run_by_id(&run_id).await.unwrap().unwrap();
    let allowed = controller
        .pipeline_context()
        .buzz_execution_allowed(&run)
        .await
        .unwrap();
    assert!(
        !allowed,
        "buzz_execution_allowed must fail closed when ORDER_UP_LIFIC_PROJECT_ID is set and buzz_origin is None"
    );

    // Expediter Active CI revision MUST ALSO defer when direct queuing is disabled on a
    // dedicated controller, without inserting any child `pr-revise` run.
    let pr_run_id = "00000000-0000-4000-8000-000000000100".to_owned();
    let pr_head = "a".repeat(40);
    let pr_url = "https://github.com/example/demo/pull/77".to_owned();
    let now = OffsetDateTime::from_unix_timestamp(1_765_500_000).unwrap();
    let first_seen = now.unix_timestamp() - 900;
    db.insert_run(InsertRunRequest {
        run_id: Some(pr_run_id.clone()),
        issue_id: 100,
        identifier: "DEMO-100".to_owned(),
        title: "Open PR with failing CI".to_owned(),
        instructions: "Dedicated controller must defer Expediter Active CI revision.".to_owned(),
        fingerprint: "fp-dedicated-ci".to_owned(),
        target_id: "demo".to_owned(),
        profile_hash: "0".repeat(64),
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: None,
        feedback_parent: None,
        attach_kind: None,
        initial_stage: "pr_open".to_owned(),
        initial_summary: "PR #77 open".to_owned(),
    })
    .await
    .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: pr_run_id.clone(),
        stage: None,
        head: Some(pr_head.clone()),
        tree: None,
        base: None,
        stage_hash: None,
        agent_id: None,
        summary: None,
        pr_url: Some(pr_url.clone()),
        published_head: Some(pr_head.clone()),
        published_branch: Some("order-up/demo-100".to_owned()),
    })
    .await
    .unwrap();
    let check_name = "cargo test";
    let first_seen_rfc3339 = OffsetDateTime::from_unix_timestamp(first_seen)
        .unwrap()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    db.upsert_pr_ci_observation(UpsertPrCiObservationRequest {
        run_id: pr_run_id.clone(),
        attempt: 1,
        head: pr_head.clone(),
        pr_url: pr_url.clone(),
        observed: first_seen_rfc3339.clone(),
        checks_json: serde_json::to_string(&json!({
            "500": {
                "name": check_name,
                "name_hash": ci_check_identity(check_name),
                "completed": first_seen_rfc3339,
                "active_failure": true
            }
        }))
        .unwrap(),
    })
    .await
    .unwrap();

    let sweep = controller.run_expediter_sweep_now(now).await.unwrap();
    assert_eq!(sweep.proposals_recorded, 1);
    assert_eq!(sweep.actions_executed, 0);
    assert_eq!(sweep.actions_deferred, 1);

    let all_runs = db.read_handle().all_runs().await.unwrap();
    assert_eq!(
        all_runs.len(),
        2,
        "dedicated controller must not insert any child pr-revise run: {all_runs:?}"
    );
    let raw_state = db
        .read_handle()
        .setting_raw_text(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .await
        .unwrap()
        .expect("workstream_expediter persisted");
    let exp_state = ExpediterState::try_parse_str(Some(&raw_state), None).unwrap();
    assert_eq!(exp_state.config.mode, ExpediterMode::Active);
    let action = exp_state
        .recent_actions
        .iter()
        .find(|a| a.run_id == pr_run_id)
        .expect("recorded CI revise deferral");
    assert_eq!(action.outcome, ExpediterActionOutcome::Deferred);
    assert!(
        action.detail.contains("dedicated controller"),
        "expected dedicated-controller deferral detail, got: {}",
        action.detail
    );

    drop(controller);
    drop(db);
    cancel.cancel();
    let _ = writer_handle.await;
}
