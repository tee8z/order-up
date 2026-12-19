//! Regression tests for dedicated Lific-pilot (`ORDER_UP_LIFIC_PROJECT_ID`) intake
//! and execution guards. Runs in its own integration test binary so mutating
//! `ORDER_UP_LIFIC_PROJECT_ID` cannot race with parallel tests in other suites.

use std::sync::Arc;

use order_up_adapters::cluster::WorkerTaskRequest;
use order_up_controller::{Controller, ControllerConfig, ControllerDeps, LaunchEvalRequest};
use order_up_db::{InsertRunRequest, OrderUpWriteDb};
use serde_json::json;
use tempfile::TempDir;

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
"#,
    )
    .unwrap();

    let mut cfg: ControllerConfig = serde_json::from_value(json!({
        "state": tmp.path().join("state"),
        "runtime": "remote",
        "owner": "tee8z",
        "projects_file": projects_file,
        "remote_paseo_cwd": "/home/paseo/assistant",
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

    drop(controller);
    drop(db);
    cancel.cancel();
    let _ = writer_handle.await;
}
