//! Integration tests for `POST /api/v1/mcp/advisor` and `order-up advisor-mcp` CLI (`LAB-124`).

use std::collections::HashMap;
use std::process::Command;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_db::OrderUpWriteDb;
use order_up_server::router::{router, LOCAL_API_HEADER};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use tempfile::TempDir;
use time::macros::datetime;
use tower::ServiceExt;

fn order_up_bin() -> &'static str {
    env!("CARGO_BIN_EXE_order-up")
}

#[test]
fn advisor_mcp_cli_help_and_non_loopback_rejection() {
    let help = Command::new(order_up_bin())
        .args(["advisor-mcp", "--help"])
        .output()
        .expect("run order-up advisor-mcp --help");
    assert!(
        help.status.success(),
        "advisor-mcp --help failed: {}",
        String::from_utf8_lossy(&help.stderr)
    );
    let stdout = String::from_utf8_lossy(&help.stdout);
    assert!(stdout.contains("/api/v1/mcp/advisor"));

    let bad_url = Command::new(order_up_bin())
        .args(["advisor-mcp", "--server-url", "http://example.com:8741"])
        .output()
        .expect("run order-up advisor-mcp with non-loopback http");
    assert!(!bad_url.status.success());
    let stderr = String::from_utf8_lossy(&bad_url.stderr);
    assert!(stderr.contains("Refusing non-loopback HTTP"));

    let cred_url = Command::new(order_up_bin())
        .args([
            "advisor-mcp",
            "--server-url",
            "https://user:pass@order-up.example:8741",
        ])
        .output()
        .expect("run order-up advisor-mcp with embedded creds");
    assert!(!cred_url.status.success());
    let stderr = String::from_utf8_lossy(&cred_url.stderr);
    assert!(stderr.contains("embedded credentials"));
}

#[tokio::test]
async fn advisor_mcp_endpoint_enforces_local_csrf_guard_and_reports_controller_unavailable() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 8, Some(metrics.clone()))
        .await
        .unwrap();
    let writer_cancel = tokio_util::sync::CancellationToken::new();
    let writer_task = tokio::spawn({
        let cancel = writer_cancel.clone();
        async move { writer.run(cancel).await }
    });

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(1_796_840_000.0),
        allowed_hosts: vec!["127.0.0.1".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });

    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: None,
        fallback_registry: ProjectRegistry::default(),
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["127.0.0.1".to_owned()],
        paseo_url: None,
        host_alias: None,
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-12 20:00:00 UTC)),
        metrics,
    });

    let app = router(state);
    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
        "params": {}
    }))
    .unwrap();

    // Missing `x-order-up-local` header must be rejected with 403 FORBIDDEN.
    let unguarded = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/mcp/advisor")
                .header(header::HOST, "127.0.0.1:8741")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unguarded.status(), StatusCode::FORBIDDEN);

    // With `x-order-up-local: 1` and controller disabled, returns 503 with JSON-RPC error payload.
    let guarded = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/mcp/advisor")
                .header(header::HOST, "127.0.0.1:8741")
                .header(header::CONTENT_TYPE, "application/json")
                .header(LOCAL_API_HEADER, "1")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(guarded.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = guarded.into_body().collect().await.unwrap().to_bytes();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed["jsonrpc"], "2.0");
    assert_eq!(parsed["id"], 1);
    assert_eq!(parsed["error"]["code"], -32000);

    // Seed a run with a checkpoint and attempt event, then verify both the JSON
    // `/api/v1/runs/{id}/checkpoints` endpoint and HTML `/runs/{id}` detail view.
    let run_id = "run-ui-cp-1".to_owned();
    write_db
        .insert_run(order_up_db::InsertRunRequest {
            run_id: Some(run_id.clone()),
            issue_id: 173,
            identifier: "LAB-173".to_owned(),
            title: "Replayable harness UI test".to_owned(),
            instructions: "Verify checkpoint UI".to_owned(),
            fingerprint: "fp-ui-1".to_owned(),
            target_id: "order-up".to_owned(),
            profile_hash: "prof-ui-1".to_owned(),
            stage_id: String::new(),
            stage_hash: Some("stage-ui-1".to_owned()),
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "coding".to_owned(),
            initial_summary: "coding".to_owned(),
        })
        .await
        .unwrap();
    write_db
        .record_run_checkpoint(order_up_db::RecordRunCheckpointRequest {
            id: Some("cp-ui-999999".to_owned()),
            run_id: run_id.clone(),
            attempt: 1,
            created_at: None,
            trigger: "mcp".to_owned(),
            storage_kind: "buzz_sandbox".to_owned(),
            base_sha: "1".repeat(40),
            head_sha: None,
            tree_sha: None,
            patch_path: None,
            remote_branch: None,
            buzz_channel_id: Some("00000000-0000-4000-8000-000000000001".to_owned()),
            buzz_thread_root: Some("a".repeat(64)),
            buzz_agent_pubkey: Some("b".repeat(64)),
            buzz_sandbox_name: Some("sb-tyr-1".to_owned()),
            buzz_checkpoint_key: Some("dev/gen1/cp.tar.gz".to_owned()),
            buzz_checkpoint_src: Some("receipt".to_owned()),
            provider: Some("tyr".to_owned()),
            model: Some("buzz".to_owned()),
            profile_hash: "prof-ui-1".to_owned(),
            stage_hash: Some("stage-ui-1".to_owned()),
            fingerprint: "fp-ui-1".to_owned(),
            changed_paths: vec!["crates/order-up-db/src/harness.rs".to_owned()],
            diffstat: None,
            progress_json: "{\"next_step\":\"verify UI\"}".to_owned(),
            verification_status: "valid".to_owned(),
            invalidation_reason: None,
            verified_at: Some("2026-12-14T16:00:00Z".to_owned()),
        })
        .await
        .unwrap();
    write_db
        .append_attempt_events(
            run_id.clone(),
            1,
            vec![order_up_db::RecordAttemptEventRequest {
                ts: None,
                source: "mcp_checkpoint".to_owned(),
                kind: "checkpoint".to_owned(),
                tool_name: Some("save_checkpoint".to_owned()),
                target: Some("verify UI".to_owned()),
                status: Some("ok".to_owned()),
                summary: "Saved milestone checkpoint".to_owned(),
                digest: None,
                source_event_id: "mcp:ui:1".to_owned(),
            }],
        )
        .await
        .unwrap();
    write_db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: run_id.clone(),
            attempt: 1,
            round: 1,
            kind: "recon".to_owned(),
            head: None,
            started: "2026-12-14T15:59:00Z".to_owned(),
            finished: Some("2026-12-14T15:59:15Z".to_owned()),
            outcome: Some("ok".to_owned()),
            detail: Some(
                serde_json::json!({
                    "base": "1".repeat(40),
                    "fingerprint": "fp-ui-1",
                    "brief": "Plan brief",
                    "plan": {
                        "summary": "Add checkpoint visibility.",
                        "files": ["crates/order-up-db/src/harness.rs"],
                        "call_sites": [],
                        "steps": [
                            {
                                "id": "S1",
                                "title": "Add harness reader",
                                "target_files": ["crates/order-up-db/src/harness.rs"],
                                "verify_hint": "cargo test -p order-up-db"
                            },
                            {
                                "id": "S2",
                                "title": "Wire UI panel",
                                "target_files": ["crates/order-up-server/src/pages/order.rs"],
                                "verify_hint": null
                            }
                        ],
                        "risks": [],
                        "split_recommended": false
                    }
                })
                .to_string(),
            ),
            reviewer_provider: Some("claude".to_owned()),
        })
        .await
        .unwrap();
    write_db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: run_id.clone(),
            attempt: 2,
            round: 1,
            kind: "replan".to_owned(),
            head: None,
            started: "2026-12-14T16:05:00Z".to_owned(),
            finished: Some("2026-12-14T16:05:00Z".to_owned()),
            outcome: Some("scope_drift".to_owned()),
            detail: Some(
                serde_json::json!({
                    "attempt": 2,
                    "completed_step_ids": ["S1"],
                    "remaining_step_ids": ["S2"],
                    "planned_files": ["crates/order-up-db/src/harness.rs"],
                    "actual_touched_files": ["crates/order-up-db/src/harness.rs", "src/extra.rs", "src/other.rs"],
                    "unplanned_files": ["src/extra.rs", "src/other.rs"],
                    "scope_drift_detected": true,
                    "split_recommended": false,
                    "prior_failure_reason": "test failed",
                    "revised_focus": "Finish S2"
                })
                .to_string(),
            ),
            reviewer_provider: None,
        })
        .await
        .unwrap();

    let app2 = router(AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder: Arc::new(BuilderConfig {
            home: tmp.path().to_path_buf(),
            policy: tmp.path().join("missing-policy.toml"),
            units: Units::Fixed {
                states: HashMap::new(),
                memory: HashMap::new(),
            },
            host: None,
            now: Some(1_796_840_000.0),
            allowed_hosts: vec!["127.0.0.1".to_owned()],
            paseo_url: None,
            paseo_cgroup: None,
        }),
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: None,
        fallback_registry: ProjectRegistry::default(),
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["127.0.0.1".to_owned()],
        paseo_url: None,
        host_alias: None,
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-12 20:00:00 UTC)),
        metrics: Arc::new(ServerMetrics::default()),
    }));

    let cp_resp = app2
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/api/v1/runs/{run_id}/checkpoints"))
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cp_resp.status(), StatusCode::OK);
    let cp_bytes = cp_resp.into_body().collect().await.unwrap().to_bytes();
    let cp_json: Value = serde_json::from_slice(&cp_bytes).unwrap();
    assert_eq!(cp_json["checkpoints"].as_array().unwrap().len(), 1);
    assert_eq!(cp_json["checkpoints"][0]["storage_kind"], "buzz_sandbox");
    assert_eq!(cp_json["events"].as_array().unwrap().len(), 1);
    assert_eq!(cp_json["step_plan"]["steps"].as_array().unwrap().len(), 2);
    assert_eq!(cp_json["step_plan"]["steps"][0]["id"], "S1");
    assert_eq!(cp_json["replan"]["attempt"], 2);
    assert_eq!(cp_json["replan"]["scope_drift_detected"], true);
    assert_eq!(cp_json["replan"]["completed_step_ids"][0], "S1");
    assert_eq!(cp_json["replan"]["remaining_step_ids"][0], "S2");

    let missing_resp = app2
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/runs/nonexistent-run/checkpoints")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

    let html_resp = app2
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/runs/{run_id}"))
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(html_resp.status(), StatusCode::OK);
    let html_body = String::from_utf8(
        html_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(html_body.contains("Checkpoints &amp; recovery ledger"));
    assert!(html_body.contains("cp: buzz_sandbox (valid)"));
    assert!(html_body.contains("Saved milestone checkpoint"));
    assert!(html_body.contains("Step plan &amp; replan"));
    assert!(html_body.contains("Add harness reader"));
    assert!(html_body.contains("SCOPE DRIFT"));

    drop(write_db);
    writer_cancel.cancel();
    writer_task.await.unwrap().unwrap();
}
