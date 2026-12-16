//! End-to-end HTTP tests for Phase 1 (`LAB-143`) eval catalog, persisted eval runs,
//! unified model scorecard, fast schedule/runs/providers endpoints, and write-guarded launcher.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::evals::{EvalKind, EvalRunStatus, RecordEvalRunRequest, RecordEvalTrialRequest};
use order_up_db::OrderUpWriteDb;
use order_up_server::router::{router, LOCAL_API_HEADER};
use order_up_server::state::{AppState, ServerMetrics};
use serde_json::{json, Value};
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn setup_app(read_write: bool) -> (TempDir, AppState, OrderUpWriteDb, CancellationToken) {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 8, Some(metrics.clone()))
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    tokio::spawn({
        let cancel = cancel.clone();
        async move { writer.run(cancel).await }
    });

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let projects_file = repo_root.join("kitchen").join("projects.toml");

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(1_797_160_000.0),
        allowed_hosts: vec!["127.0.0.1".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });

    let state = AppState {
        db: write_db.read_handle(),
        writer: read_write.then(|| write_db.clone()),
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: projects_file.is_file().then_some(projects_file),
        fallback_registry: ProjectRegistry::default(),
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["127.0.0.1".to_owned()],
        paseo_url: None,
        host_alias: Some("lab".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-13 12:00:00 UTC)),
        metrics,
    };

    (tmp, state, write_db, cancel)
}

async fn send_json(
    state: &AppState,
    method: Method,
    uri: &str,
    local_header: bool,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let app = router(state.clone());
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:8741");
    if local_header {
        builder = builder.header(LOCAL_API_HEADER, "1");
    }
    let req = if let Some(payload) = body {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes).to_string() }));
    (status, parsed)
}

#[tokio::test]
async fn eval_catalog_runs_models_schedule_runs_and_providers_endpoints() {
    let (_tmp, state, write_db, cancel) = setup_app(false).await;

    // Seed one persisted review_eval run + trials through sole-writer.
    write_db
        .record_eval_run(RecordEvalRunRequest {
            id: Some("rev-eval-1".to_owned()),
            kind: EvalKind::ReviewEval,
            suite_slug: "reviewer-eval-v1".to_owned(),
            title: "codex/gpt-6.3-astra vs claude/claude-opus-5".to_owned(),
            status: EvalRunStatus::Completed,
            trigger_source: "cli".to_owned(),
            baseline_provider: Some("codex".to_owned()),
            baseline_model: Some("gpt-6.3-astra".to_owned()),
            challenger_provider: Some("claude".to_owned()),
            challenger_model: Some("claude-opus-5".to_owned()),
            target_id: None,
            repository: None,
            repeats: 1,
            total_trials: 2,
            passed_trials: 2,
            failed_trials: 0,
            error_trials: 0,
            false_holds: 0,
            defects_passed: 0,
            blocker_misses: 0,
            total_elapsed_ms: 2_400,
            total_tokens: 0,
            summary_json: json!({ "ok": true }),
            error_message: None,
            created_at: Some("2026-12-13T11:30:00+00:00".to_owned()),
            finished_at: Some("2026-12-13T11:30:03+00:00".to_owned()),
            trials: vec![
                RecordEvalTrialRequest {
                    id: None,
                    case_id: "batch-boundary".to_owned(),
                    profile_id: "baseline".to_owned(),
                    provider: "codex".to_owned(),
                    model: "gpt-6.3-astra".to_owned(),
                    topology: None,
                    repeat_index: 1,
                    outcome: "pass".to_owned(),
                    passed: true,
                    false_hold: false,
                    defect_passed: false,
                    expected_location_missed: Some(false),
                    elapsed_ms: 1_200,
                    input_tokens: 0,
                    output_tokens: 0,
                    total_tokens: 0,
                    advisor_calls: 0,
                    advisor_rescued: false,
                    detail_json: json!({ "decision": "changes" }),
                    created_at: Some("2026-12-13T11:30:01+00:00".to_owned()),
                },
                RecordEvalTrialRequest {
                    id: None,
                    case_id: "batch-boundary".to_owned(),
                    profile_id: "challenger".to_owned(),
                    provider: "claude".to_owned(),
                    model: "claude-opus-5".to_owned(),
                    topology: None,
                    repeat_index: 1,
                    outcome: "pass".to_owned(),
                    passed: true,
                    false_hold: false,
                    defect_passed: false,
                    expected_location_missed: Some(false),
                    elapsed_ms: 1_200,
                    input_tokens: 0,
                    output_tokens: 0,
                    total_tokens: 0,
                    advisor_calls: 0,
                    advisor_rescued: false,
                    detail_json: json!({ "decision": "changes" }),
                    created_at: Some("2026-12-13T11:30:02+00:00".to_owned()),
                },
            ],
        })
        .await
        .unwrap();

    // 1. GET /api/v1/evals/catalog
    let (status, cat) = send_json(&state, Method::GET, "/api/v1/evals/catalog", false, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cat["reviewer_eval"]["clean_cases"], 4);
    assert_eq!(cat["reviewer_eval"]["defect_cases"], 8);
    assert_eq!(cat["reviewer_eval"]["cases"].as_array().unwrap().len(), 12);
    let suites = cat["benchmark_suites"].as_array().unwrap();
    assert!(
        suites.iter().any(|s| s["slug"] == "order-up-core"),
        "expected order-up-core suite in catalog: {cat}"
    );

    // 2. GET /api/v1/evals/runs & detail & invalid kind
    let (status, runs) = send_json(
        &state,
        Method::GET,
        "/api/v1/evals/runs?kind=review_eval&limit=10",
        false,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(runs["summary"]["total_runs"], 1);
    assert_eq!(runs["runs"].as_array().unwrap().len(), 1);
    assert_eq!(runs["runs"][0]["id"], "rev-eval-1");

    let (status, _) = send_json(
        &state,
        Method::GET,
        "/api/v1/evals/runs?kind=bogus",
        false,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, detail) = send_json(
        &state,
        Method::GET,
        "/api/v1/evals/runs/rev-eval-1",
        false,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["run"]["id"], "rev-eval-1");
    assert_eq!(detail["trials"].as_array().unwrap().len(), 2);

    let (status, _) = send_json(
        &state,
        Method::GET,
        "/api/v1/evals/runs/nonexistent",
        false,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 3. GET /api/v1/models/performance
    let (status, perf) = send_json(
        &state,
        Method::GET,
        "/api/v1/models/performance?days=14&hours=48",
        false,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(perf["eval_summary"]["total_runs"], 1);
    let models = perf["models"].as_array().unwrap();
    assert_eq!(models.len(), 2);
    assert!(models.iter().any(
        |m| m["provider"] == "codex" && m["latest_review_eval"]["eval_run_id"] == "rev-eval-1"
    ));

    // 4. GET /api/v1/schedule (fast SQLite-only)
    let (status, sched) = send_json(&state, Method::GET, "/api/v1/schedule", false, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(sched["schedule"].is_object());
    assert!(sched["builder_watcher"].is_object());
    assert_eq!(sched["skill_consolidate"]["unconsolidated_lessons"], 0);

    // 5. GET /api/v1/runs (fast bounded SQLite-only)
    let (status, fast_runs) =
        send_json(&state, Method::GET, "/api/v1/runs?limit=20", false, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fast_runs["total_runs"], 0);
    assert_eq!(fast_runs["active_runs"], 0);

    // 6. GET /api/v1/providers (read-only fallback)
    let (status, prov) = send_json(&state, Method::GET, "/api/v1/providers", false, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(prov["read_only"], true);

    // 7. POST /api/v1/evals/run refused in read-only mode (405)
    let (status, _) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        true,
        Some(json!({ "kind": "review_eval" })),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);

    cancel.cancel();
}

fn assert_positive_int(value: &Value, field: &str) {
    assert!(
        value.as_u64().is_some_and(|n| n > 0),
        "expected `{field}` to be a positive integer, got {value}"
    );
}

/// Asserts every `builder_watcher` field `plugin/shared/contracts.ts` requires.
fn assert_builder_watcher_contract(watcher: &Value) {
    let config = &watcher["config"];
    assert!(config["enabled"].is_boolean(), "enabled: {watcher}");
    assert!(
        matches!(config["mode"].as_str(), Some("shadow" | "remediate")),
        "mode: {watcher}"
    );
    for field in [
        "tripwire_interval_secs",
        "audit_interval_secs",
        "anomaly_cooldown_secs",
        "max_remediations_per_hour",
        "max_issues_per_day",
    ] {
        assert_positive_int(&config[field], field);
    }
    for field in ["provider", "model"] {
        assert!(
            config[field].is_null() || config[field].is_string(),
            "{field}: {watcher}"
        );
    }
    assert!(watcher["recent_runs"].is_array(), "recent_runs: {watcher}");
    assert!(
        watcher["active_escalations"].is_array(),
        "active_escalations: {watcher}"
    );
}

#[tokio::test]
async fn fresh_database_schedule_snapshot_satisfies_plugin_contract() {
    // No seeding at all: zero `settings` rows.
    let (_tmp, state, _write_db, cancel) = setup_app(false).await;

    let (status, sched) = send_json(&state, Method::GET, "/api/v1/schedule", false, None).await;
    assert_eq!(status, StatusCode::OK, "{sched}");

    assert!(sched["observed_at"].is_string(), "{sched}");
    assert_eq!(sched["read_only"], true);
    assert_eq!(sched["controller_live"], false);
    assert!(sched["health_message"].is_string(), "{sched}");
    assert!(
        sched.get("worker_ready").is_none_or(Value::is_boolean),
        "{sched}"
    );

    let schedule = &sched["schedule"];
    assert_eq!(schedule["enabled"], false);
    assert!(
        schedule["hour"].as_u64().is_some_and(|h| h <= 23),
        "{sched}"
    );
    assert!(
        schedule["minute"].as_u64().is_some_and(|m| m <= 59),
        "{sched}"
    );
    assert!(schedule["last"].is_null(), "{sched}");

    let watcher = &sched["builder_watcher"];
    assert_builder_watcher_contract(watcher);
    // The fresh-database fallback must be the controller's canonical default.
    assert_eq!(
        watcher["config"],
        serde_json::to_value(order_up_controller::builder_watcher::BuilderWatcherConfig::default())
            .unwrap()
    );
    assert_eq!(watcher["recent_runs"], json!([]));
    assert_eq!(watcher["active_escalations"], json!([]));

    let skill = &sched["skill_consolidate"];
    for field in [
        "unconsolidated_lessons",
        "repeat_violations",
        "deterministic_candidates",
    ] {
        assert_eq!(skill[field], 0, "{field}: {sched}");
    }

    cancel.cancel();
}

#[tokio::test]
async fn partial_builder_watcher_row_is_completed_with_canonical_defaults() {
    let (_tmp, state, write_db, cancel) = setup_app(false).await;

    // A row persisted before the anomaly/remediation/issue budget fields existed.
    write_db
        .set_setting(
            "builder_watcher".to_owned(),
            json!({
                "config": {
                    "enabled": true,
                    "mode": "remediate",
                    "tripwire_interval_secs": 600,
                    "audit_interval_secs": 7200
                },
                "last_status": "clean"
            }),
        )
        .await
        .unwrap();

    let (status, sched) = send_json(&state, Method::GET, "/api/v1/schedule", false, None).await;
    assert_eq!(status, StatusCode::OK, "{sched}");
    let watcher = &sched["builder_watcher"];
    assert_builder_watcher_contract(watcher);
    assert_eq!(watcher["config"]["enabled"], true);
    assert_eq!(watcher["config"]["mode"], "remediate");
    assert_eq!(watcher["config"]["tripwire_interval_secs"], 600);
    assert_eq!(watcher["config"]["audit_interval_secs"], 7200);
    assert_eq!(watcher["config"]["anomaly_cooldown_secs"], 1_800);
    assert_eq!(watcher["config"]["max_remediations_per_hour"], 3);
    assert_eq!(watcher["config"]["max_issues_per_day"], 4);
    assert_eq!(watcher["last_status"], "clean");

    cancel.cancel();
}

async fn eval_preflight(state: &AppState, local: bool) -> Value {
    let (status, body) =
        send_json(state, Method::GET, "/api/v1/evals/preflight", local, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

#[tokio::test]
async fn preflight_matches_write_guard_and_rejects_remote_bundles_without_launching() {
    let (tmp, mut state, db, cancel) = setup_app(true).await;
    assert_eq!(
        eval_preflight(&state, true).await["review_eval_blocker"],
        "controller_disabled"
    );
    assert_eq!(
        eval_preflight(&state, false).await["review_eval_blocker"],
        "write_access_required"
    );
    state.api_write_token = Some("test-token".into());
    assert_eq!(
        eval_preflight(&state, true).await["review_eval_blocker"],
        "write_access_required"
    );
    state.api_write_token = None;

    let config = serde_json::from_value(json!({
        "state": tmp.path().join("remote"),
        "runtime": "remote",
        "owner": "example",
        "repositories": {"order-up": tmp.path().join("never-open-this")}
    }))
    .unwrap();
    let deps =
        order_up_controller::ControllerDeps::production(config, Arc::new(db.clone())).unwrap();
    state.controller = Some(Arc::new(order_up_controller::Controller::new(deps)));
    let ready = eval_preflight(&state, true).await;
    assert_eq!(ready["actor"], "owner");
    assert_eq!(ready["reviewer_suite"], "reviewer-eval-v1");
    assert!(ready["reviewer_cases"].as_u64().unwrap() > 0);
    assert_eq!(ready.get("review_eval_blocker"), Some(&Value::Null));
    assert!(ready["benchmark_suites"].as_u64().unwrap() > 0);
    assert_eq!(ready["benchmark_verifier"], "forge-ci");
    assert_eq!(ready["benchmark_blocker"], "remote_bundle_unsupported");
    let (status, response) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        true,
        Some(json!({"kind":"benchmark", "suite_slug":"order-up-core", "target_id":"order-up"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert!(response["error"].as_str().unwrap().contains("bundles"));
    let (_, history) = send_json(&state, Method::GET, "/api/v1/evals/runs", false, None).await;
    assert_eq!(history["runs"], json!([]));

    db.set_setting(
        "execution_hold".to_owned(),
        json!({"enabled":true, "reason":"private note"}),
    )
    .await
    .unwrap();
    let held = eval_preflight(&state, true).await;
    assert_eq!(held["review_eval_blocker"], "execution_hold");
    assert_eq!(held["benchmark_blocker"], "execution_hold");
    assert!(!held.to_string().contains("private note"));
    state.writer = None;
    assert_eq!(
        eval_preflight(&state, true).await["review_eval_blocker"],
        "read_only"
    );
    cancel.cancel();
}

#[tokio::test]
async fn launch_eval_run_enforces_local_csrf_guard_and_controller_availability() {
    let (_tmp, state, _write_db, cancel) = setup_app(true).await;

    // Without X-Order-Up-Local header -> 403 Forbidden.
    let (status, _) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        false,
        Some(json!({ "kind": "review_eval" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // With header, but no controller attached -> 503 Service Unavailable.
    let (status, body) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        true,
        Some(json!({ "kind": "review_eval" })),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body["error"].as_str().unwrap().contains("Controller"));

    cancel.cancel();
}

async fn assert_provider_denial(state: &AppState, run_id: &str) {
    use order_up_controller::controller::EvalBlocker;
    // The permit is released after the terminal write. Avoid racing the next
    // POST against the supervisor between committing the row and dropping it.
    let controller = state.controller.as_ref().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while controller.eval_blocker().await.unwrap() == Some(EvalBlocker::RunInProgress) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("eval supervisor did not release the permit");
    let (status, detail) = send_json(
        state,
        Method::GET,
        &format!("/api/v1/evals/runs/{run_id}"),
        false,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["run"]["status"], "failed", "{detail}");
    assert_eq!(
        detail["run"]["error_message"],
        "Paseo provider nonexistent-test-provider is unavailable or disabled"
    );
    assert_eq!(detail["trials"], json!([]));
}

#[tokio::test]
async fn controller_backed_evals_schedule_and_providers_http_lifecycle() {
    let (tmp, mut state, write_db, cancel) = setup_app(true).await;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();

    // An empty in-memory Buzz provider list gives deterministic provider denial.
    // No Paseo discovery subprocess or real relay can run in this test.
    let mut cfg: order_up_controller::ControllerConfig = serde_json::from_value(json!({
        "state": tmp.path().join("controller-state"),
        "runtime": "remote",
        "owner": "example",
        "buzz": {
            "cli_path": tmp.path().join("unused-buzz"),
            "channel_id": "00000000-0000-4000-8000-000000000001",
            "agents": {}
        },
        "projects_file": repo_root.join("kitchen").join("projects.toml"),
    }))
    .unwrap();
    cfg.github_write_enabled = false;
    let deps =
        order_up_controller::ControllerDeps::production(cfg, Arc::new(write_db.clone())).unwrap();
    let controller = Arc::new(order_up_controller::Controller::new(deps));
    state.controller = Some(controller);

    // 1. Controller-backed GET /api/v1/schedule returns a real boolean worker_ready.
    let (status, sched) = send_json(&state, Method::GET, "/api/v1/schedule", false, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        sched["worker_ready"].is_boolean(),
        "expected boolean worker_ready when controller attached: {sched}"
    );

    // 2. Controller-backed GET /api/v1/providers returns read_only=false and agent fields.
    let (status, prov) = send_json(
        &state,
        Method::GET,
        "/api/v1/providers?refresh=false",
        false,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(prov["read_only"], false);
    assert!(prov["agents"]["order"].is_array());
    assert!(prov["agents"]["review_models"].is_object());

    // 3. Invalid review_eval case_id -> 400 Bad Request.
    let (status, bad) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        true,
        Some(json!({
            "kind": "review_eval",
            "baseline_provider": "codex",
            "baseline_model": "gpt-5.4",
            "challenger_provider": "claude",
            "challenger_model": "claude-sonnet-4-6",
            "case_id": "nonexistent-case"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");

    // 4. Unconfigured benchmark target_id -> 400 Bad Request (no arbitrary path execution).
    let (status, bad_bench) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        true,
        Some(json!({
            "kind": "benchmark",
            "suite_slug": "order-up-core",
            "target_id": "not-registered"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_bench}");

    // 5. Execution hold blocks launch with 409 Conflict.
    write_db
        .set_setting(
            "execution_hold".to_owned(),
            json!({ "enabled": true, "reason": "builder maintenance" }),
        )
        .await
        .unwrap();
    let (status, held) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        true,
        Some(json!({
            "kind": "review_eval",
            "baseline_provider": "codex",
            "baseline_model": "gpt-5.4",
            "challenger_provider": "claude",
            "challenger_model": "claude-sonnet-4-6",
            "case_id": "descriptive-parameter",
            "repeats": 1
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{held}");
    write_db
        .delete_setting("execution_hold".to_owned())
        .await
        .unwrap();

    // 6. Valid POST /api/v1/evals/run returns 202 Accepted, transitions to terminal state,
    //    and releases the single-flight permit for subsequent launches.
    //    Uses an unregistered test provider name so no live Paseo agent is ever spawned.
    let launch_body = json!({
        "kind": "review_eval",
        "baseline_provider": "nonexistent-test-provider",
        "baseline_model": "test-model-a",
        "challenger_provider": "nonexistent-test-provider",
        "challenger_model": "test-model-b",
        "case_id": "descriptive-parameter",
        "repeats": 1
    });
    let (status, accepted) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        true,
        Some(launch_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    let run_id = accepted["id"].as_str().unwrap().to_owned();
    assert_eq!(accepted["status"], "running");

    assert_provider_denial(&state, &run_id).await;

    // Follow-up launch succeeds (proving single-flight permit recovered after terminal write).
    let (status2, accepted2) = send_json(
        &state,
        Method::POST,
        "/api/v1/evals/run",
        true,
        Some(launch_body.clone()),
    )
    .await;
    assert_eq!(status2, StatusCode::ACCEPTED, "{accepted2}");
    let run_id2 = accepted2["id"].as_str().unwrap().to_owned();
    assert_provider_denial(&state, &run_id2).await;

    // 7. A misplaced local reservation helper blocks hosted launches without running.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let slot_script = tmp.path().join("builder-slot-reserved.sh");
        let marker = tmp.path().join("helper-ran");
        std::fs::write(
            &slot_script,
            format!("#!/bin/sh\n: > '{}'\nexit 75\n", marker.display()),
        )
        .unwrap();
        std::fs::set_permissions(&slot_script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut reserved_cfg: order_up_controller::ControllerConfig =
            serde_json::from_value(json!({
                "state": tmp.path().join("controller-state-reserved"),
                "runtime": "remote",
                "owner": "example",
                "projects_file": repo_root.join("kitchen").join("projects.toml"),
                "builder_slot_helper": slot_script,
            }))
            .unwrap();
        reserved_cfg.github_write_enabled = false;
        let rdeps = order_up_controller::ControllerDeps::production(
            reserved_cfg,
            Arc::new(write_db.clone()),
        )
        .unwrap();
        state.controller = Some(Arc::new(order_up_controller::Controller::new(rdeps)));
        assert_eq!(
            eval_preflight(&state, true).await["review_eval_blocker"],
            "remote_builder_helper"
        );
        let (st_res, body_res) = send_json(
            &state,
            Method::POST,
            "/api/v1/evals/run",
            true,
            Some(launch_body),
        )
        .await;
        assert_eq!(st_res, StatusCode::CONFLICT, "{body_res}");
        assert!(!marker.exists());
        assert!(body_res["error"].as_str().unwrap().contains("reserved"));
    }

    cancel.cancel();
}
