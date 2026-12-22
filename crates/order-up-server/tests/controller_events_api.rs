use std::collections::HashMap;
use std::path::Path;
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
use sole_writer::Writer;
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn open_app(db_path: &Path, tmp_dir: &Path) -> (axum::Router, OrderUpWriteDb, Writer) {
    open_app_with_units(
        db_path,
        tmp_dir,
        Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
    )
    .await
}

async fn open_app_with_units(
    db_path: &Path,
    tmp_dir: &Path,
    units: Units,
) -> (axum::Router, OrderUpWriteDb, Writer) {
    open_with_router(db_path, tmp_dir, units, router).await
}

async fn open_with_router(
    db_path: &Path,
    tmp_dir: &Path,
    units: Units,
    build: fn(AppState) -> axum::Router,
) -> (axum::Router, OrderUpWriteDb, Writer) {
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(db_path, 32, Some(metrics.clone()))
        .await
        .unwrap();
    write_db
        .mutations()
        .clock()
        .pin(Some(datetime!(2026-12-15 18:00:00 UTC)));

    let builder = Arc::new(BuilderConfig {
        home: tmp_dir.to_path_buf(),
        policy: tmp_dir.join("missing-policy.toml"),
        units,
        host: None,
        now: Some(1_797_357_600.0),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });

    let projects = tmp_dir.join("projects.toml");
    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: projects.is_file().then_some(projects),
        fallback_registry: ProjectRegistry::default(),
        limits: Limits::default(),
        live_environments: vec!["staging".to_owned()],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: None,
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-15 18:00:00 UTC)),
        metrics,
    });

    (build(state), write_db, writer)
}

async fn send(app: &axum::Router, req: Request<Body>) -> (StatusCode, Value) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, body)
}

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

fn post_owner_json(uri: &str, payload: &Value) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap()
}

fn post_bearer_json(host: &str, uri: &str, token: &str, payload: &Value) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(header::HOST, host)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap()
}

fn get_loopback(uri: &str) -> Request<Body> {
    Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap()
}

async fn fetch_kitchen_id(app: &axum::Router) -> String {
    let (status, body) = send(app, get_loopback("/api/v1/kitchen")).await;
    assert_eq!(status, StatusCode::OK, "kitchen body={body}");
    assert_eq!(body["schema_version"], 1);
    body["kitchen_id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn kitchen_identity_and_health_expose_stable_uuid_across_restart() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");

    let (app1, _db1, writer1) = open_app(&db_path, tmp.path()).await;
    let kid1 = fetch_kitchen_id(&app1).await;
    let parsed = uuid::Uuid::parse_str(&kid1).expect("kitchen_id must be a UUID");
    assert_eq!(parsed.get_version_num(), 4);

    // `/api/v1/health` includes additive `kitchen_id` without breaking existing fields.
    let (status, health) = send(&app1, get_loopback("/api/v1/health")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["kitchen_id"].as_str(), Some(kid1.as_str()));
    assert!(health.get("scheduling").is_some());
    close_writer(writer1).await;

    // Reopen DB (restart) -> exact same kitchen_id.
    let (app2, _db2, writer2) = open_app(&db_path, tmp.path()).await;
    let kid2 = fetch_kitchen_id(&app2).await;
    assert_eq!(kid1, kid2);
    close_writer(writer2).await;
}

#[tokio::test]
async fn scoped_auth_rejects_wrong_kitchen_repo_observer_run_and_bad_schema_with_zero_writes() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&db_path, tmp.path()).await;
    let kid = fetch_kitchen_id(&app).await;

    // Mint a `gate`-scoped token for `tee8z/order-up` and `run-1`.
    let (status, minted) = send(
        &app,
        post_owner_json(
            "/api/v1/events/tokens",
            &json!({
                "observer": "gate",
                "repo": "tee8z/order-up",
                "run_id": "run-1",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "minted={minted}");
    let token = minted["token"].as_str().unwrap().to_owned();

    // Observer bearer token cannot call owner-only token minting endpoint.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events/tokens",
            &token,
            &json!({ "observer": "verifier", "repo": "tee8z/order-up" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Wrong kitchen_id -> 403.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &token,
            &json!({
                "events": [{
                    "schema_version": 1,
                    "observer": "gate",
                    "kind": "start",
                    "source_event_id": "bad-kitchen",
                    "interval_id": "i-bad-k",
                    "kitchen_id": "00000000-0000-4000-8000-000000000000",
                    "repo": "tee8z/order-up",
                    "run_id": "run-1",
                    "source_time_ns": 1_000,
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Wrong repo -> 403.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &token,
            &json!({
                "events": [{
                    "schema_version": 1,
                    "observer": "gate",
                    "kind": "start",
                    "source_event_id": "bad-repo",
                    "interval_id": "i-bad-r",
                    "kitchen_id": kid,
                    "repo": "tee8z/other-repo",
                    "run_id": "run-1",
                    "source_time_ns": 1_000,
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Wrong observer role (`verifier` event sent with `gate` token) -> 403.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &token,
            &json!({
                "events": [{
                    "schema_version": 1,
                    "observer": "verifier",
                    "kind": "start",
                    "source_event_id": "bad-role",
                    "interval_id": "i-bad-o",
                    "kitchen_id": kid,
                    "repo": "tee8z/order-up",
                    "run_id": "run-1",
                    "source_time_ns": 1_000,
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Wrong run_id -> 403.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &token,
            &json!({
                "events": [{
                    "schema_version": 1,
                    "observer": "gate",
                    "kind": "start",
                    "source_event_id": "bad-run",
                    "interval_id": "i-bad-run",
                    "kitchen_id": kid,
                    "repo": "tee8z/order-up",
                    "run_id": "run-2",
                    "source_time_ns": 1_000,
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Unsupported schema_version: 99 -> 422.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &token,
            &json!({
                "events": [{
                    "schema_version": 99,
                    "observer": "gate",
                    "kind": "start",
                    "source_event_id": "bad-schema",
                    "interval_id": "i-bad-s",
                    "kitchen_id": kid,
                    "repo": "tee8z/order-up",
                    "run_id": "run-1",
                    "source_time_ns": 1_000,
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // Unknown bearer token -> 403 (even on loopback).
    let (status, _) = send(
        &app,
        post_bearer_json(
            "127.0.0.1:8741",
            "/api/v1/events",
            "oue_not_a_real_token",
            &json!({
                "events": [{
                    "schema_version": 1,
                    "observer": "gate",
                    "kind": "start",
                    "source_event_id": "bad-tok",
                    "interval_id": "i-bad-tok",
                    "kitchen_id": kid,
                    "repo": "tee8z/order-up",
                    "run_id": "run-1",
                    "source_time_ns": 1_000,
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // A valid prefix must never reach the writer when a later event is out of scope.
    let mixed = ["run-1", "run-2"].map(|run| {
        json!({
            "schema_version": 1, "observer": "gate", "kind": "start",
            "source_event_id": run, "interval_id": run, "kitchen_id": kid,
            "repo": "tee8z/order-up", "run_id": run, "source_time_ns": 1_000,
        })
    });
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &token,
            &json!(mixed),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Confirm ZERO DB writes occurred across all rejected requests.
    let event_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM controller_events")
        .fetch_one(db.readers())
        .await
        .unwrap();
    let interval_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM execution_intervals")
        .fetch_one(db.readers())
        .await
        .unwrap();
    assert_eq!(event_count, 0);
    assert_eq!(interval_count, 0);

    // Valid remote scoped event succeeds and never touches verification_receipts or land_queue.
    let (status, ack) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &token,
            &json!({
                "events": [{
                    "schema_version": 1,
                    "observer": "gate",
                    "kind": "start",
                    "source_event_id": "ok-1",
                    "interval_id": "i-ok-1",
                    "kitchen_id": kid,
                    "repo": "tee8z/order-up",
                    "run_id": "run-1",
                    "source_time_ns": 1_000,
                    "payload": { "runtime": "remote", "worker": "pod-1" }
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ack={ack}");
    assert_eq!(ack["accepted"], 1);

    let receipt_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM verification_receipts")
        .fetch_one(db.readers())
        .await
        .unwrap();
    let land_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM land_queue")
        .fetch_one(db.readers())
        .await
        .unwrap();
    assert_eq!(receipt_count, 0);
    assert_eq!(land_count, 0);

    close_writer(writer).await;
}

#[tokio::test]
async fn job_observation_ack_confirms_exact_storage_without_verification_authority() {
    let tmp = TempDir::new().unwrap();
    let (app, db, writer) = open_app(&tmp.path().join("runs.sqlite3"), tmp.path()).await;
    let kid = fetch_kitchen_id(&app).await;
    let point = |id: &str, observation: Value| {
        json!({
            "schema_version": 1, "observer": "gate", "kind": "point",
            "source_event_id": id, "kitchen_id": kid, "repo": "example/app",
            "run_id": "run-1", "attempt": 1, "source_time_ns": 1_000,
            "payload": {"job_observation": observation}
        })
    };
    let batch = json!([
        point(
            "1",
            json!({"kind": "heavy_gate_admission", "wait_ms": 7, "outcome": "admitted"})
        ),
        point(
            "2",
            json!({"kind": "runner_result", "runner": "check.a-1_b", "outcome": "failed", "duration_ms": 12})
        ),
        point(
            "3",
            json!({"kind": "work_split", "observed_ms": 0, "managed_ms": 12, "idle_ms": 0})
        )
    ]);
    let mut legacy = batch[0].clone();
    legacy["source_event_id"] = json!("4");
    legacy["payload"] = json!({"stage": "setup"});
    let (status, ack) = send(&app, post_owner_json("/api/v1/events", &json!([legacy]))).await;
    assert_eq!(status, StatusCode::OK);
    assert!(ack["events"][0].get("job_observation_stored").is_none());

    for expected in ["accepted", "duplicate"] {
        let (status, ack) = send(&app, post_owner_json("/api/v1/events", &batch)).await;
        assert_eq!(status, StatusCode::OK, "{ack}");
        let events = ack["events"].as_array().unwrap();
        assert_eq!(events.len(), 3);
        for event in events {
            assert_eq!(event["status"], expected);
            assert_eq!(event["job_observation_stored"], true);
        }
    }
    let mut changed = batch[1].clone();
    changed["payload"]["job_observation"]["duration_ms"] = json!(13);
    let (status, ack) = send(&app, post_owner_json("/api/v1/events", &json!([changed]))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ack["events"][0]["status"], "conflict");
    assert!(ack["events"][0].get("job_observation_stored").is_none());

    let stored: Vec<String> = sqlx::query_scalar(
        "SELECT payload_json FROM controller_events WHERE source_event_id != '4' ORDER BY source_event_id",
    )
    .fetch_all(db.readers())
    .await
    .unwrap();
    assert_eq!(stored.len(), 3);
    for (i, payload) in stored.iter().enumerate() {
        assert_eq!(
            serde_json::from_str::<Value>(payload).unwrap(),
            batch[i]["payload"]
        );
    }
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM controller_event_conflicts),
                (SELECT COUNT(*) FROM verification_receipts),
                (SELECT COUNT(*) FROM land_queue),
                (SELECT COUNT(*) FROM test_case_results)",
    )
    .fetch_one(db.readers())
    .await
    .unwrap();
    assert_eq!(counts, (1, 0, 0, 0));
    close_writer(writer).await;
}

#[tokio::test]
async fn replay_handles_duplicates_conflicts_out_of_order_late_events_and_restart() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&db_path, tmp.path()).await;
    let kid = fetch_kitchen_id(&app).await;

    // Out-of-order delivery: `end` arrives BEFORE `start`, plus claim, capacity, test_cases.
    let batch1 = json!({
        "events": [
            {
                "schema_version": 1,
                "observer": "verifier",
                "kind": "end",
                "source_event_id": "ev-end",
                "interval_id": "int-1",
                "kitchen_id": kid,
                "repo": "tee8z/order-up",
                "run_id": "run-replay",
                "attempt": 1,
                "source_time_ns": 20_000,
                "payload": {
                    "interval_kind": "verify",
                    "runtime": "remote",
                    "claim_uid": "claim-uid-1",
                    "claim_name": "sandbox-1",
                    "end_reason": "passed",
                    "measured_cpu_millis": 1500,
                    "test_cases": [
                        { "suite": "unit", "case_name": "test_a", "outcome": "passed", "duration_ms": 42 }
                    ],
                    "capacity": { "scope": "kitchen", "slots_total": 4, "slots_used": 1 }
                }
            },
            {
                "schema_version": 1,
                "observer": "verifier",
                "kind": "start",
                "source_event_id": "ev-start",
                "interval_id": "int-1",
                "kitchen_id": kid,
                "repo": "tee8z/order-up",
                "run_id": "run-replay",
                "attempt": 1,
                "source_time_ns": 10_000,
                "payload": {
                    "interval_kind": "verify",
                    "runtime": "remote",
                    "status": "queued",
                    "claim_uid": "claim-uid-1",
                    "worker": "node-a",
                    "requested_cpu_millis": 2000
                }
            },
            {
                "schema_version": 1,
                "observer": "verifier",
                "kind": "heartbeat",
                "source_event_id": "ev-late-hb",
                "interval_id": "int-1",
                "kitchen_id": kid,
                "repo": "tee8z/order-up",
                "run_id": "run-replay",
                "attempt": 1,
                "source_time_ns": 25_000,
                "payload": {
                    "status": "active",
                    "end_reason": "must_not_overwrite"
                }
            }
        ]
    });
    let (status, ack1) = send(&app, post_owner_json("/api/v1/events", &batch1)).await;
    assert_eq!(status, StatusCode::OK, "ack1={ack1}");
    assert_eq!(ack1["accepted"], 3);
    assert_eq!(ack1["duplicates"], 0);
    assert_eq!(ack1["conflicts"], 0);

    // Duplicate + conflicting duplicate in one batch.
    let batch2 = json!({
        "events": [
            batch1["events"][0].clone(),
            {
                "schema_version": 1,
                "observer": "verifier",
                "kind": "start",
                "source_event_id": "ev-start",
                "interval_id": "int-1",
                "kitchen_id": kid,
                "repo": "tee8z/order-up",
                "run_id": "run-replay",
                "attempt": 1,
                "source_time_ns": 10_000,
                "payload": { "worker": "node-CONFLICT" }
            }
        ]
    });
    let (status, ack2) = send(&app, post_owner_json("/api/v1/events", &batch2)).await;
    assert_eq!(status, StatusCode::OK, "ack2={ack2}");
    assert_eq!(ack2["accepted"], 0);
    assert_eq!(ack2["duplicates"], 1);
    assert_eq!(ack2["conflicts"], 1);

    // Verify conflict row recorded and original interval preserved without terminal regression.
    let conflict_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM controller_event_conflicts")
        .fetch_one(db.readers())
        .await
        .unwrap();
    assert_eq!(conflict_count, 1);

    let (started, finished, last_obs, end_reason, rank, worker): (
        i64,
        Option<i64>,
        i64,
        Option<String>,
        i64,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT started_at_ns, finished_at_ns, last_observed_at_ns, end_reason, status_rank, worker
         FROM execution_intervals WHERE interval_id = 'int-1'",
    )
    .fetch_one(db.readers())
    .await
    .unwrap();
    assert_eq!(started, 10_000);
    assert_eq!(finished, Some(20_000));
    assert_eq!(last_obs, 25_000);
    assert_eq!(end_reason.as_deref(), Some("passed"));
    assert_eq!(rank, 20);
    assert_eq!(worker.as_deref(), Some("node-a"));

    close_writer(writer).await;

    // Simulated disconnect & restart: replay batch1 -> all 3 duplicates, zero inflation.
    let (app2, db2, writer2) = open_app(&db_path, tmp.path()).await;
    let (status, ack_replay) = send(&app2, post_owner_json("/api/v1/events", &batch1)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ack_replay["accepted"], 0);
    assert_eq!(ack_replay["duplicates"], 3);
    assert_eq!(ack_replay["conflicts"], 0);

    let event_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM controller_events")
        .fetch_one(db2.readers())
        .await
        .unwrap();
    let claim_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM worker_claims")
        .fetch_one(db2.readers())
        .await
        .unwrap();
    let cap_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM capacity_samples")
        .fetch_one(db2.readers())
        .await
        .unwrap();
    let test_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM test_case_results")
        .fetch_one(db2.readers())
        .await
        .unwrap();
    assert_eq!(event_count, 3);
    assert_eq!(claim_count, 1);
    assert_eq!(cap_count, 1);
    assert_eq!(test_count, 1);

    close_writer(writer2).await;
}

#[tokio::test]
async fn redaction_strips_secrets_prompts_env_and_tokens() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&db_path, tmp.path()).await;
    let kid = fetch_kitchen_id(&app).await;

    let (status, _) = send(
        &app,
        post_owner_json(
            "/api/v1/events",
            &json!({
                "events": [{
                    "schema_version": 1,
                    "observer": "agent",
                    "kind": "start",
                    "source_event_id": "redact-1",
                    "interval_id": "int-redact",
                    "kitchen_id": kid,
                    "repo": "tee8z/order-up",
                    "source_time_ns": 1_000,
                    "payload": {
                        "env": { "SECRET_KEY": "supersecret" },
                        "prompt": "raw system prompt contents",
                        "logs": "unrestricted log dump",
                        "message": "GITHUB_TOKEN=ghp_1234567890abcdef1234 Authorization: Bearer tok.secret https://bob:pw@git.example/r"
                    }
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let stored: String = sqlx::query_scalar(
        "SELECT payload_json FROM controller_events WHERE source_event_id = 'redact-1'",
    )
    .fetch_one(db.readers())
    .await
    .unwrap();
    for forbidden in [
        "supersecret",
        "raw system prompt",
        "unrestricted log",
        "ghp_1234567890abcdef1234",
        "tok.secret",
        "bob:pw",
    ] {
        assert!(
            !stored.contains(forbidden),
            "{forbidden} leaked in {stored}"
        );
    }
    assert!(stored.contains("[REDACTED]"));

    close_writer(writer).await;
}

#[tokio::test]
async fn interval_range_query_unclamped_edges_states_and_parallel_durations() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (app, _db, writer) = open_app(&db_path, tmp.path()).await;
    let kid = fetch_kitchen_id(&app).await;

    let ten_min: i64 = 10 * 60 * 1_000_000_000;
    let base: i64 = 1_797_350_000_000_000_000;

    // 1. Parent [base, base + 10m] + two parallel children [base, base + 10m].
    // 2. Left-crossing interval [base - 5m, base + 2m] and right-crossing [base + 8m, base + 15m].
    // 3. Open vs stale intervals (server fixed_now is 2026-12-15 18:00:00Z = 1_797_357_600s).
    let now_ns: i64 = 1_797_357_600_000_000_000;
    let events = json!({
        "events": [
            { "schema_version": 1, "observer": "controller", "kind": "start", "source_event_id": "p-s", "interval_id": "parent", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-par", "source_time_ns": base },
            { "schema_version": 1, "observer": "controller", "kind": "end",   "source_event_id": "p-e", "interval_id": "parent", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-par", "source_time_ns": base + ten_min },
            { "schema_version": 1, "observer": "agent",      "kind": "start", "source_event_id": "c1-s", "interval_id": "child-1", "parent_interval_id": "parent", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-par", "source_time_ns": base },
            { "schema_version": 1, "observer": "agent",      "kind": "end",   "source_event_id": "c1-e", "interval_id": "child-1", "parent_interval_id": "parent", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-par", "source_time_ns": base + ten_min },
            { "schema_version": 1, "observer": "agent",      "kind": "start", "source_event_id": "c2-s", "interval_id": "child-2", "parent_interval_id": "parent", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-par", "source_time_ns": base },
            { "schema_version": 1, "observer": "agent",      "kind": "end",   "source_event_id": "c2-e", "interval_id": "child-2", "parent_interval_id": "parent", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-par", "source_time_ns": base + ten_min },

            { "schema_version": 1, "observer": "gate", "kind": "start", "source_event_id": "l-s", "interval_id": "left-cross",  "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-edge", "source_time_ns": base - 5_000 },
            { "schema_version": 1, "observer": "gate", "kind": "end",   "source_event_id": "l-e", "interval_id": "left-cross",  "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-edge", "source_time_ns": base + 2_000 },
            { "schema_version": 1, "observer": "gate", "kind": "start", "source_event_id": "r-s", "interval_id": "right-cross", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-edge", "source_time_ns": base + 8_000 },
            { "schema_version": 1, "observer": "gate", "kind": "end",   "source_event_id": "r-e", "interval_id": "right-cross", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-edge", "source_time_ns": base + 20_000 },

            { "schema_version": 1, "observer": "gate", "kind": "start", "source_event_id": "open-s",  "interval_id": "open-int",  "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-state", "source_time_ns": now_ns - 1_000_000_000 },
            { "schema_version": 1, "observer": "gate", "kind": "start", "source_event_id": "stale-s", "interval_id": "stale-int", "kitchen_id": kid, "repo": "tee8z/order-up", "run_id": "r-state", "source_time_ns": now_ns - 1_000_000_000_000 }
        ]
    });
    let (status, ack) = send(&app, post_owner_json("/api/v1/events", &events)).await;
    assert_eq!(status, StatusCode::OK, "ack={ack}");

    // Parallel durations: two 10m tasks under a 10m parent = 10m wall-clock, 20m leaf cumulative.
    let (status, par) = send(
        &app,
        get_loopback(&format!(
            "/api/v1/intervals?from_ns={base}&to_ns={}&run_id=r-par",
            base + ten_min
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "par={par}");
    assert_eq!(par["total"], 3);
    assert_eq!(par["omitted"], 0);
    assert_eq!(par["wall_clock_ns"], ten_min);
    assert_eq!(par["leaf_cumulative_ns"], 2 * ten_min);

    // Crossing edges returned unclamped; limit=1 reports total=2, omitted=1.
    let (status, edges) = send(
        &app,
        get_loopback(&format!(
            "/api/v1/intervals?from_ns={base}&to_ns={}&run_id=r-edge",
            base + 10_000
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "edges={edges}");
    assert_eq!(edges["total"], 2);
    let list = edges["intervals"].as_array().unwrap();
    assert_eq!(list[0]["interval_id"], "left-cross");
    assert_eq!(list[0]["started_at_ns"], base - 5_000);
    assert_eq!(list[1]["interval_id"], "right-cross");
    assert_eq!(list[1]["finished_at_ns"], base + 20_000);

    let (status, limited) = send(
        &app,
        get_loopback(&format!(
            "/api/v1/intervals?from_ns={base}&to_ns={}&run_id=r-edge&limit=1",
            base + 10_000
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(limited["total"], 2);
    assert_eq!(limited["omitted"], 1);
    assert_eq!(limited["intervals"].as_array().unwrap().len(), 1);

    // Open vs stale distinction.
    let (status, states) = send(
        &app,
        get_loopback(&format!(
            "/api/v1/intervals?from_ns={}&to_ns={now_ns}&run_id=r-state",
            now_ns - 2_000_000_000_000
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "states={states}");
    let by_id: HashMap<&str, &str> = states["intervals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["interval_id"].as_str().unwrap(),
                r["state"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(by_id.get("open-int"), Some(&"open"));
    assert_eq!(by_id.get("stale-int"), Some(&"stale"));

    close_writer(writer).await;
}

#[tokio::test]
async fn remote_builder_replays_nodes_and_bounds_pages_and_wire_frames() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("remote.sqlite3");
    let home = tmp.path().join("absent-home");
    let (app, db, writer) = open_app_with_units(&db_path, &home, Units::Remote).await;
    let kitchen = fetch_kitchen_id(&app).await;
    let now = datetime!(2026-12-15 18:00:00 UTC).unix_timestamp_nanos() as i64;
    let (_, empty) = send(&app, get_loopback("/builder/api/board.json")).await;
    assert_eq!(empty["remote"]["coverage"], "missing");
    assert_eq!(empty["remote"]["capacity"]["coverage"], "missing");
    assert!(empty.get("layout").is_none());

    let event = |i: usize, kind: &str, at: i64, payload: Value| {
        json!({
            "schema_version": 1, "observer": "controller", "kind": kind,
            "source_event_id": format!("{kind}-{i}"), "interval_id": format!("interval-{i}"),
            "kitchen_id": kitchen, "repo": "example/demo", "source_time_ns": at, "payload": payload
        })
    };
    let start = event(
        0,
        "start",
        now - 600_000_000_000,
        json!({
            "runtime":"remote","interval_kind":"verify","worker":"pod-0",
            "node_name":"node-zero","claim_uid":"uid-0",
            "capacity":{"slots_total":8, "slots_used":0}
        }),
    );
    let (_, ack) = send(&app, post_owner_json("/api/v1/events", &json!([start]))).await;
    assert_eq!(ack["accepted"], 1, "{ack}");
    let (_, stale) = send(&app, get_loopback("/builder/api/board.json")).await;
    assert_eq!(stale["remote"]["coverage"], "stale");
    assert_eq!(stale["remote"]["workers"][0]["stale"], true);
    assert_eq!(stale["remote"]["capacity"]["slots_used"], 0);
    assert!(stale["remote"]["capacity"]["quota_mem_mib"].is_null());

    let end = event(
        0,
        "end",
        now,
        json!({"claim_uid":"uid-0","end_reason":"passed"}),
    );
    let (_, ack) = send(&app, post_owner_json("/api/v1/events", &json!([end]))).await;
    assert_eq!(ack["accepted"], 1);
    let (_, zero) = send(&app, get_loopback("/builder/api/board.json")).await;
    assert_eq!(zero["remote"]["coverage"], "fresh");
    assert_eq!(zero["remote"]["total"], 0);
    assert_eq!(zero["remote"]["capacity"]["coverage"], "stale");
    assert_eq!(zero["recent"][0]["ok"], true);
    let preserved: (String,String) = sqlx::query_as(
        "SELECT i.node_name,c.node_name FROM execution_intervals i JOIN worker_claims c USING(claim_uid)
         WHERE i.interval_id='interval-0' AND c.released_at_ns IS NOT NULL",
    ).fetch_one(db.readers()).await.unwrap();
    assert_eq!(preserved, ("node-zero".to_owned(), "node-zero".to_owned()));
    let timeline_url = format!(
        "/api/v1/timeline?from_ms={}&to_ms={}",
        now / 1_000_000 - 300_000,
        now / 1_000_000
    );
    let (status, history) = send(&app, get_loopback(&timeline_url)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(history["spans"][0]["node_name"], "node-zero");
    assert_eq!(history["spans"][0]["start_ms"], now / 1_000_000 - 600_000);
    assert_eq!(history["spans"][0]["end_ms"], now / 1_000_000);
    assert_eq!(history["sources"].as_array().unwrap().len(), 1);
    assert!(history["next_offset"].is_null());

    for batch in 0..40 {
        let events: Vec<_> = (1 + batch * 50..=50 + batch * 50)
            .map(|i| {
                let pending = i == 1;
                event(
                    i,
                    "start",
                    now,
                    json!({
                        "runtime":"remote","interval_kind":if pending {"provision"} else {"verify"},
                        "worker":format!("pod-{i}-{}", "🐈".repeat(200)),
                        "node_name":if pending {None} else {Some("node-a")},
                        "claim_uid":format!("uid-{i}"),"role":"verifier",
                        "queue_reason":if i==999 || pending {Some("waiting")} else {None}
                    }),
                )
            })
            .collect();
        let (_, ack) = send(&app, post_owner_json("/api/v1/events", &json!(events))).await;
        assert_eq!(ack["accepted"], 50, "{ack}");
    }

    let (_, first) = send(&app, get_loopback("/builder/api/board.json")).await;
    assert!(serde_json::to_vec(&first).unwrap().len() <= 256 * 1024);
    assert_eq!(first["remote"]["running"], 1999);
    assert_eq!(first["remote"]["provisioning"], 1);
    assert_eq!(first["remote"]["omitted"], 1976);
    assert!(first["remote"]["workers"][0]["node_name"].is_null());
    assert_eq!(first["remote"]["workers"][1]["node_degraded"], 1);
    let (_, second) = send(&app, get_loopback("/builder/api/board.json?offset=24")).await;
    assert_eq!(second["remote"]["total"], 2000);
    assert_eq!(second["remote"]["omitted"], 1976);
    let unique: std::collections::HashSet<_> = [&first, &second]
        .into_iter()
        .flat_map(|page| page["remote"]["workers"].as_array().unwrap())
        .map(|worker| worker["id"].as_str().unwrap())
        .collect();
    assert_eq!(unique.len(), 48);

    let resp = app
        .clone()
        .oneshot(get_loopback("/builder/api/events"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut stream = resp.into_body();
    let frame = stream.frame().await.unwrap().unwrap().into_data().unwrap();
    assert!(frame.len() <= 256 * 1024);
    let text = std::str::from_utf8(&frame).unwrap();
    assert!(text.contains("id: "));
    let data = text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(data).unwrap()["remote"],
        first["remote"]
    );
    let cursor = text
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .unwrap();
    drop(stream);
    let mut valid = get_loopback("/builder/api/events");
    valid
        .headers_mut()
        .insert("last-event-id", cursor.parse().unwrap());
    let resumed = app.clone().oneshot(valid).await.unwrap();
    assert_eq!(resumed.status(), StatusCode::OK);
    let mut stream = resumed.into_body();
    let ended = event(
        1,
        "end",
        now,
        json!({"claim_uid":"uid-1","end_reason":"passed"}),
    );
    let (_, ack) = send(&app, post_owner_json("/api/v1/events", &json!([ended]))).await;
    assert_eq!(ack["accepted"], 1);
    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), stream.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert!(frame.len() <= 256 * 1024);
    let frame = std::str::from_utf8(&frame).unwrap();
    let data = frame
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap();
    let updated: Value = serde_json::from_str(data).unwrap();
    assert_eq!(updated["remote"]["total"], 1999);
    let (_, poll) = send(&app, get_loopback("/api/v1/builder")).await;
    assert_eq!(poll["remote"], updated["remote"]);
    drop(stream);
    let mut expired = get_loopback("/builder/api/events");
    expired
        .headers_mut()
        .insert("last-event-id", cursor.parse().unwrap());
    assert_eq!(
        app.clone().oneshot(expired).await.unwrap().status(),
        StatusCode::GONE
    );
    assert!(!home.exists());
    close_writer(writer).await;
}

#[tokio::test]
async fn timeline_keeps_gate_times_and_slot_assignment_across_repository_filters() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path();
    let (app, _db, writer) = open_app(&home.join("gates.sqlite3"), home).await;
    let history = home.join(order_up_board::source::HISTORY_DIR);
    std::fs::create_dir_all(&history).unwrap();
    let now = datetime!(2026-12-15 18:00:00 UTC).unix_timestamp();
    let mut lines = Vec::new();
    for (i, repo) in ["org/alpha", "org/beta"].iter().enumerate() {
        let owner = format!("private-owner-{i}");
        let start = now - 100 + i as i64;
        lines.push(json!({"event":"queued","at":start,"owner":owner,"project":repo,"lane":"ordinary","order_up_run":"run-123","command":"private-command","cwd":"/private/tmp"}));
        lines.push(json!({"event":"admitted","at":start+5,"owner":owner}));
        lines.push(json!({"event":"finished","at":start+65,"owner":owner,"exit":1,"failed_tests":["failing_case"]}));
    }
    std::fs::write(
        history.join("2026-12-15.jsonl"),
        lines
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .unwrap();
    let url = format!(
        "/api/v1/timeline?from_ms={}&to_ms={}&repo=org%2Fbeta",
        (now - 97) * 1000,
        (now - 40) * 1000
    );
    let (status, body) = send(&app, get_loopback(&url)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["spans"].as_array().unwrap().len(), 2);
    let queue = &body["spans"][0];
    assert_eq!(queue["kind"], "queue");
    assert_eq!(queue["start_ms"], (now - 99) * 1000);
    let gate = &body["spans"][1];
    assert_eq!(gate["start_ms"], (now - 94) * 1000);
    assert_eq!(gate["end_ms"], (now - 34) * 1000);
    assert_eq!(gate["slot"], "Shared 2");
    assert_eq!(gate["failed_tests"][0], "failing_case");
    assert_eq!(gate["run_url"], "/runs/run%2D123");
    assert!(!body.to_string().contains("private"));
    for url in [
        "/api/v1/timeline?from_ms=0&to_ms=2764800000",
        "/api/v1/timeline?from_ms=7&to_ms=6",
        "/api/v1/timeline?from_ms=-1&to_ms=1",
    ] {
        assert_eq!(
            send(&app, get_loopback(url)).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    for route in ["/builder/", "/health"] {
        let (status, view) = send(&app, get_loopback(route)).await;
        assert_eq!(status, StatusCode::OK);
        let html = view.as_str().unwrap();
        assert!(html.contains("data-repository-timeline=\"/api/v1/timeline\""));
        assert!(html.contains("/assets/repository-timeline.js"));
        assert!(!html.contains("/api/v1/fleet/timeline"));
    }
    close_writer(writer).await;
}

#[tokio::test]
async fn direct_job_events_endpoint_authenticates_authorizes_commits_and_deduplicates() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&db_path, tmp.path()).await;
    let kid = fetch_kitchen_id(&app).await;

    // Mint a `gate`-scoped observer token for `tee8z/order-up` and `run-direct-1`.
    let (status, minted) = send(
        &app,
        post_owner_json(
            "/api/v1/events/tokens",
            &json!({
                "observer": "gate",
                "repo": "tee8z/order-up",
                "run_id": "run-direct-1",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "minted={minted}");
    let gate_token = minted["token"].as_str().unwrap().to_owned();

    // Also mint a `verifier`-scoped token to verify observer role enforcement.
    let (status, verifier_minted) = send(
        &app,
        post_owner_json(
            "/api/v1/events/tokens",
            &json!({
                "observer": "verifier",
                "repo": "tee8z/order-up",
                "run_id": "run-direct-1",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let verifier_token = verifier_minted["token"].as_str().unwrap().to_owned();

    let valid_batch = json!({
        "events": [
            {
                "scope": {
                    "kitchen": kid,
                    "run": "run-direct-1",
                    "session": "sess-1",
                    "attempt": "1",
                    "repository": "tee8z/order-up",
                    "project": "order-up"
                },
                "seq": 0,
                "kind": "runner_result",
                "payload": {
                    "kind": "runner_result",
                    "runner": "cargo-test",
                    "outcome": "passed",
                    "duration_ms": 420
                },
                "observed_at": "2026-12-18T12:00:00Z"
            },
            {
                "scope": {
                    "kitchen": kid,
                    "run": "run-direct-1",
                    "session": "sess-1",
                    "attempt": 1,
                    "project": "order-up"
                },
                "seq": 1,
                "kind": "work_split",
                "payload": {
                    "observed_ms": 120,
                    "managed_ms": 420,
                    "idle_ms": 30
                },
                "observed_at": 1_766_059_201
            }
        ]
    });

    // 1. Missing Authorization header -> 401 Unauthorized (even with X-Order-Up-Local).
    let (status, _) = send(&app, post_owner_json("/api/v1/job-events", &valid_batch)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 2. Wrong/unknown bearer token -> 401 Unauthorized.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            "oue_not_a_real_token",
            &valid_batch,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 3. Wrong run_id -> 403 Forbidden.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            &gate_token,
            &json!({
                "events": [{
                    "scope": {
                        "kitchen": kid,
                        "run": "run-other",
                        "session": "sess-1",
                        "attempt": "1",
                        "repository": "tee8z/order-up",
                        "project": "order-up"
                    },
                    "seq": 0,
                    "kind": "work_split",
                    "payload": { "observed_ms": 10, "managed_ms": 20, "idle_ms": 5 },
                    "observed_at": "2026-12-18T12:00:00Z"
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 4. Wrong repository -> 403 Forbidden.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            &gate_token,
            &json!({
                "events": [{
                    "scope": {
                        "kitchen": kid,
                        "run": "run-direct-1",
                        "session": "sess-1",
                        "attempt": "1",
                        "repository": "tee8z/other-repo",
                        "project": "other-repo"
                    },
                    "seq": 0,
                    "kind": "work_split",
                    "payload": { "observed_ms": 10, "managed_ms": 20, "idle_ms": 5 },
                    "observed_at": "2026-12-18T12:00:00Z"
                }]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 5. Wrong observer role (`verifier` token) -> 403 Forbidden.
    let (status, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            &verifier_token,
            &valid_batch,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Confirm ZERO writes occurred across all rejected requests.
    let count_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM controller_events")
        .fetch_one(db.readers())
        .await
        .unwrap();
    assert_eq!(count_before, 0);

    // 6. Valid scoped bearer token commits both job_observation rows.
    let (status, ack1) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            &gate_token,
            &valid_batch,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ack1={ack1}");
    assert_eq!(ack1["ok"], true);
    assert_eq!(ack1["accepted"], 2);
    assert_eq!(ack1["deduplicated"], 0);
    assert_eq!(ack1["acked_seqs"], json!([0, 1]));

    // 7. Replaying the same batch deduplicates cleanly by `(observer, source_event_id)`.
    let (status, ack2) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            &gate_token,
            &valid_batch,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ack2={ack2}");
    assert_eq!(ack2["ok"], true);
    assert_eq!(ack2["accepted"], 0);
    assert_eq!(ack2["deduplicated"], 2);
    assert_eq!(ack2["acked_seqs"], json!([0, 1]));

    // 8. Verify committed rows are aggregated by job_observations without touching verification_receipts.
    let totals = order_up_db::controller_events::summarize_job_observation_totals(db.readers())
        .await
        .unwrap();
    assert_eq!(totals.runner_results_total, 1);
    assert_eq!(totals.runners.len(), 1);
    assert_eq!(totals.runners[0].runner, "cargo-test");
    assert_eq!(totals.runners[0].outcome, "passed");
    assert_eq!(totals.runners[0].duration_ms, 420);
    assert_eq!(totals.work_split_samples, 1);
    assert_eq!(totals.work_split_observed_ms, 120);
    assert_eq!(totals.work_split_managed_ms, 420);
    assert_eq!(totals.work_split_idle_ms, 30);

    close_writer(writer).await;
}

#[tokio::test]
async fn job_events_listener_keeps_controls_private() {
    let tmp = TempDir::new().unwrap();
    let (app, db, writer) = open_with_router(
        &tmp.path().join("runs.db"),
        tmp.path(),
        Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        order_up_server::router::job_events_router,
    )
    .await;
    assert_eq!(send(&app, get_loopback("/")).await.0, StatusCode::NOT_FOUND);
    for path in [
        "/api/v1/rpc",
        "/api/v1/events/tokens",
        "/api/v1/job-events/bind-thread",
    ] {
        assert_eq!(
            send(&app, post_owner_json(path, &json!({}))).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            send(&app, get_loopback(path)).await.0,
            StatusCode::NOT_FOUND
        );
    }
    let path = "/api/v1/job-events";
    assert_eq!(
        send(&app, post_owner_json(path, &json!({}))).await.0,
        StatusCode::UNAUTHORIZED
    );
    for (host, expected) in [
        ("unknown.invalid", StatusCode::MISDIRECTED_REQUEST),
        ("order-up.lab.example", StatusCode::UNAUTHORIZED),
    ] {
        assert_eq!(
            send(&app, post_bearer_json(host, path, "invalid", &json!({})))
                .await
                .0,
            expected
        );
    }
    drop(app);
    drop(writer);
    drop(db);
}

#[tokio::test]
async fn scoped_observer_tokens_isolate_repos_reject_gate_test_cases_and_capacity_and_enforce_job_events_capability(
) {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&db_path, tmp.path()).await;
    let kid = fetch_kitchen_id(&app).await;

    let mint = |observer: &str, repo: &str, run_id: &str, extra: Value| {
        let mut body = json!({
            "observer": observer,
            "repo": repo,
            "run_id": run_id,
        });
        if let (Value::Object(b), Value::Object(e)) = (&mut body, extra) {
            b.extend(e);
        }
        post_owner_json("/api/v1/events/tokens", &body)
    };

    let (st, m_a) = send(&app, mint("gate", "acme/a", "run-a", json!({}))).await;
    assert_eq!(st, StatusCode::OK, "{m_a}");
    let tok_a = m_a["token"].as_str().unwrap().to_owned();

    let (st, m_b) = send(&app, mint("gate", "acme/b", "run-b", json!({}))).await;
    assert_eq!(st, StatusCode::OK, "{m_b}");
    let tok_b = m_b["token"].as_str().unwrap().to_owned();

    let (st, m_ver) = send(&app, mint("verifier", "acme/a", "run-a", json!({}))).await;
    assert_eq!(st, StatusCode::OK, "{m_ver}");
    let tok_ver = m_ver["token"].as_str().unwrap().to_owned();

    // 1. Observer::Gate cannot submit payload.test_cases or payload.capacity.
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_a,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "gate-tc-1",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-a",
                "source_time_ns": 1_700_000_000_000_000_100i64,
                "payload": { "test_cases": [{ "suite": "unit", "case_name": "spoof", "outcome": "failed" }] }
            }]),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);

    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_a,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "gate-cap-1",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-a",
                "source_time_ns": 1_700_000_000_000_000_200i64,
                "payload": { "capacity": { "scope": "kitchen", "slots_total": 999, "slots_used": 0 } }
            }]),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);

    // 2. Repo-scoped Verifier token cannot write kitchen-wide capacity either (403 Forbidden).
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_ver,
            &json!([{
                "schema_version": 1,
                "observer": "verifier",
                "kind": "point",
                "source_event_id": "ver-cap-1",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-a",
                "source_time_ns": 1_700_000_000_000_000_250i64,
                "payload": { "capacity": { "scope": "kitchen", "slots_total": 999, "slots_used": 0 } }
            }]),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. Cross-repository source_event_id squatting no longer conflicts across repos/runs.
    let (st_a, ack_a) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_a,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "job-event:run-b:1:0",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-a",
                "source_time_ns": 1_700_000_000_000_000_300i64,
                "payload": { "message": "repo-a" }
            }]),
        ),
    )
    .await;
    assert_eq!(st_a, StatusCode::OK, "{ack_a}");
    assert_eq!(ack_a["accepted"], 1);
    assert_eq!(ack_a["conflicts"], 0);

    let (st_b, ack_b) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_b,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "job-event:run-b:1:0",
                "kitchen_id": kid,
                "repo": "acme/b",
                "run_id": "run-b",
                "source_time_ns": 1_700_000_000_000_000_400i64,
                "payload": { "message": "repo-b" }
            }]),
        ),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK, "{ack_b}");
    assert_eq!(ack_b["accepted"], 1);
    assert_eq!(ack_b["conflicts"], 0);
    assert_ne!(
        ack_a["events"][0]["event_id"],
        ack_b["events"][0]["event_id"]
    );

    // 3b. Repo-scoped tokens cannot squat controller-internal `gh-` or `k8s-` IDs,
    //     and same-repo runs cannot close another run's execution interval.
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_a,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "start",
                "source_event_id": "squat-gh-id",
                "interval_id": "gh-squatted",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-a",
                "source_time_ns": 1_700_000_000_000_000_450i64,
                "payload": { "message": "squat" }
            }]),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, m_a2) = send(&app, mint("gate", "acme/a", "run-a2", json!({}))).await;
    assert_eq!(st, StatusCode::OK, "{m_a2}");
    let tok_a2 = m_a2["token"].as_str().unwrap().to_owned();
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_a,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "start",
                "source_event_id": "run-a-int-start",
                "interval_id": "int-same-repo-isolated",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-a",
                "source_time_ns": 1_700_000_000_000_000_460i64,
                "payload": { "worker": "w-a" }
            }]),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_a2,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "end",
                "source_event_id": "run-a2-int-end",
                "interval_id": "int-same-repo-isolated",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-a2",
                "source_time_ns": 1_700_000_000_000_000_470i64,
                "payload": { "end_reason": "hijacked" }
            }]),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let finished_ns: Option<i64> = sqlx::query_scalar(
        "SELECT finished_at_ns FROM execution_intervals WHERE interval_id = 'int-same-repo-isolated'",
    )
    .fetch_one(db.readers())
    .await
    .unwrap();
    assert!(
        finished_ns.is_none(),
        "run-a2 must not close run-a's execution interval in the same repo"
    );

    // 4. Direct-sandbox `job_events` token: invalid mint requests rejected, valid token rejected
    //    on /api/v1/events, attempt-pinned on /api/v1/job-events, and revocation leaves run-wide
    //    `events` tokens intact.
    let (st, _) = send(
        &app,
        mint(
            "gate",
            "acme/a",
            "run-direct-cap",
            json!({ "capability": "job_events", "ttl_seconds": 3600 }),
        ),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "job_events token without attempt must be rejected"
    );

    let (st, m_events_run) = send(&app, mint("gate", "acme/a", "run-direct-cap", json!({}))).await;
    assert_eq!(st, StatusCode::OK, "{m_events_run}");
    let tok_events_run = m_events_run["token"].as_str().unwrap().to_owned();

    let (st, m_job) = send(
        &app,
        mint(
            "gate",
            "acme/a",
            "run-direct-cap",
            json!({ "capability": "job_events", "attempt": 1, "ttl_seconds": 3600 }),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{m_job}");
    let tok_job = m_job["token"].as_str().unwrap().to_owned();

    // Rejected on POST /api/v1/events with 403.
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_job,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "disallowed-on-events",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-direct-cap",
                "attempt": 1,
                "source_time_ns": 1_700_000_000_000_000_500i64,
                "payload": { "message": "blocked" }
            }]),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Rejected on POST /api/v1/job-events for wrong attempt (attempt=2) with 403.
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            &tok_job,
            &json!({
                "events": [{
                    "scope": {
                        "kitchen": kid,
                        "run": "run-direct-cap",
                        "session": "sess-1",
                        "attempt": "2",
                        "repository": "acme/a",
                        "project": "demo"
                    },
                    "seq": 0,
                    "kind": "work_split",
                    "payload": { "observed_ms": 10, "managed_ms": 20, "idle_ms": 5 },
                    "observed_at": "2026-12-18T12:00:00Z"
                }]
            }),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Admitted on POST /api/v1/job-events for matching attempt=1.
    let valid_job_body = json!({
        "events": [{
            "scope": {
                "kitchen": kid,
                "run": "run-direct-cap",
                "session": "sess-1",
                "attempt": "1",
                "repository": "acme/a",
                "project": "demo"
            },
            "seq": 0,
            "kind": "work_split",
            "payload": { "observed_ms": 10, "managed_ms": 20, "idle_ms": 5 },
            "observed_at": "2026-12-18T12:00:00Z"
        }]
    });
    let (st, body) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            &tok_job,
            &valid_job_body,
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");

    // Revoking the run/attempt token invalidates ONLY the job_events token (401)
    // and preserves run-wide `events` tokens.
    let revoked = db
        .revoke_observer_tokens_for_run("run-direct-cap".to_owned(), Some(1))
        .await
        .unwrap();
    assert_eq!(revoked, 1);
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/job-events",
            &tok_job,
            &valid_job_body,
        ),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _) = send(
        &app,
        post_bearer_json(
            "order-up.lab.example",
            "/api/v1/events",
            &tok_events_run,
            &json!([{
                "schema_version": 1,
                "observer": "gate",
                "kind": "point",
                "source_event_id": "events-still-active",
                "kitchen_id": kid,
                "repo": "acme/a",
                "run_id": "run-direct-cap",
                "source_time_ns": 1_700_000_000_000_000_600i64,
                "payload": { "message": "still active" }
            }]),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    drop(app);
    drop(writer);
    drop(db);
}

const USAGE_SESSION: &str = "22000000-0000-4000-8000-000000000001";

async fn seed_remote_assignment(path: &Path, attempt: i64, session: &str) {
    seed_assignment_for_repo(path, attempt, session, "example/widgets").await
}

async fn seed_assignment_for_repo(path: &Path, attempt: i64, session: &str, repository: &str) {
    use sqlx::ConnectOptions;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .connect()
        .await
        .unwrap();
    sqlx::query(
        "INSERT OR IGNORE INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, created, updated, target_id)
         VALUES ('run-usage', 1, 'TEST-1', 'Usage', '', 'fp', 'coding', '2026-12-15', '2026-12-15', 'widgets')")
        .execute(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline)
         VALUES ('run-usage', ?, ?, 'base', '', 'provider-a', 'model-a', '{}', 0)")
        .bind(attempt).bind(session).execute(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, detail)
         VALUES ('run-usage', ?, 0, 'coder_assignment', ?)",
    )
    .bind(attempt)
    .bind(
        json!({"assignment_version":1,"coder":{"provider":"provider-a","model":"model-a"},
            "session":session,"role":"implement","job_usage":{
            "target_id":"widgets","project":"widgets","repository":repository
        }})
        .to_string(),
    )
    .execute(&mut conn)
    .await
    .unwrap();
}

fn direct_usage(kitchen: &str) -> Value {
    let body: Value = serde_json::from_str(include_str!("fixtures/turn-usage.json")).unwrap();
    json!({"events":[{"scope":{
        "kitchen": kitchen, "run":"run-usage", "attempt":"1", "session":USAGE_SESSION,
        "project":"widgets", "repository":"example/widgets"
    }, "seq": 0, "payload":body, "observed_at": "2026-12-15T17:59:00Z"}]})
}

async fn usage_token(app: &axum::Router, attempt: i64) -> String {
    usage_token_for_repo(app, attempt, "example/widgets").await
}

async fn usage_token_for_repo(app: &axum::Router, attempt: i64, repository: &str) -> String {
    let (status, token) = send(
        app,
        post_owner_json(
            "/api/v1/events/tokens",
            &json!({
                "observer":"gate", "repo":repository, "run_id":"run-usage",
                "attempt":attempt, "capability":"job_events", "ttl_seconds":3600
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{token}");
    token["token"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn direct_mixed_retry_after_lost_response_checks_body_scope_and_assignment() {
    use sqlx::ConnectOptions;
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&path, tmp.path()).await;
    seed_remote_assignment(&path, 1, USAGE_SESSION).await;
    let token = usage_token(&app, 1).await;
    let post = |batch: &Value| {
        post_bearer_json("order-up.lab.example", "/api/v1/job-events", &token, batch)
    };
    let mut batch = direct_usage(&fetch_kitchen_id(&app).await);
    let mut runner = batch["events"][0].clone();
    runner["payload"] = json!({"kind":"runner_result","runner":"cargo-test",
        "outcome":"passed","duration_ms":420});
    batch["events"][0]["seq"] = json!(1);
    batch["events"].as_array_mut().unwrap().insert(0, runner);
    let (status, ack) = send(&app, post(&batch)).await;
    assert_eq!(status, StatusCode::OK, "{ack}");
    assert_eq!(ack["accepted"], 2);
    let stored = || {
        sqlx::query_as::<_, (String, i64, String)>(
        "SELECT event_id, source_time_ns, payload_hash FROM controller_events ORDER BY event_id"
    ).fetch_all(db.readers())
    };
    let original = stored().await.unwrap();
    assert_eq!(original.len(), 2);

    // A lost HTTP response leaves both sequences pending. The next POST
    // stamps the entire batch with the new delivery time.
    for item in batch["events"].as_array_mut().unwrap() {
        item["observed_at"] = json!("2026-12-15T18:00:00Z");
    }
    let (status, retry) = send(&app, post(&batch)).await;
    assert_eq!(status, StatusCode::OK, "{retry}");
    assert_eq!(retry["acked_seqs"], json!([0, 1]), "{retry}");
    assert_eq!(retry["deduplicated"], 2);
    assert!(retry.get("conflicts").is_none());
    assert_eq!(stored().await.unwrap(), original);
    let totals = order_up_db::controller_events::summarize_job_observation_totals(db.readers())
        .await
        .unwrap();
    assert_eq!(totals.runner_results_total, 1);
    let tokens: i64 = sqlx::query_scalar("SELECT SUM(total_tokens) FROM session_usage")
        .fetch_one(db.readers())
        .await
        .unwrap();
    assert_eq!(tokens, 22);

    for (field, value, remaining) in [
        (
            "/events/0/payload",
            batch["events"][1]["payload"].clone(),
            1,
        ),
        ("/events/0/payload/duration_ms", json!(421), 1),
        ("/events/0/scope/project", json!("other"), 1),
        ("/events/0/scope/session", json!("other"), 1),
        ("/events/1/payload/cost_microusd", json!(0), 0),
    ] {
        let mut changed = batch.clone();
        *changed.pointer_mut(field).unwrap() = value;
        let (status, ack) = send(&app, post(&changed)).await;
        assert_eq!(status, StatusCode::OK, "{field} {ack}");
        assert_eq!(ack["acked_seqs"], json!([remaining]), "{field} {ack}");
        assert_eq!(ack["conflicts"], 1);
    }
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    sqlx::query("UPDATE coding_sessions SET model='different' WHERE run_id='run-usage'")
        .execute(&mut conn)
        .await
        .unwrap();
    let (_, ack) = send(&app, post(&batch)).await;
    assert_eq!(ack["acked_seqs"], json!([]), "{ack}");
    assert_eq!(ack["conflicts"], 2);
    assert_eq!(stored().await.unwrap(), original);
    close_writer(writer).await;
}

#[tokio::test]
async fn retried_initial_and_final_usage_charge_once_each_and_link_one_scored_turn() {
    use sqlx::ConnectOptions;

    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("runs.sqlite3");
    std::fs::write(
        tmp.path().join("projects.toml"),
        r#"version = 2
[targets.widgets]
name = "Widgets"
project = "TEST"
repository = "Acme/Widget"
branch = "main"
deployment = "Manual."
"#,
    )
    .unwrap();
    let (app, db, writer) = open_app(&path, tmp.path()).await;
    seed_assignment_for_repo(&path, 1, USAGE_SESSION, "Acme/Widget").await;
    let token = usage_token_for_repo(&app, 1, "Acme/Widget").await;
    let post = |batch: &Value| {
        post_bearer_json("order-up.lab.example", "/api/v1/job-events", &token, batch)
    };
    let mut batch = direct_usage(&fetch_kitchen_id(&app).await);
    // A lowercased event with its own matching token still cannot claim
    // the mixed-case assignment. Only trace identity checks normalize slugs.
    batch["events"][0]["scope"]["repository"] = json!("acme/widget");
    let other = usage_token_for_repo(&app, 1, "acme/widget").await;
    let wrong_case = post_bearer_json("order-up.lab.example", "/api/v1/job-events", &other, &batch);
    assert_eq!(send(&app, wrong_case).await.0, StatusCode::FORBIDDEN);
    batch["events"][0]["scope"]["repository"] = json!("Acme/Widget");
    for (seq, initial, charge) in [(0, true, 125_000), (1, false, 375_000)] {
        batch["events"][0]["seq"] = json!(seq);
        batch["events"][0]["payload"]["initial"] = json!(initial);
        batch["events"][0]["payload"]["cost_microusd"] = json!(charge);
        let (status, ack) = send(&app, post(&batch)).await;
        assert_eq!(status, StatusCode::OK, "{ack}");
        assert_eq!(ack["accepted"], 1);
        assert_eq!(ack["acked_seqs"], json!([seq]));
    }

    // The final response was lost. Only its transport timestamp changes.
    batch["events"][0]["observed_at"] = json!("2026-12-15T18:00:00Z");
    let (status, retry) = send(&app, post(&batch)).await;
    assert_eq!(status, StatusCode::OK, "{retry}");
    assert_eq!(retry["deduplicated"], 1);
    assert_eq!(retry["acked_seqs"], json!([1]));
    let charges: Vec<(bool, i64)> =
        sqlx::query_as("SELECT initial, cost_microusd FROM job_turn_usage ORDER BY initial DESC")
            .fetch_all(db.readers())
            .await
            .unwrap();
    assert_eq!(charges, [(true, 125_000), (false, 375_000)]);
    let totals: Vec<(i64, f64)> =
        sqlx::query_as("SELECT total_tokens, cost_usd FROM session_usage")
            .fetch_all(db.readers())
            .await
            .unwrap();
    assert_eq!(totals, [(44, 0.5)]);

    let mut events = Vec::new();
    for phase in ["quick", "verification", "regression-proof"] {
        for status in ["ok", "replayed"] {
            events.push(order_up_db::harness::RecordAttemptEventRequest {
                ts: None,
                source: "verifier".into(),
                kind: "stage_pass".into(),
                tool_name: Some(phase.into()),
                target: Some("private-stage".into()),
                status: Some(status.into()),
                summary: "private-stage".into(),
                digest: None,
                source_event_id: format!("verifier:{phase}:{status}"),
            });
        }
    }
    assert_eq!(
        db.append_attempt_events("run-usage".into(), 1, events)
            .await
            .unwrap(),
        6
    );
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    sqlx::raw_sql(
        "UPDATE runs SET stage='merged', pr_url='https://github.com/acme/widget/pull/1'
         WHERE id='run-usage';
         INSERT INTO post_run_quality_scores (id,target_id,repository,forge_authority,run_id,attempt,role,
            source_event,scorer_id,scorer_version,status,passing_score,passed,evidence_state,run_stage,created_at)
         VALUES ('grade','widgets','acme/widget','github.com','run-usage',1,'implement',
            'terminal:merged','efficiency','v1','scored',0.7,1,'complete','merged','2026-12-15T18:00:00Z');")
        .execute(&mut conn).await.unwrap();
    drop(conn);
    let (status, scores) = send(
        &app,
        get_loopback("/api/v1/quality-scores?repos=acme/widget&status=scored"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{scores}");
    let url = scores["scores"][0]["trace_url"].as_str().unwrap();
    let (status, trace) = send(&app, get_loopback(url)).await;
    assert_eq!(status, StatusCode::OK, "{trace}");
    let timeline = trace["timeline"].as_array().unwrap();
    assert_eq!(timeline.len(), 6);
    for (pair, phase) in timeline
        .chunks_exact(2)
        .zip(["quick", "verification", "regression-proof"])
    {
        assert_eq!(pair[0]["tool"], phase);
        assert_eq!(pair[1]["tool"], phase);
        assert_eq!(pair[0]["status"], "success");
        assert_eq!(pair[1]["status"], "replayed");
    }
    assert!(!trace.to_string().contains("private-stage"));
    assert_eq!(trace["turn_refs_truncated"], false);
    assert_eq!(
        trace["turn_refs"],
        json!([{
            "trace_id":"run-usage", "attempt":"1", "role":"implement",
            "turn_ref":"11000000-0000-4000-8000-000000000001",
            "evidence_id":"c052d49df3d34aaba1b7485689a4cc463dd08a62703450ec2eeddd5b79d6e51b"
        }])
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn direct_and_relay_usage_share_one_session_even_across_adapter_writes() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&path, tmp.path()).await;
    seed_remote_assignment(&path, 1, USAGE_SESSION).await;
    let kitchen = fetch_kitchen_id(&app).await;
    let token = usage_token(&app, 1).await;
    let direct = |batch: &Value| {
        post_bearer_json("order-up.lab.example", "/api/v1/job-events", &token, batch)
    };
    let mut batch = direct_usage(&kitchen);
    let (status, ack) = send(&app, direct(&batch)).await;
    assert_eq!(status, StatusCode::OK, "{ack}");
    assert_eq!(ack["acked_seqs"], json!([0]));
    batch["events"][0]["observed_at"] = json!("2026-12-15T17:59:01Z");
    let (_, retry) = send(&app, direct(&batch)).await;
    assert_eq!(retry["deduplicated"], 1, "{retry}");

    let mut body = batch["events"][0]["payload"].clone();
    body["session"] = json!(USAGE_SESSION);
    body["project"] = json!("widgets");
    let relay = json!([{"schema_version":1, "observer":"gate", "kind":"point",
        "source_event_id":"relay-turn-0", "kitchen_id":kitchen, "repo":"example/widgets",
        "run_id":"run-usage", "attempt":1, "source_time_ns":1_797_357_540_000_000_000_i64,
        "payload":{"job_observation":body}}]);
    let (status, ack) = send(&app, post_owner_json("/api/v1/events", &relay)).await;
    assert_eq!(status, StatusCode::OK, "{ack}");
    assert_eq!(ack["events"][0]["job_observation_stored"], true);
    let mut changed_relay = relay.clone();
    changed_relay[0]["source_time_ns"] = json!(1_797_357_541_000_000_000_i64);
    let (_, ack) = send(&app, post_owner_json("/api/v1/events", &changed_relay)).await;
    assert_eq!(ack["conflicts"], 1, "{ack}");
    let usage_id = format!("run-usage:1:implement:{USAGE_SESSION}");
    let read = || {
        sqlx::query_as::<_,(i64,i64,i64,i64,f64,i64)>(
        "SELECT input_tokens, output_tokens, total_tokens, cached_tokens, cost_usd, insertions
         FROM session_usage WHERE provider='provider-a' AND model='model-a' AND target_id='widgets'")
        .fetch_all(db.readers())
    };
    assert_eq!(read().await.unwrap(), vec![(15, 7, 22, 3, 0.0, 0)]);
    db.record_session_usage(
        serde_json::from_value(json!({
            "id":usage_id, "target_id":"widgets", "run_id":"run-usage", "attempt":1,
            "role":"implement", "provider":"provider-a", "model":"model-a",
            "insertions":42, "cost_usd":0.25, "total_tokens":999
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(read().await.unwrap(), vec![(15, 7, 22, 3, 0.25, 42)]);

    // The initial snapshot may arrive after its turn. Explicit zero overrides
    // adapter cost while a missing cost above retained the adapter's estimate.
    batch["events"][0]["seq"] = json!(1);
    batch["events"][0]["payload"]["initial"] = json!(true);
    batch["events"][0]["payload"]["cost_microusd"] = json!(0);
    let (_, ack) = send(&app, direct(&batch)).await;
    assert_eq!(ack["acked_seqs"], json!([1]), "{ack}");
    assert_eq!(read().await.unwrap(), vec![(30, 14, 44, 6, 0.0, 42)]);
    batch["events"][0]["seq"] = json!(2);
    batch["events"][0]["payload"]["turn_id"] = json!("33000000-0000-4000-8000-000000000001");
    batch["events"][0]["payload"]["cost_microusd"] = json!(123456);
    let (_, ack) = send(&app, direct(&batch)).await;
    assert_eq!(ack["acked_seqs"], json!([2]));
    assert_eq!(read().await.unwrap(), vec![(45, 21, 66, 9, 0.123456, 42)]);
    close_writer(writer).await;
}

#[tokio::test]
async fn turn_usage_fails_closed_and_rolls_back_conflicting_batches() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&path, tmp.path()).await;
    let batch = direct_usage(&fetch_kitchen_id(&app).await);
    let token = usage_token(&app, 1).await;
    let post = |value: &Value| {
        post_bearer_json("order-up.lab.example", "/api/v1/job-events", &token, value)
    };
    assert_eq!(send(&app, post(&batch)).await.0, StatusCode::FORBIDDEN);
    seed_remote_assignment(&path, 1, USAGE_SESSION).await;
    for (key, bad) in [
        ("session", json!("44000000-0000-4000-8000-000000000001")),
        ("repository", json!("example/other")),
        ("attempt", json!(2)),
        ("project", json!("other")),
    ] {
        let mut altered = batch.clone();
        altered["events"][0]["scope"][key] = bad;
        let (status, ack) = send(&app, post(&altered)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{key} {ack}");
    }
    for (key, bad) in [
        ("role", json!("review")),
        ("input_tokens", json!(-1)),
        ("model", json!("spoof")),
        ("session", json!(USAGE_SESSION)),
        ("turn_id", json!("invalid")),
    ] {
        let mut altered = batch.clone();
        altered["events"][0]["payload"][key] = bad;
        let (status, ack) = send(&app, post(&altered)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{key} {ack}");
    }
    let mut second = batch["events"][0].clone();
    second["seq"] = json!(1);
    second["payload"]["cost_microusd"] = json!(0);
    let conflict = json!({"events":[batch["events"][0],second]});
    let (status, ack) = send(&app, post(&conflict)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{ack}");
    use sqlx::ConnectOptions;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let detail: String =
        sqlx::query_scalar("SELECT detail FROM rounds WHERE kind='coder_assignment'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let original: Value = serde_json::from_str(&detail).unwrap();
    let mut wrong_model = original.clone();
    wrong_model["coder"]["model"] = json!("other");
    let mut legacy = original;
    legacy.as_object_mut().unwrap().remove("job_usage");
    for changed in [wrong_model, legacy] {
        sqlx::query("UPDATE rounds SET detail=? WHERE kind='coder_assignment'")
            .bind(changed.to_string())
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(send(&app, post(&batch)).await.0, StatusCode::FORBIDDEN);
    }
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM controller_events), (SELECT COUNT(*) FROM job_turn_usage),
                (SELECT COUNT(*) FROM session_usage)",
    )
    .fetch_one(db.readers())
    .await
    .unwrap();
    assert_eq!(counts, (0, 0, 0));
    close_writer(writer).await;
}

#[tokio::test]
async fn oversized_usage_does_not_break_session_or_fleet_totals() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&path, tmp.path()).await;
    let kitchen = fetch_kitchen_id(&app).await;
    for (attempt, session) in [
        (1, USAGE_SESSION),
        (2, "22000000-0000-4000-8000-000000000002"),
    ] {
        seed_remote_assignment(&path, attempt, session).await;
        let token = usage_token(&app, attempt).await;
        let post = |batch: &Value| {
            post_bearer_json("order-up.lab.example", "/api/v1/job-events", &token, batch)
        };
        let mut batch = direct_usage(&kitchen);
        batch["events"][0]["scope"]["session"] = json!(session);
        batch["events"][0]["scope"]["attempt"] = json!(attempt);
        batch["events"][0]["payload"]["cost_microusd"] = json!(125_000);
        if attempt == 2 {
            // A single counter this large would overflow the fleet SUM with attempt 1.
            let mut oversized = batch.clone();
            oversized["events"][0]["payload"]["input_tokens"] = json!(i64::MAX);
            assert_eq!(
                send(&app, post(&oversized)).await.0,
                StatusCode::UNPROCESSABLE_ENTITY
            );
        }
        assert_eq!(send(&app, post(&batch)).await.0, StatusCode::OK);
        // Individually valid deltas can still exceed a cumulative limit.
        batch["events"][0]["seq"] = json!(1);
        batch["events"][0]["payload"]["initial"] = json!(true);
        for (key, limit) in [
            ("input_tokens", i64::from(i32::MAX)),
            ("cost_microusd", 1_000_000_000_000),
        ] {
            let mut oversized = batch.clone();
            oversized["events"][0]["payload"][key] = json!(limit);
            assert_eq!(
                send(&app, post(&oversized)).await.0,
                StatusCode::BAD_REQUEST
            );
        }
    }
    let summary = db.summarize_session_usage(None).await.unwrap();
    assert_eq!(summary.total_sessions, 2);
    assert_eq!(summary.input_tokens, 30);
    assert_eq!(summary.cost_usd, 0.25);
    let turns: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_turn_usage")
        .fetch_one(db.readers())
        .await
        .unwrap();
    assert_eq!(turns, 2);
    close_writer(writer).await;
}

#[tokio::test]
async fn merged_pr_cost_includes_failed_attempt_once_across_replays() {
    use sqlx::ConnectOptions;
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("runs.sqlite3");
    let (app, db, writer) = open_app(&path, tmp.path()).await;
    let kitchen = fetch_kitchen_id(&app).await;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    for (attempt, session, micros) in [
        (1, USAGE_SESSION, 125_000),
        (2, "22000000-0000-4000-8000-000000000002", 375_000),
    ] {
        seed_remote_assignment(&path, attempt, session).await;
        sqlx::query("UPDATE runs SET attempt=? WHERE id='run-usage'")
            .bind(attempt)
            .execute(&mut conn)
            .await
            .unwrap();
        let token = usage_token(&app, attempt).await;
        // The new attempt may reuse both the sequence and turn UUID.
        let mut batch = direct_usage(&kitchen);
        batch["events"][0]["scope"]["session"] = json!(session);
        batch["events"][0]["scope"]["attempt"] = json!(attempt);
        batch["events"][0]["payload"]["cost_microusd"] = json!(micros);
        for _ in 0..2 {
            let (status, ack) = send(
                &app,
                post_bearer_json("order-up.lab.example", "/api/v1/job-events", &token, &batch),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{ack}");
            assert_eq!(ack["acked_seqs"], json!([0]));
        }
        sqlx::query(
            "INSERT INTO rounds (run_id,attempt,round,kind,outcome)
            VALUES ('run-usage',?,1,'full',?)",
        )
        .bind(attempt)
        .bind(if attempt == 1 { "fail" } else { "pass" })
        .execute(&mut conn)
        .await
        .unwrap();
    }
    sqlx::query(
        "UPDATE runs SET stage='merged', pr_url='https://github.com/example/widgets/pull/5'
        WHERE id='run-usage'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let report = order_up_db::autonomy::verified_autonomy_from_db(
        &mut conn,
        &std::collections::BTreeMap::from([("widgets".into(), "example/widgets".into())]),
        30,
        None,
        datetime!(2026-12-15 18:00:00 UTC),
    )
    .await
    .unwrap();
    assert_eq!(report.overall.total_tokens, 44);
    assert_eq!(report.overall.merged_prs, 1);
    assert_eq!(report.overall.reported_cost_per_merged_pr_usd, Some(0.5));
    drop(db);
    close_writer(writer).await;
}

// Use a child process to exercise the real authority reader without mutating
// process-wide environment in a multithreaded test runner.
#[test]
fn hosted_interview_production_path() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("authority.json");
    let Ok(mode) = std::env::var("OU_SYNTHETIC_INTERVIEW_TEST") else {
        for mode in ["hosted", "both"] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args(["--exact", "hosted_interview_production_path", "--nocapture"])
                .env("OU_SYNTHETIC_INTERVIEW_TEST", mode)
                .env_remove("ORDER_UP_EXIT_LAUNCHER")
                .env("ORDER_UP_EXIT_AUTHORITY", &path);
            if mode == "both" {
                child.env(
                    "ORDER_UP_EXIT_LAUNCHER",
                    tmp.path().join("synthetic-launcher"),
                );
            }
            assert!(child.status().unwrap().success(), "interview mode {mode}");
        }
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    if mode == "both" {
        runtime.block_on(hosted_exchange(tmp.path(), Scenario::LocalLauncher));
        return;
    }
    for scenario in [
        Scenario::Failed,
        Scenario::HighChurn,
        Scenario::LateStop,
        Scenario::LateShutdown,
        Scenario::WorkerStopped,
        Scenario::WorkerArchived,
        Scenario::WorkerCancelled,
        Scenario::WorkerLaunchFailed,
        Scenario::WorkerReplaced,
        Scenario::AuthorityLoss,
        Scenario::WrongClaim,
        Scenario::WrongCheck,
        Scenario::WrongSubmit,
        Scenario::WithdrawPending,
        Scenario::RollbackPending,
        Scenario::RollbackComplete,
        Scenario::Turnover,
        Scenario::Cancel,
        Scenario::Stop,
        Scenario::Retry,
        Scenario::Expired,
    ] {
        let dir = TempDir::new().unwrap();
        runtime.block_on(hosted_exchange(dir.path(), scenario));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    LocalLauncher,
    Failed,
    HighChurn,
    LateStop,
    LateShutdown,
    WorkerStopped,
    WorkerArchived,
    WorkerCancelled,
    WorkerLaunchFailed,
    WorkerReplaced,
    AuthorityLoss,
    WrongClaim,
    WrongCheck,
    WrongSubmit,
    WithdrawPending,
    RollbackPending,
    RollbackComplete,
    Turnover,
    Cancel,
    Stop,
    Retry,
    Expired,
}

async fn hosted_exchange(dir: &Path, scenario: Scenario) {
    use order_up_db::controller_events::{Observer, TokenCapability};
    use order_up_db::hosted_interviews::{fingerprint, Binding, Operation, Reply};
    use sqlx::ConnectOptions;
    let path = dir.join("runs.sqlite3");
    let (app, db, writer) = open_app(&path, dir).await;
    let now = db.now().unix_timestamp();
    let publish = |repository: &str, forge: &str, withdrawn: Vec<&str>| {
        std::fs::write(std::env::var_os("ORDER_UP_EXIT_AUTHORITY").unwrap(),
          json!({"target_id":"demo","repository":repository,"forge_authority":forge,
                 "valid_until_unix":time::OffsetDateTime::now_utc().unix_timestamp()+3600,"withdrawn_runs":withdrawn}).to_string()).unwrap();
    };
    let authority = |withdrawn| publish("example/demo", "example.invalid", withdrawn);
    authority(vec![]);
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let launch: Value = serde_json::from_str(include_str!(
        "../../../test-fixtures/exit-interview-launch-v1.json"
    ))
    .unwrap();
    let claim: Value = serde_json::from_str(include_str!(
        "../../../test-fixtures/exit-interview-claim-v1.json"
    ))
    .unwrap();
    let mut check: Value = serde_json::from_str(include_str!(
        "../../../test-fixtures/exit-interview-check-v1.json"
    ))
    .unwrap();
    let mut expected: Value = serde_json::from_str(include_str!(
        "../../../test-fixtures/exit-interview-grant-v1.json"
    ))
    .unwrap();
    let mut result: Value = serde_json::from_str(include_str!(
        "../../../test-fixtures/exit-interview-result-v1.json"
    ))
    .unwrap();
    assert_eq!(
        result["result"],
        serde_json::from_str::<Value>(include_str!(
            "../../../test-fixtures/exit-interview-v1.json"
        ))
        .unwrap()
    );
    let session = claim["scope"]["session"].as_str().unwrap();
    sqlx::raw_sql("UPDATE kitchen_identity SET kitchen_id='kitchen-1';
        INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,target_id)
        VALUES('run-1',1,'TEST-1','sample','','fp','preparing','2026-12-15','2026-12-15','demo');
        INSERT INTO run_provenance(run_id,target_id,repository,forge_authority,created_at)
        VALUES('run-1','demo','example/demo','example.invalid','2026-12-15');")
        .execute(&mut conn).await.unwrap();
    let model = "synthetic-model";
    let provider = "remote";
    let round_id=db.begin_coding_assignment((provider.into(),model.into()),
        order_up_db::RecordCodingSessionRequest{run_id:"run-1".into(),attempt:1,session:session.into(),base:"base".into(),
        bundle:String::new(),provider:provider.into(),model:model.into(),preferences_json:"{}".into(),deadline_unix:(now+3600) as f64,
        agent_id:None,coder_family:None},
        order_up_db::RecordRoundRequest{run_id:"run-1".into(),attempt:1,round:1,kind:"coder_assignment".into(),head:None,
        started:String::new(),finished:None,outcome:Some("assigned".into()),reviewer_provider:None,
        detail:Some(json!({"assignment_version":1,"role":"implement","session":session,
          "coder":{"provider":provider,"model":model},"job_usage":{"target_id":"demo","project":"demo","repository":"example/demo"}}).to_string())}).await.unwrap();
    let worker = |status: &str, agent: Option<&str>| order_up_db::RecordWorkerSessionRequest {
        run_id: "run-1".into(),
        attempt: 1,
        role: "implement".into(),
        session_uuid: session.into(),
        agent_id: agent.map(str::to_owned),
        workspace_id: None,
        provider: provider.into(),
        model: model.into(),
        status: status.into(),
        outcome: None,
    };
    db.record_worker_session(worker("starting", None))
        .await
        .unwrap();
    let token = "a".repeat(64);
    let hash = fingerprint(&token);
    let stage = |price, round| {
        Operation::Stage(Box::new(Binding {
            scope: serde_json::from_value(launch["job_events"]["scope"].clone()).unwrap(),
            channel_id: launch["channel_id"].as_str().unwrap().into(),
            thread_root: launch["thread_root"].as_str().unwrap().into(),
            agent_pubkey: launch["agent_pubkey"].as_str().unwrap().into(),
            target: "demo".into(),
            repository: "example/demo".into(),
            forge: "example.invalid".into(),
            model: model.into(),
            round_id: round,
            input_price: price,
            output_price: 25,
        }))
    };
    for invalid in [
        stage(0, round_id),
        stage(u64::MAX, round_id),
        stage(12, round_id),
        stage(5, round_id + 1),
    ] {
        assert!(matches!(
            db.hosted_interview(hash.clone(), invalid).await.unwrap(),
            Reply::Skip
        ));
    }
    let post = |url: &str, credential: &str, body: &Value| {
        post_bearer_json("order-up.lab.example", url, credential, body)
    };
    let url = "/api/v1/job-events/exit-interview";
    let submit = "/api/v1/job-events/exit-interview/result";
    if scenario == Scenario::LocalLauncher {
        assert!(matches!(
            db.hosted_interview(hash.clone(), stage(5, round_id))
                .await
                .unwrap(),
            Reply::Skip
        ));
        // Simulate a writer restart with a local launcher and an existing
        // provisional or already activated binding from the prior process.
        let Operation::Stage(binding) = stage(5, round_id) else {
            unreachable!()
        };
        for expires in [None, Some(now + 500)] {
            sqlx::query(
                "INSERT INTO hosted_interviews
                (run_id,attempt,round_id,session,token_hash,binding,deadline,expires)
                VALUES('run-1',1,?,?,?,?,?,?)",
            )
            .bind(round_id)
            .bind(session)
            .bind(&hash)
            .bind(json!(binding).to_string())
            .bind(now + 600)
            .bind(expires)
            .execute(&mut conn)
            .await
            .unwrap();
            if expires.is_none() {
                assert!(matches!(
                    db.hosted_interview(hash.clone(), Operation::Confirm(Some(now + 500)))
                        .await
                        .unwrap(),
                    Reply::Skip
                ));
            } else {
                assert_eq!(
                    send(&app, post(url, &token, &claim)).await.0,
                    StatusCode::NO_CONTENT
                );
            }
            assert_eq!(
                send(&app, post(url, &token, &claim)).await.0,
                StatusCode::UNAUTHORIZED
            );
        }
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    for op in [
        Operation::Confirm(None),
        Operation::Confirm(Some(now + 14401)),
        Operation::Confirm(Some(now)),
        Operation::Revoke(round_id),
        Operation::Confirm(Some(now + 500)),
    ] {
        assert!(matches!(
            db.hosted_interview(hash.clone(), stage(5, round_id))
                .await
                .unwrap(),
            Reply::Accepted
        ));
        assert_eq!(
            send(&app, post(url, &token, &claim)).await.0,
            StatusCode::UNAUTHORIZED
        );
        db.hosted_interview(hash.clone(), op).await.unwrap();
    }
    let coding = db
        .mint_observer_token(
            Observer::Gate,
            "example/demo".into(),
            Some("run-1".into()),
            Some(1),
            TokenCapability::JobEvents,
            Some(3600),
        )
        .await
        .unwrap()
        .token;
    assert_eq!(
        send(&app, post(url, &coding, &claim)).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&app, post("/api/v1/job-events", &token, &result))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&app, post("/api/v1/events", &token, &result)).await.0,
        StatusCode::FORBIDDEN
    );
    let event = |stage: &str| order_up_db::RecordRunEventRequest {
        run_id: "run-1".into(),
        stage: stage.into(),
        summary: String::new(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    };
    db.record_worker_session(worker("running", Some("agent")))
        .await
        .unwrap();
    db.mark_coding_started("run-1".into(), 1, "agent".into(), event("coding"))
        .await
        .unwrap();
    assert_eq!(
        send(&app, post(url, &token, &claim)).await.0,
        StatusCode::ACCEPTED
    );
    let mut usage = direct_usage("kitchen-1");
    usage["events"][0]["scope"] = claim["scope"].clone();
    usage["events"][0]["payload"]["turn_id"] = claim["turn_ref"].clone();
    for initial in [true, false] {
        usage["events"][0]["seq"] = json!(if initial { 1 } else { 5 });
        usage["events"][0]["payload"]["initial"] = json!(initial);
        let (code, ack) = send(&app, post("/api/v1/job-events", &coding, &usage)).await;
        assert_eq!(code, StatusCode::OK, "{ack}");
        if initial {
            let turn: Option<String> = sqlx::query_scalar("SELECT final_turn FROM hosted_current")
                .fetch_one(db.readers())
                .await
                .unwrap();
            assert!(turn.is_none());
        }
    }
    // Late delivery and a replay under a new transport ID cannot displace seq 5.
    usage["events"][0]["payload"]["turn_id"] = json!("11000000-0000-4000-8000-000000000003");
    for seq in [3, 6] {
        usage["events"][0]["seq"] = json!(seq);
        assert_eq!(
            send(&app, post("/api/v1/job-events", &coding, &usage))
                .await
                .0,
            StatusCode::OK
        );
    }
    if matches!(
        scenario,
        Scenario::Cancel | Scenario::Stop | Scenario::Retry
    ) {
        match scenario {
            Scenario::Cancel => db.request_cancel("run-1".into()).await.unwrap(),
            Scenario::Stop => {
                db.hosted_interview(session.into(), Operation::Stop)
                    .await
                    .unwrap();
            }
            Scenario::Retry => {
                sqlx::query("UPDATE runs SET attempt=2")
                    .execute(&mut conn)
                    .await
                    .unwrap();
            }
            _ => unreachable!(),
        }
        assert_eq!(
            send(&app, post(url, &token, &claim)).await.0,
            StatusCode::UNAUTHORIZED
        );
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    // Simulate a batch already authorized on the HTTP side before the
    // coding -> verification transaction revokes the coding credential.
    let pending = if matches!(
        scenario,
        Scenario::Turnover
            | Scenario::LateStop
            | Scenario::LateShutdown
            | Scenario::WorkerStopped
            | Scenario::WorkerArchived
    ) {
        use order_up_db::controller_events::{
            decode_batch, resolve_observer_token, DirectJobScope,
        };
        let scope = resolve_observer_token(db.readers(), &coding, db.now())
            .await
            .unwrap()
            .unwrap();
        let mut body = usage["events"][0]["payload"].clone();
        body["session"] = json!(session);
        body["project"] = json!("demo");
        body["turn_id"] = json!("11000000-0000-4000-8000-000000000004");
        let events = json!([{"schema_version":1,"observer":"gate","kind":"point",
            "source_event_id":"job-event:run-1:1:7","kitchen_id":"kitchen-1","repo":"example/demo",
            "run_id":"run-1","attempt":1,"source_time_ns":1_797_357_540_000_000_000_i64,
            "payload":{"job_observation":body}}]);
        Some(
            decode_batch(events.to_string().as_bytes())
                .unwrap()
                .authorize(scope)
                .unwrap()
                .with_direct_scopes(vec![DirectJobScope {
                    session: session.into(),
                    project: "demo".into(),
                    seq: Some(7),
                }])
                .unwrap(),
        )
    } else {
        None
    };
    db.record_worker_session(worker("done", Some("agent")))
        .await
        .unwrap();
    db.record_run_event(event("verification_queued"))
        .await
        .unwrap();
    assert_eq!(
        send(&app, post("/api/v1/job-events", &coding, &usage))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&app, post(url, &token, &claim)).await.0,
        StatusCode::ACCEPTED
    );
    if scenario == Scenario::HighChurn {
        db.record_run_event(event("done")).await.unwrap();
        assert_eq!(
            send(&app, post(url, &token, &claim)).await.0,
            StatusCode::NO_CONTENT
        );
        sqlx::query("UPDATE session_usage SET tool_errors=1 WHERE run_id='run-1'")
            .execute(&mut conn)
            .await
            .unwrap();
    } else {
        db.record_run_event(event("failed")).await.unwrap();
    }
    let mut wrong = claim.clone();
    wrong["thread_root"] = json!("0".repeat(64));
    assert_eq!(
        send(&app, post(url, &token, &wrong)).await.0,
        StatusCode::FORBIDDEN
    );
    let conflict = "UPDATE runs SET pr_url='https://other.invalid/example/demo/pull/1'";
    if scenario == Scenario::WrongClaim {
        sqlx::query(conflict).execute(&mut conn).await.unwrap();
        assert_ne!(
            send(&app, post(url, &token, &claim)).await.0,
            StatusCode::OK
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM exit_interviews")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            0
        );
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    let (code, grant) = send(&app, post(url, &token, &claim)).await;
    assert_eq!(code, StatusCode::OK, "{grant}");
    expected["expires_at"] = json!(now + 50);
    for body in [&mut expected, &mut check, &mut result["result"]] {
        body["request_id"] = grant["request_id"].clone()
    }
    assert_eq!(grant, expected);
    assert_eq!(
        send(&app, post(submit, &token, &result)).await.0,
        StatusCode::FORBIDDEN
    );
    if scenario == Scenario::WrongCheck {
        sqlx::query(conflict).execute(&mut conn).await.unwrap();
        assert_ne!(
            send(&app, post(url, &token, &check)).await.0,
            StatusCode::OK
        );
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    assert_eq!(send(&app, post(url, &token, &check)).await.1, grant);
    if scenario == Scenario::WithdrawPending {
        authority(vec!["run-1"]);
        db.hosted_interview(String::new(), Operation::Sweep)
            .await
            .unwrap();
        authority(vec![]);
        assert_eq!(
            send(&app, post(submit, &token, &result)).await.0,
            StatusCode::UNAUTHORIZED
        );
        let withdrawn: bool = sqlx::query_scalar(
            "SELECT status='withdrawn' AND awaiting_usage=0 AND notes IS NULL
               AND input_tokens IS NULL AND output_tokens IS NULL AND cost_usd IS NULL
             FROM exit_interviews WHERE run_id='run-1'",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert!(withdrawn);
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    if scenario == Scenario::WrongSubmit {
        sqlx::query("UPDATE runs SET pr_url='https://example.invalid/other/repo/pull/1'")
            .execute(&mut conn)
            .await
            .unwrap();
        assert_ne!(
            send(&app, post(submit, &token, &result)).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM exit_interviews WHERE notes IS NOT NULL"
            )
            .fetch_one(&mut conn)
            .await
            .unwrap(),
            0
        );
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    if matches!(
        scenario,
        Scenario::RollbackPending | Scenario::RollbackComplete
    ) {
        if scenario == Scenario::RollbackComplete {
            assert_eq!(
                send(&app, post(submit, &token, &result)).await.0,
                StatusCode::NO_CONTENT
            );
        }
        // This fixture owns an isolated database. Close the writer before DDL.
        drop(app);
        drop(db);
        close_writer(writer).await;
        order_up_db::MIGRATOR.undo(&mut conn, 33).await.unwrap();
        order_up_db::MIGRATOR.run(&mut conn).await.unwrap();
        let state: String =
            sqlx::query_scalar("SELECT status FROM exit_interviews WHERE run_id='run-1'")
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(
            state,
            if scenario == Scenario::RollbackComplete {
                "complete"
            } else {
                "pending"
            }
        );
        // Even if restored to an otherwise eligible running session, the
        // shared receipt forbids issuing a new capability for this run.
        sqlx::raw_sql(
            "UPDATE runs SET stage='coding'; UPDATE run_worker_sessions SET status='running';",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        let (app, db, writer) = open_app(&path, dir).await;
        assert_eq!(
            send(&app, post(url, &token, &claim)).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert!(matches!(
            db.hosted_interview(hash, stage(5, round_id)).await.unwrap(),
            Reply::Skip
        ));
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    if matches!(scenario, Scenario::Turnover | Scenario::Expired) {
        if let Some(batch) = pending {
            assert_eq!(
                db.ingest_controller_events(batch).await.unwrap().accepted,
                1
            );
        } else {
            db.mutations()
                .clock()
                .pin(Some(db.now() + time::Duration::seconds(50)));
        }
        assert_ne!(
            send(&app, post(url, &token, &check)).await.0,
            StatusCode::OK
        );
        assert_ne!(
            send(&app, post(submit, &token, &result)).await.0,
            StatusCode::NO_CONTENT
        );
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    let mut unsafe_report = result.clone();
    unsafe_report["result"]["friction"][0]["summary"] = json!("untrusted free text");
    assert_eq!(
        send(&app, post(submit, &token, &unsafe_report)).await.0,
        StatusCode::FORBIDDEN
    );
    for _ in 0..2 {
        assert_eq!(
            send(&app, post(submit, &token, &result)).await.0,
            StatusCode::NO_CONTENT
        )
    }
    let committed = result.clone();
    result["result"]["friction"] = json!([]);
    assert_eq!(
        send(&app, post(submit, &token, &result)).await.0,
        StatusCode::FORBIDDEN
    );
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM job_turn_usage),input_tokens,output_tokens,
          (SELECT count(*) FROM hosted_interviews WHERE result_hash IS NOT NULL)
          FROM exit_interviews WHERE status='complete' AND notes NOT LIKE '%summary%'",
    )
    .fetch_one(db.readers())
    .await
    .unwrap();
    assert_eq!(counts, (3, 330, 32, 1));
    sqlx::query(
        "INSERT INTO post_run_quality_scores
        (id,target_id,repository,forge_authority,run_id,attempt,role,source_event,
         scorer_id,scorer_version,status,passing_score,passed,evidence_state,run_stage,created_at)
        VALUES ('grade','demo','example/demo','example.invalid','run-1',1,'implement',
        'terminal:done','efficiency','v1','scored',0.7,1,'partial','done','2026-12-15T18:00:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let scope = order_up_db::trace::TraceScope {
        target_id: "demo",
        repository: "example/demo",
        forge_authority: "example.invalid",
        run_id: "run-1",
        score_id: "grade",
    };
    let read = async || json!(db.read_handle().execution_trace(&scope).await.unwrap());
    let trace = read().await;
    let note = &trace["friction"][0];
    assert_eq!(note["attempt"], 1);
    assert_eq!(note["role"], "implement");
    assert_eq!(note["evidence_id"], claim["evidence_id"]);
    assert_eq!(note["summary"], "a tool call failed");
    assert!(trace["turn_refs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["evidence_id"] == note["evidence_id"]));
    sqlx::query("UPDATE post_run_quality_scores SET role='review'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(read().await["friction"], json!([]));
    sqlx::query("UPDATE post_run_quality_scores SET role='implement'")
        .execute(&mut conn)
        .await
        .unwrap();
    if scenario == Scenario::HighChurn {
        sqlx::query(
            "WITH RECURSIVE nums(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM nums WHERE i<128)
            INSERT INTO job_turn_usage(session_usage_id,turn_id,initial,input_tokens)
            SELECT ?,printf('00000000-0000-4000-8000-%012d',i),0,1 FROM nums",
        )
        .bind(format!("run-1:1:implement:{session}"))
        .execute(&mut conn)
        .await
        .unwrap();
        let long = read().await;
        assert_eq!(long["turn_refs_truncated"], true);
        let refs = long["turn_refs"].as_array().unwrap();
        assert_eq!(refs.len(), 128);
        assert!(refs
            .iter()
            .any(|r| r["evidence_id"] == claim["evidence_id"]));
        assert_eq!(long["friction"], trace["friction"]);
        authority(vec!["run-1"]);
        let denied = read().await;
        assert_eq!(denied["friction"], json!([]));
        assert!(!denied["turn_refs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["evidence_id"] == claim["evidence_id"]));
        authority(vec![]);
    }
    if let Some(batch) = pending {
        if matches!(scenario, Scenario::WorkerStopped | Scenario::WorkerArchived) {
            let status = if scenario == Scenario::WorkerStopped {
                "stopped"
            } else {
                "archived"
            };
            db.update_worker_session_by_agent(
                "run-1".into(),
                1,
                "implement".into(),
                "agent".into(),
                status.into(),
                None,
            )
            .await
            .unwrap();
        } else {
            let stop = if scenario == Scenario::LateStop {
                Operation::Stop
            } else {
                Operation::Shutdown
            };
            db.hosted_interview(session.into(), stop).await.unwrap();
        }
        assert_eq!(
            send(&app, post(submit, &token, &committed)).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(read().await["friction"], trace["friction"]);
        assert_eq!(
            db.ingest_controller_events(batch).await.unwrap().accepted,
            1
        );
        assert_eq!(read().await["friction"], json!([]));
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    if matches!(
        scenario,
        Scenario::WorkerCancelled | Scenario::WorkerLaunchFailed | Scenario::WorkerReplaced
    ) {
        if scenario == Scenario::WorkerReplaced {
            db.record_worker_session(worker("running", Some("replacement")))
                .await
                .unwrap();
        } else {
            let (status, outcome) = if scenario == Scenario::WorkerCancelled {
                ("cancelled", None)
            } else {
                ("stopped", Some("launch_failed".to_owned()))
            };
            db.update_worker_session_by_agent(
                "run-1".into(),
                1,
                "implement".into(),
                "agent".into(),
                status.into(),
                outcome,
            )
            .await
            .unwrap();
        }
        assert_eq!(read().await["friction"], json!([]));
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM hosted_interviews")
                .fetch_one(db.readers())
                .await
                .unwrap(),
            0
        );
        drop(app);
        drop(db);
        close_writer(writer).await;
        return;
    }
    if scenario == Scenario::AuthorityLoss {
        std::fs::write(std::env::var_os("ORDER_UP_EXIT_AUTHORITY").unwrap(), b"{").unwrap();
        assert_eq!(read().await["friction"], json!([]));
        assert_ne!(
            send(&app, post(submit, &token, &committed)).await.0,
            StatusCode::NO_CONTENT
        );
        authority(vec![]);
        assert_eq!(
            send(&app, post(submit, &token, &committed)).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(read().await["friction"], trace["friction"]);
    }
    for (repository, forge) in [
        ("other/repo", "example.invalid"),
        ("example/demo", "other.invalid"),
    ] {
        publish(repository, forge, vec!["run-1"]);
        db.hosted_interview(String::new(), Operation::Sweep)
            .await
            .unwrap();
        authority(vec![]);
        assert_eq!(read().await["friction"], trace["friction"]);
    }
    sqlx::query(conflict).execute(&mut conn).await.unwrap();
    assert!(read().await.is_null());
    assert!(order_up_db::exit_interviews::trace_friction_sql(
        &mut conn,
        "demo",
        "run-1",
        1,
        "implement"
    )
    .await
    .unwrap()
    .is_empty());
    authority(vec!["run-1"]);
    db.hosted_interview(String::new(), Operation::Sweep)
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET pr_url=NULL")
        .execute(&mut conn)
        .await
        .unwrap();
    authority(vec![]);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM exit_interviews WHERE notes IS NULL")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        "withdrawn"
    );
    assert_eq!(read().await["friction"], json!([]));
    assert_ne!(
        send(&app, post(submit, &token, &result)).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM hosted_interviews")
            .fetch_one(db.readers())
            .await
            .unwrap(),
        0
    );
    drop(app);
    drop(db);
    close_writer(writer).await;
}
