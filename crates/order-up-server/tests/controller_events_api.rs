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
    assert_eq!(stale["running_count"], 0);
    assert_eq!(stale["remote"]["running"], 0);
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
    assert_eq!(first["running_count"], 1999);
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
