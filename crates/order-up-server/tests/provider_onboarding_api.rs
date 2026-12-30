//! End-to-end HTTP tests for Stage 2 (`OUOSS-90`) typed provider connection status,
//! operator-scoped onboarding lifecycle, zero-inference status reads, and Ghost Kitchen
//! remote host-mode behavior.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::{Controller, ControllerConfig, StartOnboardingRequest};
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::provider_onboarding::{AuthMechanismKind, ConnectionUse};
use order_up_db::OrderUpWriteDb;
use order_up_server::router::{router, LOCAL_API_HEADER};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn setup_with_controller(
    runtime: &str,
) -> (TempDir, AppState, Arc<Controller>, CancellationToken) {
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

    let cfg: ControllerConfig = serde_json::from_value(json!({
        "state": tmp.path().join("state"),
        "runtime": runtime,
        "owner": "alice",
        "repositories": {},
    }))
    .unwrap();
    let deps = support::build_hermetic_controller_deps(cfg, Arc::new(write_db.clone()), tmp.path());
    let controller = Arc::new(Controller::new(deps));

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

    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db),
        controller: Some(Arc::clone(&controller)),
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
        host_alias: Some("lab".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-29 23:00:00 UTC)),
        metrics,
    });

    (tmp, state, controller, cancel)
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
async fn onboarding_http_endpoints_enforce_guards_operator_isolation_and_secret_redaction() {
    let (_tmp, state, controller, cancel) = setup_with_controller("local").await;

    // 1. Write guard rejects POST without X-Order-Up-Local: 1.
    let (status, _) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/onboarding/start",
        false,
        Some(json!({
            "provider_id": "maple",
            "uses": ["usage_reporting"],
            "mechanism": "browser_callback",
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 2. Start usage-only Maple onboarding for owner `alice`.
    let (status, started) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/onboarding/start",
        true,
        Some(json!({
            "provider_id": "maple",
            "uses": ["usage_reporting"],
            "mechanism": "browser_callback",
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{started}");
    assert_eq!(started["state"], "awaiting_user");
    let sid = started["session_id"].as_str().unwrap().to_owned();

    // 3. Duplicate active attempt for the same (provider, owner) returns 409 Conflict.
    let (status, conflict) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/onboarding/start",
        true,
        Some(json!({
            "provider_id": "maple",
            "uses": ["usage_reporting"],
            "mechanism": "browser_callback",
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    // 4. Invalid non-ASCII API key returns 400 Bad Request without echoing secret fragments.
    let bad_key = "key-bad-é-secret-fragment-xyz";
    let (status, bad_resp) = send_json(
        &state,
        Method::POST,
        &format!("/api/v1/providers/onboarding/{sid}/submit"),
        true,
        Some(json!({ "api_key": bad_key })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_resp}");
    assert!(!bad_resp.to_string().contains("secret-fragment-xyz"));

    // 5. Complete usage-only onboarding without model inference.
    let (status, completed) = send_json(
        &state,
        Method::POST,
        &format!("/api/v1/providers/onboarding/{sid}/submit"),
        true,
        Some(json!({ "account_label": "Personal" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{completed}");
    assert_eq!(completed["state"], "ready");
    assert_eq!(completed["account_label"], "Personal");

    // 6. Connections endpoint reflects the newly persisted connection.
    let (status, conns) = send_json(
        &state,
        Method::GET,
        "/api/v1/providers/connections",
        false,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{conns}");
    assert_eq!(conns["host_mode"], "local_builder");
    let maple = conns["connections"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["provider_id"] == "maple")
        .expect("maple connection persisted");
    assert_eq!(maple["auth"]["state"], "connected");
    assert_eq!(maple["auth"]["account_label"], "Personal");

    // 7. Session belonging to a different operator returns 403 Forbidden across get/submit/cancel.
    let bob_session = controller
        .start_provider_onboarding(
            "bob",
            StartOnboardingRequest {
                provider_id: "openrouter".to_owned(),
                uses: vec![ConnectionUse::UsageReporting],
                mechanism: AuthMechanismKind::ApiKey,
                ttl_secs: Some(600),
            },
        )
        .await
        .unwrap();
    let bob_sid = bob_session.meta().session_id.clone();

    for (method, path, body) in [
        (
            Method::GET,
            format!("/api/v1/providers/onboarding/{bob_sid}"),
            None,
        ),
        (
            Method::POST,
            format!("/api/v1/providers/onboarding/{bob_sid}/submit"),
            Some(json!({})),
        ),
        (
            Method::POST,
            format!("/api/v1/providers/onboarding/{bob_sid}/cancel"),
            None,
        ),
    ] {
        let (st, payload) = send_json(&state, method, &path, true, body).await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "expected 403 for {path}: {payload}"
        );
    }

    // 8. Start and cancel an onboarding session cleanly.
    let (status, to_cancel) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/onboarding/start",
        true,
        Some(json!({
            "provider_id": "codex",
            "uses": ["interactive_sessions"],
            "mechanism": "device_code",
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let cancel_sid = to_cancel["session_id"].as_str().unwrap();
    let (status, cancelled) = send_json(
        &state,
        Method::POST,
        &format!("/api/v1/providers/onboarding/{cancel_sid}/cancel"),
        true,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["state"], "cancelled");

    cancel.cancel();
}

#[tokio::test]
async fn ghost_kitchen_remote_mode_surfaces_host_mode_and_refuses_local_cook_actions() {
    let (_tmp, state, _controller, cancel) = setup_with_controller("remote").await;

    let (status, snap) = send_json(&state, Method::GET, "/api/v1/providers", false, None).await;
    assert_eq!(status, StatusCode::OK, "{snap}");
    assert_eq!(snap["host_mode"], "ghost_kitchen_remote");

    let (status, verify_err) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/kitchen-maple/verify",
        true,
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{verify_err}");
    assert!(verify_err["error"]
        .as_str()
        .unwrap()
        .contains("Ghost Kitchen"));

    let (status, start_err) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/onboarding/start",
        true,
        Some(json!({
            "provider_id": "kitchen-maple",
            "uses": ["autonomous_coding"],
            "mechanism": "api_key",
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{start_err}");
    assert!(start_err["error"]
        .as_str()
        .unwrap()
        .contains("Ghost Kitchen"));

    // SSR /providers surfaces Ghost Kitchen remote banner cleanly.
    let app = router(state.clone());
    let req = Request::builder()
        .method(Method::GET)
        .uri("/providers")
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(html.contains("Ghost Kitchen remote host mode"));

    cancel.cancel();
}
