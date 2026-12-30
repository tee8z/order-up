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
use order_up_core::provider_onboarding::{
    AuthMechanismKind, AuthState, ConnectionUse, CredentialOwner, EnrollmentState, InstallState,
    ProviderInstanceId, UsageState, VerificationState,
};
use order_up_db::{OrderUpWriteDb, StoredProviderConnection};
use order_up_server::router::{router, LOCAL_API_HEADER};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn setup_with_controller(
    runtime: &str,
) -> (
    TempDir,
    AppState,
    Arc<Controller>,
    OrderUpWriteDb,
    Arc<support::RecordingOfflineCommandRunner>,
    CancellationToken,
) {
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

    let agents_policy_path = tmp.path().join("agents.toml");
    std::fs::write(
        &agents_policy_path,
        concat!(
            "enrolled = [\"kitchen-maple\", \"kitchen-claude\"]\n",
            "[providers.kitchen-maple]\n",
            "adapter = \"opencode\"\n",
            "family = \"maple\"\n",
            "models = [\"maple/kimi-k2-5\"]\n",
            "[providers.kitchen-claude]\n",
            "adapter = \"claude\"\n",
            "family = \"claude\"\n",
            "models = [\"claude-sonnet-4-6\"]\n",
        ),
    )
    .unwrap();

    let cfg: ControllerConfig = serde_json::from_value(json!({
        "state": tmp.path().join("state"),
        "runtime": runtime,
        "owner": "alice",
        "agents_policy_file": agents_policy_path,
        "repositories": {},
    }))
    .unwrap();
    let runner = Arc::new(support::RecordingOfflineCommandRunner::default());
    let deps = support::build_hermetic_controller_deps_with_runner(
        cfg,
        Arc::new(write_db.clone()),
        tmp.path(),
        runner.clone(),
    );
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
        writer: Some(write_db.clone()),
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

    (tmp, state, controller, write_db, runner, cancel)
}

async fn send_raw(
    state: &AppState,
    method: Method,
    uri: &str,
    local_header: bool,
    content_type: Option<&str>,
    raw_body: &str,
) -> (StatusCode, Value) {
    let app = router(state.clone());
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:8741");
    if local_header {
        builder = builder.header(LOCAL_API_HEADER, "1");
    }
    if let Some(ct) = content_type {
        builder = builder.header(header::CONTENT_TYPE, ct);
    }
    let req = builder.body(Body::from(raw_body.to_owned())).unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes).to_string() }));
    (status, parsed)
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
    let (_tmp, state, controller, write_db, runner, cancel) = setup_with_controller("local").await;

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

    // 4b. Submitting a valid API key when no authorized credential writer is configured
    //     fails closed with 409 Conflict without echoing the secret or saving a connection.
    let (status, key_sess) = send_json(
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
    assert_eq!(status, StatusCode::OK, "{key_sess}");
    let key_sid = key_sess["session_id"].as_str().unwrap();
    let (status, no_writer_resp) = send_json(
        &state,
        Method::POST,
        &format!("/api/v1/providers/onboarding/{key_sid}/submit"),
        true,
        Some(json!({
            "api_key": "maple_fixture_valid_secret_999",
            "verify_coding": true,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{no_writer_resp}");
    assert!(!no_writer_resp
        .to_string()
        .contains("maple_fixture_valid_secret_999"));
    let kitchen_maple_id = ProviderInstanceId::parse("kitchen-maple").unwrap();
    let kitchen_claude_id = ProviderInstanceId::parse("kitchen-claude").unwrap();
    assert!(
        write_db
            .read_handle()
            .get_provider_connection(kitchen_maple_id.clone())
            .await
            .unwrap()
            .is_none(),
        "failed unbrokered fresh submission must not persist a provider connection"
    );

    // 4c. Ordinary (non-staged) unbrokered HTTP replacement for BOTH api_key and
    //     setup_token against existing verified connections MUST return 409 Conflict,
    //     redact secrets, and leave the existing connections and revisions untouched.
    for (pid, label, auth_method, model) in [
        (&kitchen_maple_id, "Original Maple", "api_key", "kimi-k2-5"),
        (
            &kitchen_claude_id,
            "Original Claude",
            "setup_token",
            "claude-sonnet-4-6",
        ),
    ] {
        write_db
            .upsert_provider_connection(StoredProviderConnection {
                provider_id: pid.clone(),
                owner: CredentialOwner::IsolatedCook,
                install: InstallState::Ready {
                    adapter_version: None,
                    native_version: None,
                },
                auth: AuthState::Connected {
                    account_label: Some(label.to_owned()),
                    auth_method: Some(auth_method.to_owned()),
                },
                verification: VerificationState::Passed {
                    verified_at: "2026-12-29T22:00:00Z".to_owned(),
                    model: Some(model.to_owned()),
                },
                usage: UsageState::Unsupported { reason: None },
                enrollment: EnrollmentState::Enabled {
                    roles: vec!["coder".to_owned()],
                },
                updated_at: "2026-12-29T22:00:00Z".to_owned(),
                revision: 0,
            })
            .await
            .unwrap();
    }
    let maple_before = write_db
        .read_handle()
        .get_provider_connection(kitchen_maple_id.clone())
        .await
        .unwrap()
        .expect("seeded kitchen-maple");
    let claude_before = write_db
        .read_handle()
        .get_provider_connection(kitchen_claude_id.clone())
        .await
        .unwrap()
        .expect("seeded kitchen-claude");

    let calls_before_repl = runner.calls().len();
    for (pid, mechanism, candidate_secret, before) in [
        (
            &kitchen_maple_id,
            "api_key",
            "maple_http_ordinary_replacement_secret_111",
            &maple_before,
        ),
        (
            &kitchen_claude_id,
            "setup_token",
            "claude_http_ordinary_replacement_secret_222",
            &claude_before,
        ),
    ] {
        let (st_start, repl_sess) = send_json(
            &state,
            Method::POST,
            "/api/v1/providers/onboarding/start",
            true,
            Some(json!({
                "provider_id": pid.canonical_id(),
                "uses": ["autonomous_coding"],
                "mechanism": mechanism,
            })),
        )
        .await;
        assert_eq!(st_start, StatusCode::OK, "{repl_sess}");
        let repl_sid = repl_sess["session_id"].as_str().unwrap();
        let (st_sub, repl_err) = send_json(
            &state,
            Method::POST,
            &format!("/api/v1/providers/onboarding/{repl_sid}/submit"),
            true,
            Some(json!({
                "api_key": candidate_secret,
                "account_label": "Must Not Replace",
                "verify_coding": true,
                "stage_replacement": false,
            })),
        )
        .await;
        assert_eq!(st_sub, StatusCode::CONFLICT, "{repl_err}");
        assert!(!repl_err.to_string().contains(candidate_secret));
        let after = write_db
            .read_handle()
            .get_provider_connection(pid.clone())
            .await
            .unwrap()
            .expect("existing connection retained");
        assert_eq!(
            after, *before,
            "ordinary unbrokered HTTP replacement must preserve connection state and revision"
        );
    }
    assert_eq!(
        runner.calls().len(),
        calls_before_repl,
        "ordinary unbrokered HTTP replacement for api_key and setup_token must invoke zero coding probes"
    );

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

    // 8. Start an awaiting session, verify strict Content-Type + object decoding
    //    on ALL FIVE provider POST routes, and verify cancel rejects malformed
    //    bodies before accepting empty body or `{}` with application/json.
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
    let cancel_sid = to_cancel["session_id"].as_str().unwrap().to_owned();

    // 8a. Otherwise-valid JSON objects WITHOUT Content-Type, with text/plain,
    //     or with malformed/comma-combined JSON Content-Type headers MUST return
    //     415 Unsupported Media Type across all five provider POST routes with
    //     zero state mutations or probes.
    let calls_before_ct = runner.calls().len();
    for (path, valid_obj_body) in [
        (
            "/api/v1/providers/kitchen-maple/verify".to_owned(),
            r#"{"model":"maple/kimi-k2-5"}"#,
        ),
        (
            "/api/v1/providers/kitchen-maple/disconnect".to_owned(),
            r#"{"force":true}"#,
        ),
        (
            "/api/v1/providers/onboarding/start".to_owned(),
            r#"{"provider_id":"antigravity","uses":["interactive_sessions"],"mechanism":"browser_callback"}"#,
        ),
        (
            format!("/api/v1/providers/onboarding/{cancel_sid}/submit"),
            r#"{"account_label":"No Content-Type"}"#,
        ),
        (
            format!("/api/v1/providers/onboarding/{cancel_sid}/cancel"),
            r#"{}"#,
        ),
    ] {
        for bad_ct in [
            None,
            Some("text/plain"),
            Some("application/json; charset=utf-8, text/plain"),
            Some("application/foo, text/plain+json"),
            Some("application/json, application/json"),
            Some("application/+json"),
            Some("application/json;"),
        ] {
            let (st_bad_ct, resp_bad_ct) =
                send_raw(&state, Method::POST, &path, true, bad_ct, valid_obj_body).await;
            assert_eq!(
                st_bad_ct,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "valid JSON object with Content-Type={bad_ct:?} on {path} must return 415: {resp_bad_ct}"
            );
        }
    }

    // 8a-ii. Whitespace-only bodies MUST NOT receive the optional-body default:
    //        without Content-Type they return 415, and with application/json
    //        they return 400 Bad Request, with zero state mutations or probes.
    for opt_path in [
        "/api/v1/providers/kitchen-maple/verify".to_owned(),
        "/api/v1/providers/kitchen-maple/disconnect".to_owned(),
        format!("/api/v1/providers/onboarding/{cancel_sid}/cancel"),
    ] {
        let (st_ws_no_ct, resp_ws_no_ct) =
            send_raw(&state, Method::POST, &opt_path, true, None, " ").await;
        assert_eq!(
            st_ws_no_ct,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "whitespace-only body without Content-Type on {opt_path} must return 415: {resp_ws_no_ct}"
        );
        let (st_ws_json, resp_ws_json) = send_raw(
            &state,
            Method::POST,
            &opt_path,
            true,
            Some("application/json"),
            "   ",
        )
        .await;
        assert_eq!(
            st_ws_json,
            StatusCode::BAD_REQUEST,
            "whitespace-only JSON body on {opt_path} must return 400: {resp_ws_json}"
        );
    }

    // 8a-iii. Unsupported provider use (`kitchen-maple` + `usage_reporting`),
    //         unsupported mechanism (`kitchen-maple` + `browser_callback`),
    //         missing `api_key` (`{}` / `{"api_key": null}`) on ApiKey onboarding,
    //         and empty/blank native completion submit MUST return 400 Bad Request
    //         with zero probes and no state mutation.
    for bad_start_body in [
        json!({
            "provider_id": "kitchen-maple",
            "uses": ["usage_reporting"],
            "mechanism": "api_key",
        }),
        json!({
            "provider_id": "kitchen-maple",
            "uses": ["autonomous_coding"],
            "mechanism": "browser_callback",
        }),
    ] {
        let (st_bad_start, resp_bad_start) = send_json(
            &state,
            Method::POST,
            "/api/v1/providers/onboarding/start",
            true,
            Some(bad_start_body),
        )
        .await;
        assert_eq!(st_bad_start, StatusCode::BAD_REQUEST, "{resp_bad_start}");
    }

    for bad_native_body in [json!({}), json!({ "account_label": "   " })] {
        let (st_bad_native, resp_bad_native) = send_json(
            &state,
            Method::POST,
            &format!("/api/v1/providers/onboarding/{cancel_sid}/submit"),
            true,
            Some(bad_native_body),
        )
        .await;
        assert_eq!(st_bad_native, StatusCode::BAD_REQUEST, "{resp_bad_native}");
    }

    let (st_km, km_sess) = send_json(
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
    assert_eq!(st_km, StatusCode::OK, "{km_sess}");
    let km_sid = km_sess["session_id"].as_str().unwrap();
    for missing_payload in [json!({}), json!({ "api_key": null })] {
        let (st_missing, resp_missing) = send_json(
            &state,
            Method::POST,
            &format!("/api/v1/providers/onboarding/{km_sid}/submit"),
            true,
            Some(missing_payload),
        )
        .await;
        assert_eq!(st_missing, StatusCode::BAD_REQUEST, "{resp_missing}");
    }
    let (st_km_cancel, _) = send_json(
        &state,
        Method::POST,
        &format!("/api/v1/providers/onboarding/{km_sid}/cancel"),
        true,
        None,
    )
    .await;
    assert_eq!(st_km_cancel, StatusCode::OK);

    assert_eq!(
        runner.calls().len(),
        calls_before_ct,
        "415/400 rejections must never invoke coding probes"
    );
    assert_eq!(
        write_db
            .read_handle()
            .get_provider_connection(kitchen_maple_id.clone())
            .await
            .unwrap()
            .expect("kitchen-maple intact"),
        maple_before
    );

    // 8b. Cancel rejects positional arrays, unknown fields, and duplicate keys
    //     with 400 Bad Request while keeping the session awaiting_user.
    for bad_cancel_body in ["[]", r#"{"extra":true}"#, r#"{"a":1,"a":2}"#] {
        let (st_bad, bad_resp) = send_raw(
            &state,
            Method::POST,
            &format!("/api/v1/providers/onboarding/{cancel_sid}/cancel"),
            true,
            Some("application/json"),
            bad_cancel_body,
        )
        .await;
        assert_eq!(
            st_bad,
            StatusCode::BAD_REQUEST,
            "malformed cancel payload {bad_cancel_body} must return 400: {bad_resp}"
        );
        let (st_get, still_awaiting) = send_json(
            &state,
            Method::GET,
            &format!("/api/v1/providers/onboarding/{cancel_sid}"),
            true,
            None,
        )
        .await;
        assert_eq!(st_get, StatusCode::OK);
        assert_eq!(still_awaiting["state"], "awaiting_user");
    }

    // 8c. Cancel still accepts an empty body without Content-Type (and `{}` with JSON).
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

    let (status, to_cancel_obj) = send_json(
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
    let cancel_obj_sid = to_cancel_obj["session_id"].as_str().unwrap();
    let (status, cancelled_obj) = send_json(
        &state,
        Method::POST,
        &format!("/api/v1/providers/onboarding/{cancel_obj_sid}/cancel"),
        true,
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cancelled_obj}");
    assert_eq!(cancelled_obj["state"], "cancelled");

    // 9. Disconnect rejects positional JSON arrays, unknown fields, and duplicate
    //    keys with 400 Bad Request (and non-empty bodies without Content-Type with
    //    415) before mutating persisted connection state.
    for (ct, raw, expected_status) in [
        (Some("application/json"), "[]", StatusCode::BAD_REQUEST),
        (
            Some("application/json"),
            "[[],true]",
            StatusCode::BAD_REQUEST,
        ),
        (None, "[[],true]", StatusCode::UNSUPPORTED_MEDIA_TYPE),
        (
            Some("application/json"),
            r#"{"use":["autonomous_coding"]}"#,
            StatusCode::BAD_REQUEST,
        ),
        (
            Some("application/json"),
            r#"{"force":false,"force":true}"#,
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (st, bad_disc) = send_raw(
            &state,
            Method::POST,
            "/api/v1/providers/kitchen-maple/disconnect",
            true,
            ct,
            raw,
        )
        .await;
        assert_eq!(
            st, expected_status,
            "malformed disconnect payload {raw} (ct={ct:?}) must return {expected_status}: {bad_disc}"
        );
        let still_connected = write_db
            .read_handle()
            .get_provider_connection(kitchen_maple_id.clone())
            .await
            .unwrap()
            .expect("kitchen-maple still present");
        assert_eq!(
            still_connected, maple_before,
            "rejected disconnect payload {raw} must not mutate kitchen-maple"
        );
    }

    cancel.cancel();
}

#[tokio::test]
async fn ghost_kitchen_remote_mode_surfaces_host_mode_and_refuses_local_cook_actions() {
    let (_tmp, state, _controller, _write_db, _runner, cancel) =
        setup_with_controller("remote").await;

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

struct LiveUsageStubRunner;

#[async_trait::async_trait]
impl order_up_adapters::command::CommandRunner for LiveUsageStubRunner {
    async fn run(
        &self,
        spec: order_up_adapters::command::CommandSpec,
    ) -> order_up_adapters::AdapterResult<order_up_adapters::command::CommandOutput> {
        if spec.args.iter().any(|a| a == "usage") {
            let payload = json!([
                {
                    "id": "maple:acct-secret-balance",
                    "sourceId": "maple",
                    "sourceLabel": "Maple",
                    "fetchedAt": "2026-12-29T23:00:00Z",
                    "successfulAt": "2026-12-29T23:00:00Z",
                    "report": {
                        "status": "available",
                        "planLabel": "Max",
                        "observedAt": "2026-12-29T23:00:00Z",
                        "windows": [],
                        "balances": [{
                            "id": "plan_credits",
                            "label": "Plan credits",
                            "unit": "credits",
                            "remaining": 99999,
                            "limit": 200000
                        }]
                    }
                }
            ]);
            return Ok(order_up_adapters::command::CommandOutput {
                status_code: Some(0),
                stdout: payload.to_string().into_bytes(),
                stderr: Vec::new(),
            });
        }
        Err(order_up_adapters::AdapterError::Unavailable {
            status: None,
            retry_after: None,
            message: format!("stub refused {}", spec.program),
        })
    }

    async fn run_tail(
        &self,
        spec: order_up_adapters::command::CommandSpec,
        _tail_bytes: usize,
    ) -> order_up_adapters::AdapterResult<order_up_adapters::command::CommandOutput> {
        self.run(spec).await
    }
}

struct LogFieldCollector(String);

impl tracing::field::Visit for LogFieldCollector {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = write!(&mut self.0, "{}={:?} ", field.name(), value);
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write as _;
        let _ = write!(&mut self.0, "{}={} ", field.name(), value);
    }
}

#[derive(Clone, Default)]
struct CapturingSubscriber(Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::Subscriber for CapturingSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::WARN
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut collector = LogFieldCollector(String::new());
        event.record(&mut collector);
        self.0.lock().unwrap().push(collector.0);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[tokio::test(flavor = "current_thread")]
async fn corrupted_provider_connections_fails_closed_and_suppresses_cached_usage() {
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
        "runtime": "local",
        "owner": "alice",
        "repositories": {},
    }))
    .unwrap();
    let deps = support::build_hermetic_controller_deps_with_runner(
        cfg,
        Arc::new(write_db.clone()),
        tmp.path(),
        Arc::new(LiveUsageStubRunner),
    );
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
        writer: Some(write_db.clone()),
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

    // 1. Healthy DB serves live Paseo usage as expected.
    let (st_ok, ok_snap) = send_json(
        &state,
        Method::GET,
        "/api/v1/providers/connections?refresh=true",
        false,
        None,
    )
    .await;
    assert_eq!(st_ok, StatusCode::OK, "{ok_snap}");
    assert!(
        ok_snap.to_string().contains("maple:acct-secret-balance"),
        "healthy DB should surface live usage reading: {ok_snap}"
    );

    // 2. Corrupt a persisted provider_connections row with a distinctive sentinel
    //    value inside `auth_json` so Serde decode fails with an unknown-variant error.
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO provider_connections \
         (provider_id, owner, install_json, auth_json, verification_json, usage_json, enrollment_json, updated_at, revision) \
         VALUES ('maple', 'operator', '{\"state\":\"ready\"}', '{\"state\":\"persisted_secret_sentinel_777\"}', '{\"state\":\"never_checked\"}', '{\"state\":\"unsupported\"}', '{\"state\":\"disabled\"}', '2026-12-29T23:00:00Z', 1)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    // Capture warning logs emitted by both HTTP error mapping and SSR fallback to
    // prove Serde diagnostics and persisted values never leak into warning logs.
    let log_capture = CapturingSubscriber::default();
    let _log_guard = tracing::subscriber::set_default(log_capture.clone());

    // 3. Both controller-backed `/api/v1/providers/connections` AND `/api/v1/providers`
    //    MUST fail closed (500) with the fixed generic message, redacting Serde
    //    diagnostics, persisted values, and cached usage balances.
    for ctrl_path in ["/api/v1/providers/connections", "/api/v1/providers"] {
        let (st_err, err_body) = send_json(&state, Method::GET, ctrl_path, false, None).await;
        assert_eq!(
            st_err,
            StatusCode::INTERNAL_SERVER_ERROR,
            "controller-backed {ctrl_path} must return 500 on corrupted DB: {err_body}"
        );
        assert_eq!(
            err_body["error"],
            "Failed to read or update provider connection state."
        );
        let err_str = err_body.to_string();
        assert!(!err_str.contains("persisted_secret_sentinel_777"));
        assert!(!err_str.contains("unknown variant"));
        assert!(!err_str.contains("maple:acct-secret-balance"));
        assert!(!err_str.contains("99999"));
    }

    // 4. The SSR helper `controller.providers_snapshot(false)` MUST suppress
    //    usage_reports and connections instead of leaking cached balances.
    let ssr_body = controller.providers_snapshot(false).await;
    assert_eq!(ssr_body["usage_stale"], true);
    assert_eq!(ssr_body["usage_reports"], json!([]));
    assert_eq!(ssr_body["connections"], json!([]));
    assert!(!ssr_body.to_string().contains("maple:acct-secret-balance"));
    assert!(!ssr_body.to_string().contains("99999"));

    // 5. Controller-free (read-only) server mode MUST also fail closed with a
    //    redacted 500 on both `/api/v1/providers/connections` and `/api/v1/providers`
    //    rather than returning HTTP 200 with an empty snapshot.
    let readonly_state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: None,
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
            now: Some(1_797_160_000.0),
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
        host_alias: Some("lab".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-29 23:00:00 UTC)),
        metrics: Arc::new(ServerMetrics::default()),
    });
    for readonly_path in ["/api/v1/providers/connections", "/api/v1/providers"] {
        let (st_ro, ro_body) =
            send_json(&readonly_state, Method::GET, readonly_path, false, None).await;
        assert_eq!(
            st_ro,
            StatusCode::INTERNAL_SERVER_ERROR,
            "controller-free {readonly_path} must fail closed on corrupted DB: {ro_body}"
        );
        assert_eq!(
            ro_body["error"],
            "Failed to read or update provider connection state."
        );
        let ro_str = ro_body.to_string();
        assert!(!ro_str.contains("persisted_secret_sentinel_777"));
        assert!(!ro_str.contains("unknown variant"));
    }

    // 6. Verify captured warning logs contain sanitized error categories only
    //    and NEVER contain the persisted sentinel or raw Serde diagnostics.
    drop(_log_guard);
    let captured_logs = log_capture.0.lock().unwrap().join("\n");
    assert!(
        captured_logs.contains("provider API internal error"),
        "expected provider_api_error warning in logs: {captured_logs}"
    );
    assert!(
        captured_logs.contains("suppressing usage projections"),
        "expected SSR fallback warning in logs: {captured_logs}"
    );
    assert!(
        captured_logs.contains("invalid_data"),
        "expected sanitized error_category in logs: {captured_logs}"
    );
    assert!(
        !captured_logs.contains("persisted_secret_sentinel_777"),
        "persisted sentinel leaked into logs: {captured_logs}"
    );
    assert!(
        !captured_logs.contains("unknown variant"),
        "raw Serde diagnostic leaked into logs: {captured_logs}"
    );

    cancel.cancel();
}

#[tokio::test]
async fn operator_verify_endpoint_enforces_no_model_and_live_paseo_evidence_without_probing() {
    let (_tmp, state, _controller, write_db, runner, cancel) = setup_with_controller("local").await;

    // Disconnect operator OpenRouter first.
    let (disc_status, disc_body) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/openrouter/disconnect",
        true,
        Some(json!({})),
    )
    .await;
    assert_eq!(disc_status, StatusCode::OK, "{disc_body}");
    assert_eq!(
        disc_body["effect"]["upstream_revocation"]["mode"],
        "provider_dashboard_required"
    );

    // Operator verify rejects `model` override (never runs coding inference).
    let (model_status, model_body) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/openrouter/verify",
        true,
        Some(json!({ "model": "openai/gpt-5" })),
    )
    .await;
    assert_eq!(model_status, StatusCode::BAD_REQUEST, "{model_body}");
    assert!(runner.calls().is_empty());

    // When Paseo cannot report live availability or fresh usage, operator verify
    // fails closed with 409 Conflict and preserves AuthState::Missing without
    // executing any isolated-cook coding probe.
    let (offline_status, offline_body) = send_json(
        &state,
        Method::POST,
        "/api/v1/providers/openrouter/verify",
        true,
        Some(json!({})),
    )
    .await;
    assert_eq!(offline_status, StatusCode::CONFLICT, "{offline_body}");
    let calls = runner.calls();
    assert!(
        calls
            .iter()
            .all(|c| !c.program.contains("order-up-cook")
                && !c.program.contains("order-up-verifier")),
        "operator verify must never run coding probes, got: {calls:?}"
    );
    let stored = write_db
        .read_handle()
        .get_provider_connection(ProviderInstanceId::parse("openrouter").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.auth, AuthState::Missing);

    cancel.cancel();
}
