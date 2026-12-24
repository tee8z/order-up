use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::kinds::{KindDefinition, StationDef};
use order_up_db::{CreateOrderRequest, KeepKindVersionRequest, OrderUpWriteDb};
use order_up_server::router::{router, LOCAL_API_HEADER, LOCAL_API_TOKEN_HEADER};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::json;
use sole_writer::Writer;
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn refit_v1() -> KindDefinition {
    KindDefinition {
        kind: "refit".to_owned(),
        version: 1,
        name: "Refit".to_owned(),
        description: "Standard code refit.".to_owned(),
        suggest_for: vec![],
        inputs: vec!["issue".to_owned()],
        stations: vec![
            StationDef {
                id: "intake".to_owned(),
                name: "Intake brief".to_owned(),
                kind: "record".to_owned(),
                needs: vec!["issue".to_owned()],
                expects: vec![],
                produces: vec!["brief".to_owned()],
                decider: "agent".to_owned(),
                task: None,
                segment: None,
                segment_version: None,
                fanout: None,
            },
            StationDef {
                id: "approve".to_owned(),
                name: "Owner sign-off".to_owned(),
                kind: "decision".to_owned(),
                needs: vec!["brief".to_owned()],
                expects: vec![],
                produces: vec!["approval".to_owned()],
                decider: "owner".to_owned(),
                task: None,
                segment: None,
                segment_version: None,
                fanout: None,
            },
        ],
    }
}

fn refit_v2() -> KindDefinition {
    let mut def = refit_v1();
    def.version = 2;
    def.stations.push(StationDef {
        id: "post".to_owned(),
        name: "Post-check".to_owned(),
        kind: "record".to_owned(),
        needs: vec!["approval".to_owned()],
        expects: vec![],
        produces: vec!["verified".to_owned()],
        decider: "owner".to_owned(),
        task: None,
        segment: None,
        segment_version: None,
        fanout: None,
    });
    def
}

fn repair_v1() -> KindDefinition {
    KindDefinition {
        kind: "repair".to_owned(),
        version: 1,
        name: "Repair".to_owned(),
        description: "Incident repair.".to_owned(),
        suggest_for: vec![],
        inputs: vec!["issue".to_owned()],
        stations: vec![StationDef {
            id: "repro".to_owned(),
            name: "Reproduce".to_owned(),
            kind: "record".to_owned(),
            needs: vec!["issue".to_owned()],
            expects: vec![],
            produces: vec!["repro".to_owned()],
            decider: "owner".to_owned(),
            task: None,
            segment: None,
            segment_version: None,
            fanout: None,
        }],
    }
}

async fn setup_writable_app(
    api_token: Option<&str>,
) -> (TempDir, AppState, OrderUpWriteDb, Writer, String) {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 8, Some(metrics.clone()))
        .await
        .unwrap();
    write_db
        .mutations()
        .clock()
        .pin(Some(datetime!(2026-12-09 18:00:00 UTC)));

    write_db
        .keep_kind_version(KeepKindVersionRequest {
            definition: refit_v1(),
            sha256: "sha-refit-1".to_owned(),
        })
        .await
        .unwrap();
    write_db
        .keep_kind_version(KeepKindVersionRequest {
            definition: refit_v2(),
            sha256: "sha-refit-2".to_owned(),
        })
        .await
        .unwrap();
    write_db
        .keep_kind_version(KeepKindVersionRequest {
            definition: repair_v1(),
            sha256: "sha-repair-1".to_owned(),
        })
        .await
        .unwrap();

    let order_id = write_db
        .create_order(CreateOrderRequest {
            kind: "refit".to_owned(),
            version: 1,
            issue_id: 90,
            identifier: "LAB-90".to_owned(),
            target_id: "order-up".to_owned(),
            title: "Router security and decision controls".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap()
        .order_id;
    write_db.create_offer(order_id.clone(), 2).await.unwrap();

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(1_796_840_000.0),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: Some("https://paseo.lab.example".to_owned()),
        paseo_cgroup: None,
    });

    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: None,
        api_write_token: api_token.map(str::to_owned),
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: None,
        fallback_registry: ProjectRegistry::default(),
        limits: Limits::default(),
        live_environments: vec!["staging".to_owned()],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: Some("https://paseo.lab.example".to_owned()),
        host_alias: None,
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-09 18:00:00 UTC)),
        metrics,
    });

    (tmp, state, write_db, writer, order_id)
}

async fn send(
    app: &axum::Router,
    req: Request<Body>,
) -> (StatusCode, axum::http::HeaderMap, String) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        headers,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

#[tokio::test]
async fn read_only_mode_disables_controls_and_rejects_all_writes_with_405() {
    let (_tmp, mut state, _wdb, writer, order_id) = setup_writable_app(None).await;
    // Simulate --read-only mode (no writer handle).
    state.make_mut().writer = None;
    let app = router(state);

    // /calls and /orders/{id} render decision controls cleanly disabled with strict form-action 'none'.
    for path in ["/calls".to_owned(), format!("/orders/{order_id}")] {
        let req = Request::builder()
            .method(Method::GET)
            .uri(&path)
            .header(header::HOST, "order-up.lab.example")
            .body(Body::empty())
            .unwrap();
        let (status, headers, body) = send(&app, req).await;
        assert_eq!(status, StatusCode::OK, "path={path}");
        assert!(
            headers
                .get(header::CONTENT_SECURITY_POLICY)
                .unwrap()
                .to_str()
                .unwrap()
                .contains("form-action 'none'"),
            "read-only CSP must block form-action"
        );
        assert!(
            body.contains("disabled"),
            "controls must be disabled in --read-only"
        );
        assert!(body.contains("Disabled in --read-only mode"));
    }

    // Mutating requests return 405 even with valid Origin + Sec-Fetch-Site.
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/orders/{order_id}/record"))
        .header(header::HOST, "order-up.lab.example")
        .header(header::ORIGIN, "https://order-up.lab.example")
        .header("sec-fetch-site", "same-origin")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from("station=intake&expected_rev=1&reason=hi"))
        .unwrap();
    let (status, _, _) = send(&app, req).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);

    // Malformed mutation on `/api/v1/desk` in read-only mode must still return 405
    // (writer check precedes mutation payload decoding), not HTTP 200 `{refused}`.
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/desk")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"action": "record"}).to_string()))
        .unwrap();
    let (status, headers, _) = send(&app, req).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        headers.get(header::ALLOW).and_then(|v| v.to_str().ok()),
        Some("GET, HEAD")
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn browser_csrf_guard_rejects_cross_site_bad_or_missing_origin_and_admits_same_origin() {
    let (_tmp, state, _wdb, writer, order_id) = setup_writable_app(None).await;
    let app = router(state);
    let uri = format!("/orders/{order_id}/record");
    let form_body = "station=intake&expected_rev=1&entry=produced&reason=brief+done";

    // 1. Missing both Origin and Sec-Fetch-Site -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(header::HOST, "order-up.lab.example")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form_body))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 2. Sec-Fetch-Site: cross-site (even with valid Origin) -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(header::HOST, "order-up.lab.example")
        .header(header::ORIGIN, "https://order-up.lab.example")
        .header("sec-fetch-site", "cross-site")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form_body))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 3. Mismatched Origin -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(header::HOST, "order-up.lab.example")
        .header(header::ORIGIN, "https://attacker.example")
        .header("sec-fetch-site", "same-origin")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form_body))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 4. Origin: null -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(header::HOST, "order-up.lab.example")
        .header(header::ORIGIN, "null")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form_body))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 5. Scheme downgrade http:// on tunnel host -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(header::HOST, "order-up.lab.example")
        .header(header::ORIGIN, "http://order-up.lab.example")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form_body))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 6. Valid same-origin HTTPS Origin + Sec-Fetch-Site: same-origin -> 200 OK & writes evidence!
    let req = Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(header::HOST, "order-up.lab.example")
        .header(header::ORIGIN, "https://order-up.lab.example")
        .header("sec-fetch-site", "same-origin")
        .header("HX-Request", "true")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form_body))
        .unwrap();
    let (status, headers, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert!(headers
        .get(header::CONTENT_SECURITY_POLICY)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("form-action 'self'"));
    assert!(body.contains("Evidence recorded for Intake brief"));

    // 7. Browser offer acceptance (POST /orders/{id}/offers/decide) from /calls keeps #calls-board intact!
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/orders/{order_id}/offers/decide"))
        .header(header::HOST, "order-up.lab.example")
        .header("sec-fetch-site", "same-origin")
        .header("HX-Request", "true")
        .header("HX-Target", "calls-board")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(
            "decision=accept&version=2&expected_rev=1&reason=take+v2",
        ))
        .unwrap();
    let (status, _, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert!(
        body.contains(r#"id="calls-board""#),
        "calls POST must return #calls-board: {body}"
    );
    let root = body
        .split_once(r#"id="calls-board""#)
        .unwrap()
        .1
        .split('>')
        .next()
        .unwrap();
    assert!(
        !root.contains("hx-trigger"),
        "Polling would discard form edits"
    );
    assert!(body.contains("Refit version 2"));
    assert!(
        body.contains(r#"hx-swap-oob="outerHTML""#),
        "OOB topbar update expected: {body}"
    );

    // 8. Re-submitting against stale expected_rev=1 returns 409 Conflict (RouteMoved)
    // and retargets #write-feedback so HTMX never destroys the form container.
    let req = Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(header::HOST, "order-up.lab.example")
        .header(header::ORIGIN, "https://order-up.lab.example")
        .header("HX-Request", "true")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form_body))
        .unwrap();
    let (status, headers, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::CONFLICT, "body={body}");
    assert!(body.contains("Route moved"));
    assert_eq!(
        headers.get("hx-retarget").and_then(|v| v.to_str().ok()),
        Some("#write-feedback")
    );
    assert_eq!(
        headers.get("hx-reswap").and_then(|v| v.to_str().ok()),
        Some("innerHTML")
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn local_api_write_guard_actor_permissions_route_moved_and_429_backpressure() {
    let (_tmp, state, write_db, writer, order_id) =
        setup_writable_app(Some("secret-local-tok")).await;
    let app = router(state);
    let record_uri = format!("/api/v1/orders/{order_id}/record");

    // 1. Tunnel host rejected on /api/v1/* writes (loopback-only) -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&record_uri)
        .header(header::HOST, "order-up.lab.example")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"station": "intake", "reason": "hi", "expected_rev": 1}).to_string(),
        ))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 2. Loopback without X-Order-Up-Local: 1 -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&record_uri)
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"station": "intake", "reason": "hi", "expected_rev": 1}).to_string(),
        ))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 3. Loopback with wrong X-Order-Up-Token -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&record_uri)
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "wrong")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"station": "intake", "reason": "hi", "expected_rev": 1}).to_string(),
        ))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 4. Actor permission check: agent:codex cannot record owner-decided `approve` -> 403
    let req = Request::builder()
        .method(Method::POST)
        .uri(&record_uri)
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "station": "approve",
                "actor": "agent:codex",
                "reason": "self-approving",
                "payload": {"options": ["approve", "hold"], "choice": "approve"},
                "expected_rev": 1
            })
            .to_string(),
        ))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

    // 5. RouteMoved check: stale expected_rev=99 -> 409 Conflict with {"moved": true}
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/v1/orders/{order_id}/amend"))
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "amendment": "skip",
                "stations": ["approve"],
                "reason": "stale",
                "expected_rev": 99
            })
            .to_string(),
        ))
        .unwrap();
    let (status, _, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::CONFLICT, "body={body}");
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["moved"], true);

    // 6. Full write queue -> 429 Too Many Requests with Retry-After: 1
    let full = write_db.mutations().fill_queue().await;
    let req = Request::builder()
        .method(Method::POST)
        .uri(&record_uri)
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"station": "intake", "actor": "agent:codex", "reason": "queue full", "expected_rev": 1}).to_string(),
        ))
        .unwrap();
    let (status, headers, _) = send(&app, req).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(headers.get(header::RETRY_AFTER).unwrap(), "1");
    drop(full);

    // 7. Durable split begin + finish over local API succeeds cleanly.
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/v1/orders/{order_id}/splits/begin"))
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "expected_rev": 1,
                "kind": "repair",
                "title": "Follow-up repair",
                "project_id": 1,
                "parent_identifier": "LAB-90",
                "reason": "separate incident"
            })
            .to_string(),
        ))
        .unwrap();
    let (status, _, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert!(body.contains("succeeded"));

    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/v1/orders/{order_id}/splits/finish"))
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "expected_rev": 1,
                "issue_id": 901,
                "identifier": "LAB-901",
                "reason": "linked issue"
            })
            .to_string(),
        ))
        .unwrap();
    let (status, _, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert!(body.contains("succeeded"));

    // 8. Phase activity, deployment, browser review, and RPC endpoints enforce local-API guard.
    let act_body = json!({
        "run_id": "run-90",
        "attempt": 1,
        "target": "order-up",
        "revision": "abcdef123456",
        "pid": 9001,
        "boot": "boot-90",
        "started": "2026-12-09T18:00:00Z"
    })
    .to_string();
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/phase/activity")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(act_body.clone()))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::OK);

    let req = Request::builder()
        .method(Method::DELETE)
        .uri("/api/v1/phase/activity")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(act_body))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::OK);

    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/browser-review/check")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "session": "sess-90",
                "head": "abcdef123456",
                "criterion": "shows nav",
                "step": 1
            })
            .to_string(),
        ))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::OK);

    // /api/v1/rpc returns 503 when --controller is not attached (read-write web only).
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/rpc")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"action": "coder_slots"}).to_string()))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::SERVICE_UNAVAILABLE);

    // 9. Loopback plugin HTTP endpoints: /api/v1/desk (detail, record, stale refused),
    //    /api/v1/delivery, /api/v1/board, and /api/v1/titles.
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/desk")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"action": "detail", "order_id": order_id}).to_string(),
        ))
        .unwrap();
    let (status, _, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    let desk_det: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(desk_det["detail"]["order"]["id"], order_id);

    // Stale expected_rev through /api/v1/desk returns 200 with {"refused": {"moved": true}}
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/desk")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "action": "amend",
                "amendment": "skip",
                "order_id": order_id,
                "expected_rev": 99,
                "stations": ["approve"],
                "reason": "stale rev via desk"
            })
            .to_string(),
        ))
        .unwrap();
    let (status, _, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    let desk_ref: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(desk_ref["refused"]["moved"], true);

    // /api/v1/delivery returns valid Delivery JSON
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/delivery")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"kind": "inbox", "issueId": 90}).to_string(),
        ))
        .unwrap();
    let (status, _, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    let deliv: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(deliv["attempts"].is_array());
    assert!(deliv["phases"].is_array());

    // /api/v1/board returns valid Board JSON
    let req = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/board")
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    let (status, _, body) = send(&app, req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    let board: serde_json::Value = serde_json::from_str(&body).unwrap();
    // The plugin uses this fallback identifier in persistent discussion keys.
    assert_eq!(board["plan"], "LAB-PLAN-1");
    assert!(board["streams"].is_array());
    assert!(board["nodes"].is_array());

    // /api/v1/titles returns 200 ok
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/titles")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "secret-local-tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({}).to_string()))
        .unwrap();
    assert_eq!(send(&app, req).await.0, StatusCode::OK);

    // 10. /api/v1/job-events/bind-thread enforces loopback + x-order-up-local
    //     while allowing acp-bridge callbacks without ORDER_UP_API_TOKEN.
    let bind_body = json!({
        "nonce": "0".repeat(32),
        "agent": "a".repeat(64),
        "channel_id": uuid::Uuid::new_v4().to_string(),
        "thread_root": "b".repeat(64),
    })
    .to_string();
    let remote_bind = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/job-events/bind-thread")
        .header(header::HOST, "order-up.lab.example")
        .header(LOCAL_API_HEADER, "1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(bind_body.clone()))
        .unwrap();
    assert_eq!(send(&app, remote_bind).await.0, StatusCode::FORBIDDEN);

    let missing_hdr_bind = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/job-events/bind-thread")
        .header(header::HOST, "127.0.0.1:8741")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(bind_body.clone()))
        .unwrap();
    assert_eq!(send(&app, missing_hdr_bind).await.0, StatusCode::FORBIDDEN);

    let local_bind = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/job-events/bind-thread")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(bind_body))
        .unwrap();
    // Reaches handler without LOCAL_API_TOKEN_HEADER (503 because controller is None).
    assert_eq!(
        send(&app, local_bind).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn sole_writer_observer_metrics_readiness_operations_and_outcome_unknown() {
    use std::time::Duration;

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let options = sole_writer::OpenOptions::new(&db_path, 4)
        .reader_max_connections(2)
        .queue_wait(Duration::from_millis(100));
    let (write_db, writer) = OrderUpWriteDb::open_with_options(options, Some(metrics.clone()))
        .await
        .unwrap();
    write_db
        .mutations()
        .clock()
        .pin(Some(datetime!(2026-12-09 18:00:00 UTC)));

    write_db
        .keep_kind_version(KeepKindVersionRequest {
            definition: refit_v1(),
            sha256: "sha-refit-1".to_owned(),
        })
        .await
        .unwrap();
    write_db
        .keep_kind_version(KeepKindVersionRequest {
            definition: repair_v1(),
            sha256: "sha-repair-1".to_owned(),
        })
        .await
        .unwrap();
    let order_id = write_db
        .create_order(CreateOrderRequest {
            kind: "refit".to_owned(),
            version: 1,
            issue_id: 95,
            identifier: "LAB-95".to_owned(),
            target_id: "order-up".to_owned(),
            title: "Full sole-writer integration".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap()
        .order_id;

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(1_796_840_000.0),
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
        fixed_now: None, // Uses sole-writer's pinned WriterClock directly!
        metrics: metrics.clone(),
    });
    assert_eq!(state.now(), datetime!(2026-12-09 18:00:00 UTC));
    let app = router(state.clone());

    // 1. Dedicated 1-connection health pool answers /ready even when the entire read pool is saturated.
    let c1 = write_db.readers().acquire().await.unwrap();
    let c2 = write_db.readers().acquire().await.unwrap();
    let req = Request::builder()
        .method(Method::GET)
        .uri("/ready")
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    let (status, _, body) = tokio::time::timeout(Duration::from_secs(1), send(&app, req))
        .await
        .expect("/ready must not block on saturated read pool");
    assert_eq!(status, StatusCode::OK, "body={body}");
    drop((c1, c2));

    // 2. Trigger a rolled-back write (stale rev) and a rejected write (full queue),
    //    then verify WriterObserver Prometheus metrics on /metrics.
    let stale_req = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/v1/orders/{order_id}/record"))
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"station": "intake", "reason": "stale", "expected_rev": 99}).to_string(),
        ))
        .unwrap();
    assert_eq!(send(&app, stale_req).await.0, StatusCode::CONFLICT);

    let full = write_db.mutations().fill_queue().await;
    let desk_full = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/desk")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "action": "record",
                "order_id": order_id,
                "station": "intake",
                "reason": "full",
                "expected_rev": 1
            })
            .to_string(),
        ))
        .unwrap();
    let (status, headers, _) = send(&app, desk_full).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(headers.get(header::RETRY_AFTER).unwrap(), "1");
    drop(full);

    let metrics_req = Request::builder()
        .method(Method::GET)
        .uri("/metrics")
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    let (status, _, metrics_body) = send(&app, metrics_req).await;
    assert_eq!(status, StatusCode::OK);
    assert!(metrics_body.contains("order_up_writer_active 0"));
    assert!(metrics_body.contains("order_up_writer_outcomes_total{outcome=\"committed\"} 3"));
    assert!(metrics_body.contains("order_up_writer_outcomes_total{outcome=\"rolled_back\"} 1"));
    assert!(metrics_body.contains("order_up_writer_outcomes_total{outcome=\"rejected\"} 1"));
    assert!(metrics_body.contains("order_up_writer_duration_seconds_count 4"));

    // 3. GET /api/v1/operations/{id}: invalid UUID -> 400, unknown UUID -> 404,
    //    queued durable command -> 200 "queued", then "succeeded" after writer hold releases.
    let bad_op = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/operations/not-a-uuid")
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&app, bad_op).await.0, StatusCode::BAD_REQUEST);

    let unknown_op = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/v1/operations/{}", uuid::Uuid::new_v4()))
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&app, unknown_op).await.0, StatusCode::NOT_FOUND);

    let (reached, release) = write_db.mutations().hold();
    reached.await.unwrap();

    let cmd = order_up_db::DurableSplitCommand::BeginSplit(order_up_db::BeginSplitRequest {
        order_id: order_id.clone(),
        expected_rev: 1,
        kind: "repair".to_owned(),
        title: "Held split".to_owned(),
        description: None,
        project_id: 1,
        parent_identifier: "LAB-95".to_owned(),
        reason: "status check".to_owned(),
        actor: order_up_core::actor::Actor::Owner,
    });
    let op_id = cmd.operation_id();
    let queued = write_db.submit_durable_split(cmd).await.unwrap();
    assert_eq!(queued.state, sole_writer::durable::State::Queued);

    let op_uri = format!("/api/v1/operations/{op_id}");
    let queued_req = Request::builder()
        .method(Method::GET)
        .uri(&op_uri)
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    let (status, _, body) = send(&app, queued_req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    let rcpt: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(rcpt["state"], "queued");

    // 4. While still held, an ordinary HTTP write exceeds queue_wait (100ms) -> 503 OutcomeUnknown,
    //    yet still commits once the hold releases!
    let slow_write = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/v1/orders/{order_id}/record"))
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "station": "intake",
                "actor": "agent:codex",
                "reason": "commits after hold",
                "expected_rev": 1
            })
            .to_string(),
        ))
        .unwrap();
    let (status, _, body) = send(&app, slow_write).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body={body}");

    let _ = release.send(());

    // Wait for durable op to complete and verify GET /api/v1/operations/{id} returns "succeeded".
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let req = Request::builder()
            .method(Method::GET)
            .uri(&op_uri)
            .header(header::HOST, "127.0.0.1:8741")
            .body(Body::empty())
            .unwrap();
        let (st, _, body) = send(&app, req).await;
        assert_eq!(st, StatusCode::OK);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        if parsed["state"] == "succeeded" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "op did not finish: {body}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Verify the timed-out write still committed behind the scenes and incremented reply_lost.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if metrics
            .writer_reply_lost_total
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 1
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected timed-out write to finish and record reply_lost"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Read-only mode can also read committed durable receipts via GET /api/v1/operations/{id}.
    let mut ro_state = state.clone();
    ro_state.make_mut().writer = None;
    let ro_app = router(ro_state);
    let ro_op = Request::builder()
        .method(Method::GET)
        .uri(&op_uri)
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    let (status, _, body) = send(&ro_app, ro_op).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert!(body.contains("succeeded"));

    // 5. stop_readiness() immediately flips /ready to 503 Service Unavailable.
    state.db.stop_readiness();
    let unready_req = Request::builder()
        .method(Method::GET)
        .uri("/ready")
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    let (status, _, body) = send(&app, unready_req).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body={body}");
    let ready_json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(ready_json["ready"], false);

    close_writer(writer).await;

    // 6. Aborting the Writer task flips /ready to 503 even without stop_readiness().
    let (write_db2, writer2) = OrderUpWriteDb::open(&db_path, 4, None).await.unwrap();
    let mut state2 = state;
    {
        let inner = state2.make_mut();
        inner.db = write_db2.read_handle();
        inner.writer = Some(write_db2);
    }
    let app2 = router(state2);
    assert_eq!(
        send(
            &app2,
            Request::builder()
                .method(Method::GET)
                .uri("/ready")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap()
        )
        .await
        .0,
        StatusCode::OK
    );
    writer2.abort_for_test().await;
    assert_eq!(
        send(
            &app2,
            Request::builder()
                .method(Method::GET)
                .uri("/ready")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap()
        )
        .await
        .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn api_write_token_enforced_uniformly_on_all_html_form_post_routes() {
    let token = "form-write-secret-token-0123456789abcdef";
    let (_tmp, state, _wdb, writer, order_id) = setup_writable_app(Some(token)).await;
    let app = router(state);

    let routes = [
        "/git-queue/approve".to_owned(),
        "/evals/run".to_owned(),
        "/health/promote-rule".to_owned(),
        "/health/consolidate".to_owned(),
        format!("/orders/{order_id}/record"),
        format!("/orders/{order_id}/amend"),
        format!("/orders/{order_id}/offers/decide"),
    ];

    for route in &routes {
        // Loopback Host + matching Origin + Sec-Fetch-Site without X-Order-Up-Token -> 403
        let req_missing = Request::builder()
            .method(Method::POST)
            .uri(route)
            .header(header::HOST, "127.0.0.1:8741")
            .header(header::ORIGIN, "http://127.0.0.1:8741")
            .header("sec-fetch-site", "same-origin")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::empty())
            .unwrap();
        let (status, _, body) = send(&app, req_missing).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "missing token must be rejected on {route}, got {status}: {body}"
        );

        // Wrong X-Order-Up-Token -> 403 (even on configured --allow-host)
        let req_wrong = Request::builder()
            .method(Method::POST)
            .uri(route)
            .header(header::HOST, "order-up.lab.example")
            .header(header::ORIGIN, "https://order-up.lab.example")
            .header("sec-fetch-site", "same-origin")
            .header("x-order-up-token", "wrong-token")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::empty())
            .unwrap();
        let (status, _, body) = send(&app, req_wrong).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "wrong token must be rejected on {route}, got {status}: {body}"
        );

        // Valid X-Order-Up-Token passes write_security_guard (reaches Form extractor -> 422)
        let req_valid = Request::builder()
            .method(Method::POST)
            .uri(route)
            .header(header::HOST, "127.0.0.1:8741")
            .header(header::ORIGIN, "http://127.0.0.1:8741")
            .header("sec-fetch-site", "same-origin")
            .header("x-order-up-token", token)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::empty())
            .unwrap();
        let (status, _, body) = send(&app, req_valid).await;
        assert_ne!(
            status,
            StatusCode::FORBIDDEN,
            "valid token should pass write_security_guard on {route}, got {status}: {body}"
        );
    }

    close_writer(writer).await;
}

#[tokio::test]
async fn coder_shadow_requires_local_owner_and_returns_only_the_policy_check() {
    use sqlx::sqlite::SqliteConnectOptions;
    use sqlx::ConnectOptions;
    let (tmp, mut state, _db, writer, _) = setup_writable_app(Some("owner")).await;
    let mut conn = SqliteConnectOptions::new()
        .filename(tmp.path().join("runs.sqlite3"))
        .connect()
        .await
        .unwrap();
    sqlx::raw_sql(r#"
        INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated)
        VALUES ('r',1,'secret','secret','secret','fp','coding','now','now');
        INSERT INTO coding_sessions(run_id,attempt,session,base,bundle,provider,model,preferences,deadline)
        VALUES ('r',1,'secret-session','base','secret','secret-provider','model-a','{"revision":1,"coder":null}',0);
        INSERT INTO rounds(run_id,attempt,round,kind,outcome,detail)
        VALUES ('r',1,1,'coder_assignment','assigned','{
          "assignment_version":1,"role":"implement","session":"secret-session",
          "coder":{"provider":"secret-provider","model":"model-a"},
          "routing":{"version":1,"preferences_revision":1,"reason":"priority","selected_index":0,
              "candidates":[{"adapter":"codex","model":"model-a"},{"adapter":"claude","model":"model-b"}],
              "shadow":{"model":"first_full_failure_beta_v1","status":"ranked","recommended_index":1,
                  "secret":"secret","scores":[{"observations":18,"failure_probability":0.9,"extra":"secret"},
                  {"observations":18,"failure_probability":0.1}]}}}');
    "#).execute(&mut conn).await.unwrap();
    let app = router(state.clone());
    let request = |host: &str| {
        Request::builder()
            .uri("/api/v1/runs/r/coder-shadow")
            .header(header::HOST, host)
            .header(LOCAL_API_HEADER, "1")
    };
    let owner = || request("localhost").header(LOCAL_API_TOKEN_HEADER, "owner");
    for denied in [
        request("localhost"),
        request("localhost").header(LOCAL_API_TOKEN_HEADER, "wrong"),
        request("order-up.lab.example").header(LOCAL_API_TOKEN_HEADER, "owner"),
        owner().header(header::AUTHORIZATION, "Bearer observer"),
        owner().header(header::ORIGIN, "https://unrelated.example"),
        Request::builder()
            .method(Method::HEAD)
            .uri("/api/v1/runs/r/coder-shadow")
            .header(header::HOST, "localhost")
            .header(LOCAL_API_TOKEN_HEADER, "owner"),
    ] {
        let (status, _, _) = send(&app, denied.body(Body::empty()).unwrap()).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    state.make_mut().api_write_token = None;
    assert_eq!(
        send(&router(state), owner().body(Body::empty()).unwrap())
            .await
            .0,
        StatusCode::FORBIDDEN
    );

    let (status, headers, body) = send(&app, owner().body(Body::empty()).unwrap()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        json!({
            "model":"first_full_failure_beta_v1","status":"ranked","recommended_index":1,
            "selected_index":0,"expected_index":0,"selection_matches_policy":true,
            "selected_score":{"observations":18,"failure_probability":0.9}
        })
    );
    sqlx::query("UPDATE coding_sessions SET session='different'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        send(&app, owner().body(Body::empty()).unwrap()).await.0,
        StatusCode::NOT_FOUND
    );
    close_writer(writer).await;
}
