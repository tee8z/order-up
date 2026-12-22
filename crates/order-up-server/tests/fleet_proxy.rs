use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use http_body_util::BodyExt;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_db::OrderUpWriteDb;
use order_up_server::fleet::FleetProxyConfig;
use order_up_server::router::router;
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn build_state(
    fleet: Option<FleetProxyConfig>,
) -> (
    tempfile::TempDir,
    AppState,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let shutdown = CancellationToken::new();
    let tok = shutdown.clone();
    let handle = tokio::spawn(async move {
        let _ = writer.run(tok).await;
    });

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("gate-policy.toml"),
        units: Units::Remote,
        host: None,
        now: None,
        allowed_hosts: vec![],
        paseo_url: None,
        paseo_cgroup: None,
    });

    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db),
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
        allowed_hosts: vec![],
        paseo_url: None,
        host_alias: Some("buzz".to_owned()),
        public_url: None,
        fleet,
        fixed_now: Some(datetime!(2026-12-12 12:00:00 UTC)),
        metrics: Arc::new(ServerMetrics::default()),
    });
    (tmp, state, shutdown, handle)
}

#[tokio::test]
async fn summary_hides_fleet_and_routes_404_when_unconfigured() {
    let (_tmp, state, shutdown, handle) = build_state(None).await;
    let app = router(state);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/summary")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let summary: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(summary["fleetEnabled"], json!(false));

    for path in [
        "/api/v1/fleet/digest",
        "/api/v1/fleet/timeline",
        "/api/v1/fleet/delivery",
        "/api/v1/fleet/analytics",
        "/api/v1/fleet/evals",
        "/api/v1/fleet/stream",
    ] {
        let r = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .header(header::HOST, "127.0.0.1:8741")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "path={path}");
    }

    shutdown.cancel();
    let _ = handle.await;
}

#[tokio::test]
async fn delivery_preserves_filters_and_uses_only_the_configured_fleet_identity() {
    const QUERY: &str = "from=2026-12-01T05%3A00%3A00Z&until=2026-12-02T05%3A00%3A00Z&kind=deployed&repo=org%2Falpha&project=app&team=R%26D&offset=2&limit=1";
    let upstream = Router::new().route(
        "/api/v1/fleet/delivery",
        get(|req: Request<Body>| async move {
            assert_eq!(req.headers()[header::AUTHORIZATION], "Bearer viewer");
            assert_eq!(req.uri().query(), Some(QUERY));
            axum::Json(json!({ "total": 3, "items": [{ "kind": "deployed" }] }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream_handle = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let config =
        FleetProxyConfig::new(format!("http://{addr}"), Some("viewer".into()), None).unwrap();
    let (_tmp, state, shutdown, handle) = build_state(Some(config)).await;
    let app = router(state);
    let request = |host: &str| {
        Request::builder()
            .uri(format!("/api/v1/fleet/delivery?{QUERY}"))
            .header(header::HOST, host)
            .header(header::AUTHORIZATION, "Bearer caller")
            .body(Body::empty())
            .unwrap()
    };
    let denied = app
        .clone()
        .oneshot(request("unknown.invalid"))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::MISDIRECTED_REQUEST);
    let mut write = request("127.0.0.1:8741");
    *write.method_mut() = axum::http::Method::POST;
    write
        .headers_mut()
        .insert("x-order-up-local", "1".parse().unwrap());
    let rejected = app.clone().oneshot(write).await.unwrap();
    assert_eq!(rejected.status(), StatusCode::METHOD_NOT_ALLOWED);
    let response = app.oneshot(request("127.0.0.1:8741")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let page: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(page["total"], 3);
    assert_eq!(page["items"][0]["kind"], "deployed");
    upstream_handle.abort();
    let _ = upstream_handle.await;
    shutdown.cancel();
    let _ = handle.await;
}

#[tokio::test]
async fn fleet_proxy_forwards_token_file_queries_and_sse_stream() {
    const WINDOW: &str = "from_ms=1000&to_ms=5000&repo=org%2Falpha&offset=100";
    // Spawn a tiny mock upstream order-up-fleet server.
    let upstream = Router::new()
        .route(
            "/api/v1/fleet/timeline",
            get(|req: Request<Body>| async move {
                assert_eq!(req.headers()[header::AUTHORIZATION], "Bearer rotated-sa-jwt");
                assert_eq!(req.uri().query(), Some(WINDOW));
                axum::Json(json!({"spans": [], "fleet": true, "next_offset": null}))
            }),
        )
        .route(
            "/api/v1/fleet/digest",
            get(
                |headers: axum::http::HeaderMap, req: Request<Body>| async move {
                    assert_eq!(
                        headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok()),
                        Some("Bearer rotated-sa-jwt")
                    );
                    assert_eq!(req.uri().query(), Some("hours=48"));
                    axum::Json(json!({ "ok": true, "source": "mock-fleet" }))
                },
            ),
        )
        .route(
            "/api/v1/fleet/analytics",
            get(
                |headers: axum::http::HeaderMap, req: Request<Body>| async move {
                    assert_eq!(
                        headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok()),
                        Some("Bearer rotated-sa-jwt")
                    );
                    assert_eq!(req.uri().query(), Some("window=7d"));
                    axum::Json(json!({ "window": "7d", "throughput": { "merged": 4 } }))
                },
            ),
        )
        .route(
            "/api/v1/fleet/evals",
            get(
                |headers: axum::http::HeaderMap, req: Request<Body>| async move {
                    assert_eq!(
                        headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok()),
                        Some("Bearer rotated-sa-jwt")
                    );
                    assert_eq!(req.uri().query(), Some("window=30d&repo=org%2Falpha"));
                    axum::Json(json!({
                        "window": "30d",
                        "eval_summary": { "total_runs": 2, "review_eval_runs": 1, "benchmark_runs": 1 }
                    }))
                },
            ),
        )
        .route(
            "/api/v1/fleet/stream",
            get(|headers: axum::http::HeaderMap| async move {
                assert_eq!(
                    headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok()),
                    Some("Bearer rotated-sa-jwt")
                );
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    "event: fleet\ndata: {\"schema_version\":1}\n\n",
                )
                    .into_response()
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });

    let token_dir = tempfile::tempdir().unwrap();
    let token_file = token_dir.path().join("sa.jwt");
    std::fs::write(&token_file, "rotated-sa-jwt\n").unwrap();

    let fleet_cfg =
        FleetProxyConfig::new(format!("http://{addr}"), None, Some(token_file)).unwrap();
    let (_tmp, state, shutdown, handle) = build_state(Some(fleet_cfg)).await;
    let app = router(state);

    // 1. /api/v1/summary advertises fleetEnabled: true.
    let summary_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/summary")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let summary: Value =
        serde_json::from_slice(&summary_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(summary["fleetEnabled"], json!(true));

    let page = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/fleet/timeline?{WINDOW}"))
                .header(header::HOST, "127.0.0.1:8741")
                .header(header::AUTHORIZATION, "Bearer caller")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page.status(), StatusCode::OK);
    assert_eq!(page.headers()[header::CACHE_CONTROL], "no-store");
    let body = page.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["fleet"],
        true
    );

    // 2. /api/v1/fleet/digest proxies query + token from token file.
    let digest_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/digest?hours=48")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(digest_resp.status(), StatusCode::OK);
    let digest_json: Value =
        serde_json::from_slice(&digest_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(digest_json["source"], json!("mock-fleet"));

    // 3. /api/v1/fleet/analytics proxies query + token.
    let analytics_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/analytics?window=7d")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(analytics_resp.status(), StatusCode::OK);
    let analytics_json: Value = serde_json::from_slice(
        &analytics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(analytics_json["throughput"]["merged"], json!(4));

    // 3b. /api/v1/fleet/evals proxies query + token cleanly.
    let evals_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/evals?window=30d&repo=org%2Falpha")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(evals_resp.status(), StatusCode::OK);
    let evals_json: Value =
        serde_json::from_slice(&evals_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(evals_json["eval_summary"]["total_runs"], json!(2));

    // 4. /api/v1/fleet/stream streams SSE payload cleanly.
    let stream_resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/stream")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream_resp.status(), StatusCode::OK);
    assert!(stream_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .starts_with("text/event-stream"));
    let sse_text = String::from_utf8(
        stream_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_text.contains("event: fleet"));
    assert!(sse_text.contains("\"schema_version\":1"));

    upstream_handle.abort();
    shutdown.cancel();
    let _ = handle.await;
}

async fn call(app: &Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "no-store",
        "{path}"
    );
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn unreachable_fleet_fails_closed_without_stalling_local_routes() {
    // Bind then drop, so the port refuses connections like a stopped Fleet.
    let dead = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    };
    let config =
        FleetProxyConfig::new(format!("http://{dead}"), Some("viewer".into()), None).unwrap();
    let (_tmp, state, shutdown, handle) = build_state(Some(config)).await;
    let app = router(state);

    let started = std::time::Instant::now();
    for path in [
        "/api/v1/fleet/digest",
        "/api/v1/fleet/timeline?from_ms=0&to_ms=1",
        "/api/v1/fleet/delivery?from=2026-12-01T00%3A00%3A00Z&until=2026-12-02T00%3A00%3A00Z",
        "/api/v1/fleet/analytics",
        "/api/v1/fleet/evals",
        "/api/v1/fleet/stream",
    ] {
        let (status, body) = call(&app, path).await;
        assert!(
            matches!(
                status,
                StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT
            ),
            "{path}: {status}"
        );
        // An outage is an error, never an empty or cached result.
        assert!(body["error"].is_string(), "{path}: {body}");
        for field in ["replicas", "spans", "items", "digest", "total"] {
            assert!(body.get(field).is_none(), "{path} fabricated {field}");
        }
    }
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "connection refusal must not wait for the connect timeout"
    );

    // Local execution state is served throughout the outage.
    let (status, summary) = call(&app, "/api/v1/summary").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(summary["fleetEnabled"], json!(true));
    let ready = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/ready")
                .header(header::HOST, "127.0.0.1:8741")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    shutdown.cancel();
    let _ = handle.await;
}
