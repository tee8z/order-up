use std::path::Path;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_db::controller_events::{
    ClusterCapacityObservation, ClusterObservation, ObservedClusterSandbox,
};
use order_up_db::OrderUpWriteDb;
use order_up_server::router::metrics_router;
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use sole_writer::Writer;
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn open_remote_metrics_app(
    db_path: &Path,
    tmp_dir: &Path,
) -> (axum::Router, OrderUpWriteDb, Writer) {
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(db_path, 32, Some(metrics.clone()))
        .await
        .unwrap();
    let now = datetime!(2026-12-17 12:00:00 UTC);
    write_db.mutations().clock().pin(Some(now));

    let builder = Arc::new(BuilderConfig {
        home: tmp_dir.to_path_buf(),
        policy: tmp_dir.join("missing-policy.toml"),
        units: Units::Remote,
        host: None,
        now: Some(now.unix_timestamp() as f64),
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
        host_alias: Some("cloud".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics,
    });

    (metrics_router(state), write_db, writer)
}

async fn send_text(app: &axum::Router, req: Request<Body>) -> (StatusCode, String) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn metrics_router_exposes_remote_cluster_gauges_by_pod_ip_and_blocks_api_routes() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("runs.sqlite3");
    let (app, write_db, writer) = open_remote_metrics_app(&db_path, tmp.path()).await;
    let cancel = CancellationToken::new();
    let writer_handle = tokio::spawn(writer.run(cancel.clone()));

    write_db
        .record_cluster_observation(ClusterObservation {
            namespace: "agent-ns-dev".into(),
            repo: "acme/widgets".into(),
            capacity: ClusterCapacityObservation {
                quota_cpu_millis: Some(30_000),
                used_cpu_millis: Some(1500),
                quota_mem_mib: Some(133_120),
                used_mem_mib: Some(3072),
                slots_total: Some(25),
                slots_used: Some(2),
            },
            sandboxes: vec![ObservedClusterSandbox {
                name: "sb-1".into(),
                created_at_ns: None,
                pod_name: Some("sb-1-pod".into()),
                node_name: Some("ip-10-0-1-10".into()),
                pod_phase: Some("Running".into()),
                container_state: Some("running".into()),
                waiting_reason: None,
                cpu_millicores: Some(1500),
                mem_mib: Some(3072),
            }],
            worker_claims: vec![],
        })
        .await
        .unwrap();

    // Pod IP Host header works on metrics_router (for Kubernetes PodMonitor scrapes).
    let (status, body) = send_text(
        &app,
        Request::builder()
            .method(Method::GET)
            .uri("/metrics")
            .header(header::HOST, "10.42.0.15:8743")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains("order_up_cluster_capacity_fresh 1\n"),
        "{body}"
    );
    assert!(
        body.contains("order_up_cluster_workers_fresh 1\n"),
        "{body}"
    );
    assert!(body.contains("order_up_cluster_slots_used 2\n"), "{body}");
    assert!(body.contains("order_up_cluster_slots_total 25\n"), "{body}");
    assert!(
        body.contains("order_up_cluster_cpu_used_millicores 1500\n"),
        "{body}"
    );
    assert!(
        body.contains("order_up_cluster_cpu_quota_millicores 30000\n"),
        "{body}"
    );
    assert!(
        body.contains("order_up_cluster_memory_used_mib 3072\n"),
        "{body}"
    );
    assert!(
        body.contains("order_up_cluster_memory_quota_mib 133120\n"),
        "{body}"
    );

    // /ready also works on metrics_router.
    let (status, _) = send_text(
        &app,
        Request::builder()
            .method(Method::GET)
            .uri("/ready")
            .header(header::HOST, "10.42.0.15:8743")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Non-GET/HEAD methods are rejected with 405.
    let (status, _) = send_text(
        &app,
        Request::builder()
            .method(Method::POST)
            .uri("/metrics")
            .header(header::HOST, "10.42.0.15:8743")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);

    // Control API and HTML routes are NOT exposed on metrics_router.
    for path in ["/", "/api/v1/summary", "/api/v1/orders", "/api/v1/cluster"] {
        let (status, _) = send_text(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri(path)
                .header(header::HOST, "10.42.0.15:8743")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "path {path} must be 404");
    }

    cancel.cancel();
    writer_handle.await.unwrap().unwrap();
}
