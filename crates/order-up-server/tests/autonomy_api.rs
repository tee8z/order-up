//! End-to-end HTTP, Prometheus `/metrics`, and SSR integration tests for
//! Fleet-Adapted Verified Autonomy in `order-up-server`.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_board::source::Host;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_core::autonomy::VerifiedAutonomyReport;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::format_utc_seconds;
use order_up_db::{OrderUpReadDb, MIGRATOR};
use order_up_server::router::router;
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::ConnectOptions;
use tempfile::TempDir;
use time::macros::datetime;
use tower::ServiceExt;

async fn setup_server() -> (TempDir, AppState) {
    let tmp = TempDir::new().unwrap();
    let now = datetime!(2026-12-17 15:00:00 UTC);
    let now_unix = now.unix_timestamp() as f64;
    let stamp = format_utc_seconds(now - time::Duration::hours(3));

    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();

    // Verified first-pass unassisted cross-model run
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
         VALUES ('run-a', 101, 'LAB-101', 'Autonomy win', '', 'fpa', 'merged', 1, ?, ?, 'order-up', 'https://github.com/tee8z/order-up/pull/42')",
    )
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family)
         VALUES ('run-a', 1, 'sa', 'base1', '', 'kitchen-claude', 'claude-opus-5-5', '{}', 0, 'anthropic')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome, reviewer_provider, detail)
         VALUES ('run-a', 1, 1, 'full', 'pass', NULL, NULL),
                ('run-a', 1, 1, 'review', 'pass', 'kitchen-codex', '{\"reviewer\":{\"provider\":\"kitchen-codex\",\"model\":\"gpt-5.3-codex\"}}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, total_tokens, cost_usd, duration_secs, files_changed, insertions, deletions, created_at)
         VALUES ('su-a1', 'order-up', 'run-a', 1, 'implement', 'kitchen-claude', 'claude-opus-5-5', 25000, 0.25, 180.0, 2, 75, 25, ?),
                ('su-a2', 'order-up', 'run-a', 1, 'review', 'kitchen-codex', 'gpt-5.3-codex', 5000, 0.05, 60.0, 0, 0, 0, ?)",
    )
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);

    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.order-up]
name = "order up"
project = "LAB"
repository = "tee8z/order-up"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual rollout."
"#,
    )
    .unwrap();

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: Some(Host {
            cores: 8,
            mem_total_gb: 16,
        }),
        now: Some(now_unix),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });

    let db = OrderUpReadDb::open(&db_path).await.unwrap();
    let fallback_registry =
        ProjectRegistry::from_toml_str(&std::fs::read_to_string(&projects_path).unwrap()).unwrap();

    let state = AppState::new(AppStateInner {
        db,
        writer: None,
        controller: None,
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_path),
        fallback_registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: None,
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics: Arc::new(ServerMetrics::default()),
    });
    (tmp, state)
}

async fn get(state: &AppState, uri: &str) -> (StatusCode, String) {
    let req = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(header::HOST, "order-up.lab.example")
        .body(Body::empty())
        .unwrap();
    let resp = router(state.clone()).oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn autonomy_api_prometheus_and_ssr_views_render_verified_autonomy() {
    let (_tmp, state) = setup_server().await;

    // 1. JSON API
    let (status, body) = get(&state, "/api/v1/autonomy?window_days=30").await;
    assert_eq!(status, StatusCode::OK, "autonomy body: {body}");
    let report: VerifiedAutonomyReport = serde_json::from_str(&body).unwrap();
    assert_eq!(report.overall.verified_merged_runs, 1);
    assert_eq!(report.overall.merged_prs, 1);
    assert_eq!(report.overall.reported_cost_per_merged_pr_usd, Some(0.30));
    assert_eq!(report.overall.verified_loc, 100);
    assert_eq!(report.overall.verified_autonomy_score, Some(1.0));
    assert_eq!(report.by_repository[0].repository, "tee8z/order-up");
    assert_eq!(report.by_pairing.len(), 1);
    assert!(report.by_pairing[0].cross_model);

    // 2. Prometheus /metrics
    let (status, prom) = get(&state, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert!(prom.contains("order_up_autonomy_score 1.0000"));
    assert!(prom.contains("order_up_autonomy_merged_prs 1"));
    assert!(prom.contains("order_up_autonomy_runs_with_reported_cost 1"));
    assert!(prom.contains("order_up_autonomy_reported_cost_per_merged_pr_usd 0.3000"));
    assert!(prom.contains("order_up_autonomy_first_pass_yield 1.0000"));
    assert!(prom.contains("order_up_autonomy_unassisted_rate 1.0000"));
    assert!(prom.contains("order_up_autonomy_verified_loc_total 100"));
    assert!(prom.contains("order_up_autonomy_target_score{target=\"order-up\"} 1.0000"));

    // 3. SSR views (Orders, Flow, Evals)
    let (status, orders_html) = get(&state, "/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(orders_html.contains("Verified autonomy (30d)"));
    assert!(orders_html.contains("$0.3000 per merged PR"));

    let (status, flow_html) = get(&state, "/flow").await;
    assert_eq!(status, StatusCode::OK);
    assert!(flow_html.contains("Verified autonomy (30d)"));

    let (status, evals_html) = get(&state, "/evals?days=30").await;
    assert_eq!(status, StatusCode::OK);
    assert!(evals_html.contains("Fleet Verified Autonomy"));
    assert!(evals_html.contains("Reported cost per merged PR: $0.3000"));
    assert!(evals_html.contains("Line Cook × Sous Chef pairing matrix"));
    assert!(evals_html.contains("cross-model"));
}
