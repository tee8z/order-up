//! Router and HTTP/1 integration tests for `order-up-server`.

mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_board::source::{Host, POOL_DIR};
use order_up_board::units::{UnitInfo, Units};
use order_up_board::web::Config as BuilderConfig;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_db::{ForecastReadDb, OrderUpReadDb};
use order_up_server::http::serve;
use order_up_server::router::router;
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use order_up_webkit::CSP;
use serde_json::{json, Value};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Executor};
use tempfile::TempDir;
use time::macros::datetime;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCHEMA_SQL: &str = r#"
CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE kind_versions (
    kind TEXT NOT NULL, version INTEGER NOT NULL, definition TEXT NOT NULL,
    sha256 TEXT NOT NULL, recorded TEXT NOT NULL, PRIMARY KEY(kind, version)
);
CREATE TABLE orders (
    id TEXT PRIMARY KEY, kind TEXT NOT NULL, kind_version INTEGER NOT NULL,
    kind_sha256 TEXT NOT NULL, inputs TEXT NOT NULL DEFAULT '[]',
    target_id TEXT NOT NULL DEFAULT '', title TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'open', route_rev INTEGER NOT NULL DEFAULT 1,
    split_from TEXT, created TEXT NOT NULL, updated TEXT NOT NULL
);
CREATE TABLE order_issues (
    order_id TEXT NOT NULL, issue_id INTEGER NOT NULL, identifier TEXT NOT NULL,
    role TEXT NOT NULL, PRIMARY KEY(order_id, issue_id)
);
CREATE TABLE order_routes (
    order_id TEXT NOT NULL, rev INTEGER NOT NULL, stations TEXT NOT NULL,
    created TEXT NOT NULL, PRIMARY KEY(order_id, rev)
);
CREATE TABLE order_amendments (
    id TEXT PRIMARY KEY, order_id TEXT NOT NULL, action TEXT NOT NULL,
    from_rev INTEGER NOT NULL, to_rev INTEGER, detail TEXT NOT NULL DEFAULT '{}',
    actor TEXT NOT NULL, reason TEXT NOT NULL, at TEXT NOT NULL
);
CREATE TABLE station_evidence (
    id TEXT PRIMARY KEY, order_id TEXT NOT NULL, station_key TEXT NOT NULL,
    entry TEXT NOT NULL, payload TEXT NOT NULL DEFAULT '{}',
    actor TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', at TEXT NOT NULL
);
CREATE TABLE order_splits (
    order_id TEXT NOT NULL, rev INTEGER NOT NULL, identity TEXT NOT NULL,
    status TEXT NOT NULL, asks INTEGER NOT NULL DEFAULT 0, issue_id INTEGER,
    identifier TEXT, child_id TEXT, updated TEXT NOT NULL,
    PRIMARY KEY(order_id, rev)
);
CREATE TABLE route_offers (
    order_id TEXT NOT NULL, kind TEXT NOT NULL, from_version INTEGER NOT NULL,
    to_version INTEGER NOT NULL, proposed_rev INTEGER, state TEXT NOT NULL DEFAULT 'offered',
    offered TEXT NOT NULL, decided_by TEXT, decided_at TEXT, reason TEXT,
    PRIMARY KEY(order_id, kind, to_version)
);
CREATE TABLE runs (
    id TEXT PRIMARY KEY, issue_id INTEGER NOT NULL, identifier TEXT NOT NULL,
    title TEXT NOT NULL, instructions TEXT NOT NULL, fingerprint TEXT NOT NULL,
    stage TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 1,
    created TEXT NOT NULL, updated TEXT NOT NULL, head TEXT, tree TEXT,
    agent_id TEXT, summary TEXT NOT NULL DEFAULT '', pr_url TEXT,
    cancel INTEGER NOT NULL DEFAULT 0, base TEXT, target_id TEXT NOT NULL DEFAULT 'demo',
    profile_hash TEXT NOT NULL DEFAULT '', stage_id TEXT NOT NULL DEFAULT '',
    stage_hash TEXT, stage_spec TEXT, task_spec TEXT, feedback_parent TEXT,
    published_head TEXT, published_branch TEXT, order_id TEXT
);
CREATE TABLE run_transitions (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, stage TEXT NOT NULL, stamp TEXT,
    PRIMARY KEY (run_id, attempt, stage)
);
CREATE TABLE delivery_events (
    id INTEGER PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL,
    stage TEXT NOT NULL, stamp TEXT NOT NULL, head TEXT, pr_url TEXT
);
CREATE TABLE rounds (
    id INTEGER PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL,
    round INTEGER NOT NULL, kind TEXT NOT NULL, head TEXT, started TEXT,
    finished TEXT, outcome TEXT, detail TEXT, reviewer_provider TEXT
);
CREATE TABLE review_handles (
    round_id INTEGER PRIMARY KEY, session TEXT NOT NULL UNIQUE,
    deadline REAL NOT NULL, agent_id TEXT, reply TEXT
);
CREATE TABLE coding_sessions (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, session TEXT NOT NULL UNIQUE,
    base TEXT NOT NULL, bundle TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL,
    preferences TEXT NOT NULL, deadline REAL NOT NULL, agent_id TEXT, coder_family TEXT,
    PRIMARY KEY (run_id, attempt)
);
CREATE TABLE pending_coder_cleanup (
    session TEXT PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL,
    provider TEXT NOT NULL, model TEXT NOT NULL, agent_id TEXT, manual INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE released_coder_slots (
    session TEXT PRIMARY KEY, run_id TEXT NOT NULL, released TEXT NOT NULL
);
CREATE TABLE published_pr_times (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, created_at TEXT NOT NULL,
    PRIMARY KEY (run_id, attempt)
);
CREATE TABLE verifier_results (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, generation INTEGER NOT NULL,
    result TEXT NOT NULL, PRIMARY KEY (run_id, attempt, generation)
);
CREATE TABLE delivery_deployments (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, target TEXT NOT NULL,
    revision TEXT NOT NULL, environment TEXT NOT NULL, observed_at REAL NOT NULL,
    PRIMARY KEY (run_id, attempt, target, revision, environment, observed_at)
);
CREATE TABLE delivery_rollouts (
    source TEXT NOT NULL, app TEXT NOT NULL, target TEXT NOT NULL, repository TEXT NOT NULL,
    branch TEXT NOT NULL, environment TEXT NOT NULL, profile_hash TEXT NOT NULL,
    revision TEXT NOT NULL, sample_key REAL NOT NULL, started REAL, finished REAL,
    duration REAL, observed REAL NOT NULL,
    PRIMARY KEY (source, app, revision, sample_key)
);
CREATE TABLE delivery_rollout_prs (
    repository TEXT NOT NULL, revision TEXT NOT NULL, url TEXT NOT NULL,
    PRIMARY KEY (repository, revision, url)
);
CREATE TABLE starts (id INTEGER PRIMARY KEY, run_id TEXT, started TEXT);
"#;

const FORECAST_SCHEMA_SQL: &str = r#"
CREATE TABLE predictions (
    endpoint TEXT NOT NULL, cohort TEXT NOT NULL, subject TEXT NOT NULL,
    start REAL NOT NULL, bucket INTEGER NOT NULL, made REAL NOT NULL, result TEXT NOT NULL
);
CREATE TABLE assessments (
    endpoint TEXT NOT NULL, cohort TEXT NOT NULL, asof REAL NOT NULL, scores TEXT NOT NULL
);
"#;

async fn seed_fixture() -> (TempDir, AppState) {
    let tmp = TempDir::new().unwrap();
    let now = datetime!(2026-12-09 18:00:00 UTC);
    let now_unix = now.unix_timestamp() as f64;

    // Seed runs.sqlite3
    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    conn.execute("PRAGMA journal_mode = WAL;").await.unwrap();
    conn.execute(SCHEMA_SQL).await.unwrap();

    let kind_def = json!({
        "kind": "refit",
        "name": "Refit",
        "version": 1,
        "description": "Standard code refit.",
        "suggest_for": [],
        "inputs": [],
        "stations": [
            {"id": "queued", "name": "Queued", "type": "software.queue", "needs": [], "expects": [], "produces": ["run"], "decider": "controller"},
            {"id": "coding", "name": "Coding", "type": "software.build", "needs": ["run"], "expects": [], "produces": ["candidate"], "decider": "agent", "task": "implement"},
            {"id": "verification", "name": "Verification", "type": "software.verify", "needs": ["candidate"], "expects": [], "produces": ["verification"], "decider": "controller"},
            {"id": "decision", "name": "Your call", "type": "software.decision", "needs": ["verification"], "expects": [], "produces": ["approval"], "decider": "owner"}
        ]
    });
    sqlx::query(
        "INSERT INTO kind_versions(kind, version, definition, sha256, recorded) VALUES('refit', 1, ?, 'sha1', '2026-12-01T00:00:00Z')",
    )
    .bind(kind_def.to_string())
    .execute(&mut conn)
    .await
    .unwrap();

    let route_stations = Value::Array(
        kind_def["stations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|st| json!({"key": st["id"], "origin": "kind", "station": st}))
            .collect(),
    )
    .to_string();
    sqlx::query(
        "INSERT INTO orders(id, kind, kind_version, kind_sha256, target_id, title, state, route_rev, created, updated) \
         VALUES('ord-88', 'refit', 1, 'sha1', 'order-up', 'Build unified web UI', 'open', 1, '2026-12-09T16:00:00Z', '2026-12-09T17:50:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO order_issues(order_id, issue_id, identifier, role) VALUES('ord-88', 88, 'LAB-88', 'primary')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO order_routes(order_id, rev, stations, created) VALUES('ord-88', 1, ?, '2026-12-09T16:00:00Z')",
    )
    .bind(&route_stations)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO runs(id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, head, summary, pr_url, target_id, order_id) \
         VALUES('run-88', 88, 'LAB-88', 'Build unified web UI', 'build', 'fp88', 'ready', 1, '2026-12-09T16:05:00Z', '2026-12-09T17:55:00Z', 'abcdef123456', 'Ready for your call', 'https://github.com/example/order-up/pull/132', 'order-up', 'ord-88')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_transitions(run_id, attempt, stage, stamp) VALUES \
         ('run-88', 1, 'queued', '2026-12-09T16:05:00Z'), \
         ('run-88', 1, 'coding', '2026-12-09T16:10:00Z'), \
         ('run-88', 1, 'ready', '2026-12-09T17:55:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO delivery_events(run_id, attempt, stage, stamp, head, pr_url) \
         VALUES('run-88', 1, 'ready', '2026-12-09T17:55:00Z', 'abcdef123456', 'https://github.com/example/order-up/pull/132')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let order_up_board = json!({
        "projects": [
            {
                "id": "LAB",
                "title": "Lab",
                "streams": [
                    {"issueRef": "LAB-88", "title": "Build unified web UI", "stage": "review", "summary": "Ready"}
                ]
            }
        ],
        "unfiled": [],
        "needsYou": [{"issueRef": "LAB-88", "title": "Build unified web UI"}],
        "needsYouCount": 1,
        "observed": "2026-12-09T17:59:00Z"
    });
    sqlx::query("INSERT INTO settings(key, value) VALUES('order_up_board', ?)")
        .bind(order_up_board.to_string())
        .execute(&mut conn)
        .await
        .unwrap();
    drop(conn);

    // Seed delivery-forecasts.sqlite3
    let fdb_path = tmp.path().join("delivery-forecasts.sqlite3");
    let mut fconn = SqliteConnectOptions::new()
        .filename(&fdb_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    fconn.execute(FORECAST_SCHEMA_SQL).await.unwrap();
    sqlx::query(
        "INSERT INTO assessments(endpoint, cohort, asof, scores) VALUES('merge', 'order-up', ?, ?)",
    )
    .bind(now_unix)
    .bind(json!({"mae_hours": 1.4, "samples": 12}).to_string())
    .execute(&mut fconn)
    .await
    .unwrap();
    drop(fconn);

    // Seed projects.toml
    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.order-up]
name = "order up"
project = "LAB"
repository = "example/order-up"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual review and rollout."
"#,
    )
    .unwrap();

    // Seed builder-board ledger + Paseo agent metadata
    let pool = tmp.path().join(POOL_DIR);
    std::fs::create_dir_all(&pool).unwrap();
    std::fs::write(
        pool.join("claim-1-a.json"),
        format!(
            r#"{{"lane":"exclusive","mem_gb":8,"jobs":4,"project":"example/order-up","owner":"lab-gate-a.service","label":"rust check","admitted_at":{}}}"#,
            now_unix - 120.0
        ),
    )
    .unwrap();

    let units = Units::Fixed {
        states: HashMap::from([(
            "lab-gate-a.service".to_owned(),
            UnitInfo {
                active: true,
                bound_by: vec![],
            },
        )]),
        memory: HashMap::from([("lab-gate-a.service".to_owned(), 512 * 1024 * 1024)]),
    };

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units,
        host: Some(Host {
            cores: 16,
            mem_total_gb: 32,
        }),
        now: Some(now_unix),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: Some("https://paseo.lab.example".to_owned()),
        paseo_cgroup: None,
    });

    let db = OrderUpReadDb::open(&db_path).await.unwrap();
    let forecasts = Some(ForecastReadDb::open(&fdb_path).await.unwrap());
    let fallback_registry =
        ProjectRegistry::from_toml_str(&std::fs::read_to_string(&projects_path).unwrap()).unwrap();

    let logs_dir = tmp.path().join("logs");
    std::fs::create_dir_all(&logs_dir).unwrap();
    std::fs::write(
        logs_dir.join("run-88.log"),
        "line 1\n\x1b[31mERROR: gate failed on unit test\x1b[0m\nSHARD 1/1 exited with status 1\n",
    )
    .unwrap();

    let state = AppState::new(AppStateInner {
        db,
        writer: None,
        controller: None,
        api_write_token: None,
        forecasts,
        builder,
        logs_dir: Some(logs_dir),
        bundled_benchmarks: None,
        projects_file: Some(projects_path),
        fallback_registry,
        limits: Limits::default(),
        live_environments: vec!["staging".to_owned(), "production".to_owned()],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: Some("https://paseo.lab.example".to_owned()),
        host_alias: None,
        public_url: None,
        fleet: None,
        fixed_now: Some(now),
        metrics: Arc::new(ServerMetrics::default()),
    });
    (tmp, state)
}

async fn send(
    state: &AppState,
    method: Method,
    uri: &str,
    host: Option<&str>,
    hx: bool,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(h) = host {
        builder = builder.header(header::HOST, h);
    }
    if hx {
        builder = builder.header("HX-Request", "true");
    }
    let resp = router(state.clone())
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, headers, bytes)
}

#[tokio::test]
async fn serves_all_read_only_html_views_htmx_fragments_and_composed_builder() {
    let (_tmp, state) = seed_fixture().await;

    // 1. Orders home page + CSP + htmx partial fragment
    let (status, headers, body) = send(
        &state,
        Method::GET,
        "/",
        Some("order-up.lab.example"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get(header::CONTENT_SECURITY_POLICY).unwrap(), CSP);
    assert_eq!(
        headers.get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
        "nosniff"
    );
    let html = String::from_utf8(body).unwrap();
    assert!(html.contains("<!DOCTYPE html>"));
    assert!(html.contains("Build unified web UI"));
    assert!(html.contains("LAB-88"));
    assert!(html.contains("hx-get=\"/fragments/orders\""));

    let (status, _, frag_body) =
        send(&state, Method::GET, "/", Some("order-up.lab.example"), true).await;
    assert_eq!(status, StatusCode::OK);
    let frag = String::from_utf8(frag_body).unwrap();
    assert!(!frag.contains("<!DOCTYPE html>"));
    assert!(frag.contains("id=\"orders-board\""));

    let (status, _, polled) = send(
        &state,
        Method::GET,
        "/fragments/orders",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8(polled)
        .unwrap()
        .contains("id=\"orders-board\""));

    // 2. Flow map & kind filter
    let (status, _, body) = send(&state, Method::GET, "/flow", Some("localhost:8741"), false).await;
    assert_eq!(status, StatusCode::OK);
    let flow_html = String::from_utf8(body).unwrap();
    assert!(flow_html.contains("Flow map"));
    assert!(flow_html.contains("order up"));
    assert!(flow_html.contains("Build unified web UI"));

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/flow/refit?target=order-up",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8(body).unwrap().contains("Refit"));

    // 3. Order detail & Run detail
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/orders/ord-88",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let order_html = String::from_utf8(body).unwrap();
    assert!(order_html.contains("ord-88"));
    assert!(order_html.contains("Verification"));
    assert!(order_html.contains("Delivery forecast assessments"));

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/runs/run-88",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let run_html = String::from_utf8(body).unwrap();
    assert!(run_html.contains("Logbook transitions"));
    assert!(run_html.contains("Linked work order"));
    assert!(run_html.contains("Run log tail"));
    assert!(run_html.contains("ERROR: gate failed on unit test"));
    assert!(
        !run_html.contains("\x1b["),
        "ANSI escapes stripped from log tail"
    );
    // Path traversal ids are rejected cleanly by read_run_log_tail.
    assert_eq!(state.read_run_log_tail("../secret", 10), None);

    // Missing order / run returns 404 inside page shell
    let (status, _, _) = send(
        &state,
        Method::GET,
        "/orders/no-such",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _) = send(
        &state,
        Method::GET,
        "/runs/no-such",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 4. Workstreams & history
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/workstreams",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8(body).unwrap().contains("LAB-88"));

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/workstreams/LAB-88",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8(body)
        .unwrap()
        .contains("Workstream LAB-88"));

    // 5. Signals view & fragment
    let (status, _, body) = send(&state, Method::GET, "/signals", Some("localhost"), false).await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8(body)
        .unwrap()
        .contains("Signals &amp; health"));

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/fragments/signals",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8(body)
        .unwrap()
        .contains("id=\"signals-view\""));

    // 6. Composed builder-board at /builder/
    let (status, headers, _) =
        send(&state, Method::GET, "/builder", Some("localhost"), false).await;
    assert_eq!(status, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(headers.get(header::LOCATION).unwrap(), "/builder/");

    let (status, _, body) = send(&state, Method::GET, "/builder/", Some("localhost"), false).await;
    assert_eq!(status, StatusCode::OK);
    let builder_html = String::from_utf8(body).unwrap();
    assert!(builder_html.contains("/assets/board.css"));
    assert!(builder_html.contains("id=\"board\""));
    assert!(builder_html.contains("rust check"));

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/builder/board",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let bfrag = String::from_utf8(body).unwrap();
    assert!(!bfrag.contains("<!DOCTYPE html>"));
    assert!(bfrag.contains("rust check"));

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/builder/api/board.json",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let board_json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(board_json["running_count"], 1);

    // 7. Embedded assets
    for asset in [
        "/assets/order-up.css",
        "/assets/board.css",
        "/assets/htmx-4.0.0.min.js",
    ] {
        let (status, _, bytes) = send(&state, Method::GET, asset, Some("localhost"), false).await;
        assert_eq!(status, StatusCode::OK, "asset {asset}");
        assert!(!bytes.is_empty());
    }
}

#[tokio::test]
async fn serves_loopback_json_api_ready_and_metrics() {
    let (_tmp, state) = seed_fixture().await;

    let (status, _, body) =
        send(&state, Method::GET, "/ready", Some("127.0.0.1:8741"), false).await;
    assert_eq!(status, StatusCode::OK);
    let ready: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(ready["ready"], true);
    assert_eq!(ready["db"], "ok");
    assert_eq!(ready["forecasts"], "ok");

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/metrics",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let metrics_text = String::from_utf8(body).unwrap();
    assert!(metrics_text.contains("order_up_server_up 1"));
    assert!(metrics_text.contains("order_up_db_ready 1"));
    assert!(metrics_text.contains("order_up_orders_open 1"));
    assert!(metrics_text.contains("order_up_builder_running 1"));
    assert!(metrics_text.contains("order_up_worktree_pruned_total 0"));
    assert!(metrics_text.contains("order_up_worktree_trash_reclaimed_bytes_total 0"));
    assert!(metrics_text.contains("order_up_worktree_gc_purged_total 0"));
    assert!(metrics_text.contains("order_up_worktree_hygiene_errors_total 0"));
    assert!(!metrics_text.contains("kitchen_worktree_"));

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let summary: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(summary["needsYouCount"], 1);
    assert_eq!(
        summary["attentionCounts"],
        json!({"now":0,"stopped":1,"waiting":0,"maintenance":0,"earlier":0,"unresolved":1})
    );
    assert_eq!(summary["openOrders"], 1);
    assert_eq!(summary["builderRunning"], 1);

    for path in [
        "/api/v1/overview",
        "/api/v1/flow",
        "/api/v1/orders",
        "/api/v1/orders?state=open",
        "/api/v1/orders/ord-88",
        "/api/v1/runs/run-88",
        "/api/v1/workstreams",
        "/api/v1/workstreams/LAB-88",
        "/api/v1/signals",
        "/api/v1/builder",
    ] {
        let (status, _, body) = send(&state, Method::GET, path, Some("127.0.0.1"), false).await;
        assert_eq!(status, StatusCode::OK, "path {path}");
        let _: Value = serde_json::from_slice(&body).expect("valid JSON");
    }
}

#[tokio::test]
async fn replication_failure_is_visible_without_disabling_readiness() {
    use order_up_server::replication::{check_once, ReplicationConfig};
    let (tmp, state) = seed_fixture().await;
    let get = |path| send(&state, Method::GET, path, Some("127.0.0.1"), false);
    let path = "/api/v1/replication";
    let (status, headers, body) = get(path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        serde_json::json!({"configured":false})
    );
    let (_, _, body) = get("/metrics").await;
    assert!(!String::from_utf8(body)
        .unwrap()
        .contains("order_up_litestream_"));

    let config = ReplicationConfig::new(
        tmp.path().join("unavailable.sock"),
        tmp.path().join("runs.sqlite3"),
        "file:///private-replica".into(),
        std::time::Duration::from_secs(900),
    )
    .unwrap();
    check_once(&config, &state.metrics.replication).await;
    let (status, _, body) = get(path).await;
    assert_eq!(status, StatusCode::OK);
    let report: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(report["configured"], true);
    assert_eq!(report["state"], "failed");
    assert!(report["last_success_at"].is_null());
    assert!(report["observed_txid"].is_null());
    assert!(!report.to_string().contains("private-replica"));
    let (status, _, body) = get("/metrics").await;
    assert_eq!(status, StatusCode::OK);
    let metrics = String::from_utf8(body).unwrap();
    assert!(metrics.contains("order_up_litestream_failed 1\n"));
    assert!(metrics.contains("order_up_litestream_last_success_timestamp_seconds 0\n"));
    assert!(!metrics.contains("order_up_litestream_observed_txid"));
    assert_eq!(get("/ready").await.0, StatusCode::OK);
    assert_eq!(
        send(&state, Method::GET, path, Some("untrusted.example"), false)
            .await
            .0,
        StatusCode::MISDIRECTED_REQUEST
    );
}

#[tokio::test]
async fn enforces_421_host_allow_list_and_405_read_only_methods() {
    let (_tmp, state) = seed_fixture().await;

    // Missing or untrusted Host headers are rejected with 421 Misdirected Request.
    for host in [None, Some("attacker.example"), Some("evil.local:8741")] {
        let (status, _, _) = send(&state, Method::GET, "/", host, false).await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "host {host:?}");
    }

    // Loopback IPv6 & configured tunnel host succeed.
    let (status, _, _) = send(&state, Method::GET, "/ready", Some("[::1]:8741"), false).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = send(
        &state,
        Method::GET,
        "/ready",
        Some("ORDER-UP.LAB.EXAMPLE"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Every non-GET/HEAD method fails closed with 405 Method Not Allowed + Allow: GET, HEAD.
    for method in [Method::POST, Method::PUT, Method::PATCH, Method::DELETE] {
        for path in [
            "/",
            "/flow",
            "/orders/ord-88",
            "/api/v1/summary",
            "/builder/",
        ] {
            let (status, headers, _) =
                send(&state, method.clone(), path, Some("127.0.0.1:8741"), false).await;
            assert_eq!(
                status,
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {path} should return 405"
            );
            assert_eq!(headers.get(header::ALLOW).unwrap(), "GET, HEAD");
        }
    }
}

#[tokio::test]
async fn hyper_http1_enforces_header_read_timeout_and_graceful_shutdown() {
    let (_tmp, state) = seed_fixture().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();

    let server_task = tokio::spawn(serve(
        listener,
        router(state),
        Duration::from_millis(250),
        shutdown.clone(),
    ));

    // 1. A stalled client that sends partial headers gets closed promptly by Hyper's header_read_timeout.
    let mut slow = TcpStream::connect(addr).await.unwrap();
    slow.write_all(b"GET /ready HTTP/1.1\r\nHost: 127.0.0.1\r\n")
        .await
        .unwrap();
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(3), slow.read(&mut buf))
        .await
        .expect("server should drop stalled header connection")
        .unwrap();
    assert_eq!(n, 0, "expected EOF after header read timeout");

    // 2. A normal client receives 200 OK cleanly.
    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(b"GET /ready HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut reply = String::new();
    client.read_to_string(&mut reply).await.unwrap();
    assert!(reply.starts_with("HTTP/1.1 200 OK"), "{reply}");

    // 3. Cancellation drains and exits promptly.
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(3), server_task)
        .await
        .expect("server should shut down cleanly")
        .unwrap();
}

#[tokio::test]
async fn sse_endpoints_and_live_script_serve_strict_headers_and_initial_fragment() {
    let (_tmp, state) = seed_fixture().await;

    // Embedded strict-CSP live SSE script is served from same-origin.
    let (status, headers, body_bytes) = send(
        &state,
        Method::GET,
        "/assets/live-sse.js",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    let body = String::from_utf8_lossy(&body_bytes);
    assert_eq!(status, StatusCode::OK);
    assert!(headers
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("text/javascript"));
    assert!(body.contains("EventSource"));

    // Real-time SSE endpoint streams text/event-stream with X-Accel-Buffering: no and initial fragment frame.
    let app = router(state);
    let req = Request::builder()
        .uri("/builder/events")
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("text/event-stream"));
    assert_eq!(
        resp.headers()
            .get("x-accel-buffering")
            .and_then(|v| v.to_str().ok()),
        Some("no")
    );
    let mut body = resp.into_body();
    let first_frame = tokio::time::timeout(Duration::from_secs(3), body.frame())
        .await
        .expect("initial SSE frame should arrive immediately")
        .expect("stream yielded frame")
        .expect("frame ok");
    let bytes = first_frame.into_data().expect("data frame");
    let text = String::from_utf8_lossy(&bytes);
    assert!(text.contains("event: fragment"), "{text}");
    assert!(text.contains(r#"id=\"board\""#), "{text}");
    assert!(text.contains("hx-swap-oob"), "{text}");
}

#[tokio::test]
async fn health_html_and_json_routes_serve_strict_csp_and_window_clamping() {
    let (_tmp, state) = seed_fixture().await;

    let (status, headers, body_bytes) = send(
        &state,
        Method::GET,
        "/health?hours=24",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let html = String::from_utf8_lossy(&body_bytes);
    assert!(html.contains("Kitchen health &amp; bottlenecks"), "{html}");
    assert!(html.contains("Flow efficiency"), "{html}");
    assert!(
        !html.contains("style=\""),
        "strict CSP forbids inline style attributes"
    );
    assert!(headers
        .get(header::CONTENT_SECURITY_POLICY)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("style-src 'self'")));

    let (status, _, json_bytes) = send(
        &state,
        Method::GET,
        "/api/v1/health?hours=999",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let payload: serde_json::Value = serde_json::from_slice(&json_bytes).unwrap();
    assert_eq!(payload["window_hours"], 168);
    assert_eq!(payload["timeline_hours"], 2);

    let (status, _, board_json_bytes) = send(
        &state,
        Method::GET,
        "/builder/api/health.json?hours=1",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let payload2: serde_json::Value = serde_json::from_slice(&board_json_bytes).unwrap();
    assert_eq!(payload2["window_hours"], 24);
}

#[tokio::test]
async fn api_v1_tests_merges_db_outcomes_and_local_gate_history_and_validates_status() {
    let (_tmp, state) = seed_fixture().await;

    // Seed local lab-gate history with a test failing across two branches (classified as broken).
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let day = order_up_board::source::utc_date(now_unix);
    let hist_dir = state.builder.home.join(".local/state/lab-build/history");
    std::fs::create_dir_all(&hist_dir).unwrap();
    let history_lines = format!(
        "{}\n{}\n{}\n{}\n",
        serde_json::json!({"event": "admitted", "at": now_unix - 120.0, "owner": "u1", "project": "example/demo", "branch": "feat/a"}),
        serde_json::json!({"event": "finished", "at": now_unix - 60.0, "owner": "u1", "exit": 101, "failed_tests": ["billing::test_rounding"]}),
        serde_json::json!({"event": "admitted", "at": now_unix - 50.0, "owner": "u2", "project": "example/demo", "branch": "feat/b"}),
        serde_json::json!({"event": "finished", "at": now_unix - 10.0, "owner": "u2", "exit": 101, "failed_tests": ["billing::test_rounding"]}),
    );
    std::fs::write(hist_dir.join(format!("{day}.jsonl")), history_lines).unwrap();

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/tests?repo=example/demo&test=*rounding*",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["counts"]["broken"], 1);
    assert_eq!(parsed["tests"].as_array().unwrap().len(), 1);
    assert_eq!(parsed["tests"][0]["test_name"], "billing::test_rounding");
    assert_eq!(parsed["tests"][0]["health_status"], "broken");

    // Invalid status parameter returns 400 Bad Request.
    let (bad_status, _, _) = send(
        &state,
        Method::GET,
        "/api/v1/tests?status=not_a_status",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(bad_status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn api_v1_land_queue_filters_and_calls_page_renders_with_strict_csp() {
    let (tmp, state) = seed_fixture().await;

    // Pre-0005 database (without `land_queue` table) degrades gracefully to empty list.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/land-queue?repo=example/order-up",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pre_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(pre_json["active_count"], 0);
    assert_eq!(pre_json["active_speculative_lanes"], 0);
    assert_eq!(pre_json["entries"].as_array().unwrap().len(), 0);
    assert_eq!(pre_json["speculative_lanes"].as_array().unwrap().len(), 0);

    // Apply the 0005 `land_queue` + 0006 `land_speculative_lanes` schemas and seed rows.
    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    conn.execute(
        "CREATE TABLE land_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            repository TEXT NOT NULL,
            target_id TEXT NOT NULL,
            pr_number INTEGER NOT NULL,
            pr_url TEXT NOT NULL,
            branch TEXT NOT NULL,
            base_branch TEXT NOT NULL,
            queued_head TEXT NOT NULL,
            rebased_head TEXT,
            patch_id TEXT,
            run_id TEXT,
            state TEXT NOT NULL,
            reason TEXT NOT NULL DEFAULT '',
            failing_checks TEXT NOT NULL DEFAULT '[]',
            failure_card TEXT,
            batch_id TEXT,
            queued_by TEXT NOT NULL DEFAULT '',
            queued_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            depends_on_pr INTEGER,
            stack_base TEXT
        );
        CREATE TABLE land_speculative_lanes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            train_id TEXT NOT NULL,
            entry_id INTEGER NOT NULL,
            repository TEXT NOT NULL,
            pr_number INTEGER NOT NULL,
            lane_index INTEGER NOT NULL,
            base_sha TEXT NOT NULL,
            queued_head TEXT NOT NULL,
            speculative_head TEXT NOT NULL,
            speculative_tree TEXT NOT NULL,
            policy_hash TEXT NOT NULL,
            predecessor_entry_ids TEXT NOT NULL DEFAULT '[]',
            state TEXT NOT NULL,
            detail TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        INSERT INTO land_queue
         (repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
          rebased_head, patch_id, run_id, state, reason, failing_checks, batch_id,
          queued_by, queued_at, updated_at)
         VALUES
         ('example/order-up', 'order-up', 180, 'https://github.com/example/order-up/pull/180',
          'feat/land-queue', 'main', '1111111111111111111111111111111111111111',
          NULL, NULL, NULL, 'queued', 'Waiting for builder slot.', '[]', NULL,
          'operator', '2026-12-11T12:00:00+00:00', '2026-12-11T12:00:00+00:00'),
         ('example/order-up', 'order-up', 179, 'https://github.com/example/order-up/pull/179',
          'feat/test-health', 'main', '2222222222222222222222222222222222222222',
          '3333333333333333333333333333333333333333', NULL, NULL, 'merged',
          'Merged verified commit.', '[]', NULL,
          'operator', '2026-12-11T11:00:00+00:00', '2026-12-11T11:30:00+00:00');
        INSERT INTO land_speculative_lanes
         (train_id, entry_id, repository, pr_number, lane_index, base_sha, queued_head,
          speculative_head, speculative_tree, policy_hash, predecessor_entry_ids, state,
          detail, created_at, updated_at)
         VALUES
         ('train-abc', 1, 'example/order-up', 180, 0,
          'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
          '1111111111111111111111111111111111111111',
          'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
          'cccccccccccccccccccccccccccccccccccccccc',
          'policy-hash-1', '[]', 'verifying', 'Verifying speculative stack.',
          '2026-12-11T12:00:00+00:00', '2026-12-11T12:00:00+00:00');",
    )
    .await
    .unwrap();
    drop(conn);

    // Default query returns both entries and the active speculative lane.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/land-queue?repo=example/order-up",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["active_count"], 1);
    assert_eq!(parsed["active_speculative_lanes"], 1);
    assert_eq!(parsed["counts"]["queued"], 1);
    assert_eq!(parsed["counts"]["merged"], 1);
    assert_eq!(parsed["entries"].as_array().unwrap().len(), 2);
    assert_eq!(parsed["speculative_lanes"].as_array().unwrap().len(), 1);
    assert_eq!(parsed["speculative_lanes"][0]["state"], "verifying");

    // Branch + active_only filter used by the pre-push hook returns only the active entry.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/land-queue?repo=example/order-up&branch=feat/land-queue&active_only=true",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let active_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(active_json["entries"].as_array().unwrap().len(), 1);
    assert_eq!(active_json["entries"][0]["pr_number"], 180);

    // Merged branch with active_only=true returns empty so pushes are not blocked.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/land-queue?repo=example/order-up&branch=feat/test-health&active_only=true",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let empty_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(empty_json["entries"].as_array().unwrap().len(), 0);

    // /calls renders the active land queue entry with strict CSP (no inline styles).
    let (status, headers, html_bytes) =
        send(&state, Method::GET, "/calls", Some("127.0.0.1:8741"), false).await;
    assert_eq!(status, StatusCode::OK);
    let html = String::from_utf8(html_bytes).unwrap();
    assert!(html.contains("The Pass"), "expected The Pass section");
    assert!(
        html.contains("example/order-up#180"),
        "expected active PR #180"
    );
    assert!(
        html.contains("lane #0 verifying"),
        "expected speculative lane badge on /calls"
    );
    assert!(
        !html.contains("style=\""),
        "strict CSP forbids inline style attributes"
    );
    assert!(headers
        .get(header::CONTENT_SECURITY_POLICY)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("style-src 'self'")));
}

#[tokio::test]
async fn summary_exposes_optional_host_alias_and_public_url() {
    let (_tmp, mut state) = seed_fixture().await;

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let unset: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(unset.get("hostAlias").is_none());
    assert!(unset.get("publicUrl").is_none());

    state.make_mut().host_alias = Some("work".to_owned());
    state.make_mut().public_url = Some("https://order-up.work.example".to_owned());

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let configured: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(configured["hostAlias"], "work");
    assert_eq!(configured["publicUrl"], "https://order-up.work.example");
}

#[tokio::test]
async fn digest_endpoint_returns_non_sensitive_summary_and_enforces_repo_filter() {
    let (_tmp, mut state) = seed_fixture().await;
    state.make_mut().host_alias = Some("dev-alice".to_owned());

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/digest?hours=24",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let all: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(all["schema_version"], 1);
    assert_eq!(all["host_alias"], "dev-alice");
    assert_eq!(all["window_hours"], 24);
    assert_eq!(all["sources"], serde_json::json!(["dev-alice"]));
    assert!(all["items"].as_array().is_some());

    // Fail-closed repository allowlist: requesting a repo with no runs returns empty items.
    let (status2, _, body2) = send(
        &state,
        Method::GET,
        "/api/v1/digest?hours=24&repos=other/private-repo",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status2, StatusCode::OK);
    let filtered: serde_json::Value = serde_json::from_slice(&body2).unwrap();
    assert_eq!(filtered["items"].as_array().unwrap().len(), 0);
    assert_eq!(filtered["active_count"], 0);
}

#[tokio::test]
async fn lessons_endpoint_and_metrics_expose_repeat_violations_and_filters() {
    let (tmp, state) = seed_fixture().await;

    // Pre-0007 database (without `work_lessons` table) degrades gracefully to empty list & zero summary.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/lessons",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pre: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(pre["summary"]["total_lessons"], 0);
    assert_eq!(pre["summary"]["repeat_violations"], 0);
    assert_eq!(pre["lessons"].as_array().unwrap().len(), 0);

    // Apply the 0007 `work_lessons` schema and seed mixed consolidated/unconsolidated rows.
    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    conn.execute(
        "CREATE TABLE work_lessons (
            id TEXT PRIMARY KEY,
            target_id TEXT NOT NULL,
            run_id TEXT,
            attempt INTEGER,
            issue_ref TEXT,
            pr_url TEXT,
            source_kind TEXT NOT NULL,
            explicitness TEXT NOT NULL,
            scope TEXT NOT NULL,
            rule_ref TEXT,
            repeat_violation INTEGER NOT NULL DEFAULT 0,
            deterministic_check_candidate INTEGER NOT NULL DEFAULT 0,
            summary TEXT NOT NULL,
            file_path TEXT,
            created_at TEXT NOT NULL,
            consolidated_at TEXT
        );
        INSERT INTO work_lessons
         (id, target_id, run_id, attempt, issue_ref, pr_url, source_kind, explicitness, scope,
          rule_ref, repeat_violation, deterministic_check_candidate, summary, file_path,
          created_at, consolidated_at)
         VALUES
         ('l-1', 'order-up', 'run-1', 1, 'LAB-119', NULL, 'review_finding', 'observed', 'area',
          'AGENTS.md#gate-hygiene', 1, 1, '[major] Unformatted Rust file',
          'crates/order-up-server/src/api.rs', '2026-12-12T18:00:01+00:00', NULL),
         ('l-2', 'order-up', 'run-2', 1, 'LAB-119', NULL, 'review_finding', 'observed', 'repo',
          'AGENTS.md#gate-hygiene', 1, 0, '[major] Repeat formatting issue',
          'Cargo.toml', '2026-12-12T18:00:02+00:00', '2026-12-12T19:00:00+00:00'),
         ('l-3', 'order-up', 'run-3', 1, 'LAB-120', NULL, 'review_finding', 'observed', 'area',
          NULL, 0, 0, '[minor] Minor naming tweak',
          'crates/order-up-db/src/store.rs', '2026-12-12T18:00:03+00:00', NULL),
         ('l-4', 'demo', 'run-9', 1, 'LAB-121', NULL, 'pr_comment', 'instructed', 'repo',
          'docs/quality.md#traits', 1, 1, 'Avoid unwrap in handlers',
          NULL, '2026-12-12T18:00:04+00:00', NULL);",
    )
    .await
    .unwrap();
    drop(conn);

    // Unfiltered GET /api/lessons returns all 4 lessons and global summary.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/lessons",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let all: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(all["summary"]["total_lessons"], 4);
    assert_eq!(all["summary"]["unconsolidated_lessons"], 3);
    assert_eq!(all["summary"]["repeat_violations"], 3);
    assert_eq!(all["summary"]["deterministic_check_candidates"], 2);
    assert_eq!(
        all["summary"]["top_repeated_rules"][0]["rule_ref"],
        "AGENTS.md#gate-hygiene"
    );
    assert_eq!(all["summary"]["top_repeated_rules"][0]["count"], 2);
    assert_eq!(all["lessons"].as_array().unwrap().len(), 4);

    // Filtered GET /api/lessons?target=order-up&unconsolidated=true&limit=10 excludes consolidated and other targets.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/lessons?target=order-up&unconsolidated=true&limit=10",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let filtered: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(filtered["summary"]["total_lessons"], 2);
    assert_eq!(filtered["summary"]["repeat_violations"], 1);
    assert_eq!(filtered["summary"]["deterministic_check_candidates"], 1);
    assert_eq!(filtered["lessons"].as_array().unwrap().len(), 2);

    // Versioned alias GET /api/v1/lessons works identically.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/lessons?target=demo",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let demo: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(demo["summary"]["total_lessons"], 1);
    assert_eq!(demo["lessons"][0]["id"], "l-4");

    // Overlong target parameter returns 400 Bad Request.
    let long_target = format!("/api/lessons?target={}", "x".repeat(129));
    let (status, _, _) = send(
        &state,
        Method::GET,
        &long_target,
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Prometheus /metrics exposes all 4 Orderup work-lesson metrics.
    let (status, _, metrics_body) = send(
        &state,
        Method::GET,
        "/metrics",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let metrics_text = String::from_utf8(metrics_body).unwrap();
    assert!(
        metrics_text.contains("order_up_work_lessons_total 4"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_review_repeat_violations_total 3"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_review_repeat_violation_rate 0.6667"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_deterministic_check_candidates_total 2"),
        "{metrics_text}"
    );
}

#[tokio::test]
async fn lessons_consolidation_brief_endpoint_renders_and_filters_unconsolidated_lessons() {
    let (tmp, mut state) = seed_fixture().await;
    state.make_mut().fixed_now = Some(datetime!(2026-12-13 12:00 UTC));

    // Pre-0007 database without `work_lessons` degrades cleanly to an empty brief.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/lessons/consolidation-brief?target=order-up&limit=50",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let empty: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(empty["total_unconsolidated"], 0);
    assert_eq!(empty["included_lessons"], 0);
    assert_eq!(empty["lesson_ids"].as_array().unwrap().len(), 0);
    assert!(empty["markdown"]
        .as_str()
        .unwrap()
        .contains("# Orderup Skill Consolidation Brief"));

    // Seed mixed unconsolidated/consolidated, repeat, deterministic, and owner_profile rows.
    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    conn.execute(
        "CREATE TABLE work_lessons (
            id TEXT PRIMARY KEY,
            target_id TEXT NOT NULL,
            run_id TEXT,
            attempt INTEGER,
            issue_ref TEXT,
            pr_url TEXT,
            source_kind TEXT NOT NULL,
            explicitness TEXT NOT NULL,
            scope TEXT NOT NULL,
            rule_ref TEXT,
            repeat_violation INTEGER NOT NULL DEFAULT 0,
            deterministic_check_candidate INTEGER NOT NULL DEFAULT 0,
            summary TEXT NOT NULL,
            file_path TEXT,
            created_at TEXT NOT NULL,
            consolidated_at TEXT
        );
        INSERT INTO work_lessons
         (id, target_id, run_id, attempt, issue_ref, pr_url, source_kind, explicitness, scope,
          rule_ref, repeat_violation, deterministic_check_candidate, summary, file_path,
          created_at, consolidated_at)
         VALUES
         ('b-1', 'order-up', 'run-1', 1, 'LAB-120', NULL, 'review_finding', 'observed', 'area',
          'AGENTS.md#fmt', 1, 1, 'Run cargo fmt before submitting gate',
          'crates/order-up-server/src/api.rs', '2026-12-12T18:00:01+00:00', NULL),
         ('b-2', 'order-up', 'run-2', 1, 'LAB-120', NULL, 'owner_decision', 'instructed', 'owner_profile',
          NULL, 0, 0, 'Keep handoffs telegraphic',
          NULL, '2026-12-12T18:00:02+00:00', NULL),
         ('b-3', 'order-up', 'run-3', 1, 'LAB-120', NULL, 'pr_comment', 'stated', 'repo',
          NULL, 0, 0, 'Already consolidated item',
          NULL, '2026-12-12T18:00:03+00:00', '2026-12-12T19:00:00+00:00'),
         ('b-4', 'demo', 'run-4', 1, 'LAB-121', NULL, 'pr_comment', 'instructed', 'repo',
          'docs/quality.md#traits', 1, 0, 'Other target rule',
          NULL, '2026-12-12T18:00:04+00:00', NULL);
         ALTER TABLE work_lessons ADD COLUMN area TEXT;
         UPDATE work_lessons SET area = 'api' WHERE id = 'b-1';",
    )
    .await
    .unwrap();
    drop(conn);

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/lessons/consolidation-brief?target=order-up&limit=100",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let brief: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(brief["target_id"], "order-up");
    assert_eq!(brief["total_unconsolidated"], 2);
    assert_eq!(brief["included_lessons"], 2);
    assert_eq!(brief["deterministic_candidate_count"], 1);
    assert_eq!(brief["owner_profile_count"], 1);
    assert_eq!(brief["repeat_rules"][0]["rule_ref"], "AGENTS.md#fmt");
    let md = brief["markdown"].as_str().unwrap();
    assert!(md.contains("AGENTS.md#fmt"));
    assert!(md.contains("Keep handoffs telegraphic"));
    assert!(!md.contains("Already consolidated item"));
    assert!(!md.contains("Other target rule"));

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/lessons/consolidation-brief?target=order-up&area=api&limit=1",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let filtered: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(filtered["total_unconsolidated"], 1);
    assert_eq!(filtered["lesson_ids"], serde_json::json!(["b-1"]));
    assert_eq!(filtered["owner_profile_count"], 0);

    // Versioned alias GET /api/v1/lessons/consolidation-brief works identically.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/lessons/consolidation-brief?target=demo&limit=10",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let demo_brief: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(demo_brief["total_unconsolidated"], 1);
    assert_eq!(demo_brief["lesson_ids"], serde_json::json!(["b-4"]));

    // Overlong target parameter returns 400 Bad Request.
    let long_target = format!(
        "/api/lessons/consolidation-brief?target={}",
        "x".repeat(129)
    );
    let (status, _, _) = send(
        &state,
        Method::GET,
        &long_target,
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn evals_providers_health_and_builder_html_pages_render_under_strict_csp() {
    let (tmp, state) = seed_fixture().await;

    // Seed unconsolidated work_lessons so read-only /health renders target counts
    // without exposing POST /health/consolidate submission forms.
    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS work_lessons (
            id TEXT PRIMARY KEY,
            target_id TEXT NOT NULL,
            run_id TEXT,
            attempt INTEGER,
            issue_ref TEXT,
            pr_url TEXT,
            source_kind TEXT NOT NULL,
            explicitness TEXT NOT NULL,
            scope TEXT NOT NULL,
            rule_ref TEXT,
            repeat_violation INTEGER NOT NULL DEFAULT 0,
            deterministic_check_candidate INTEGER NOT NULL DEFAULT 0,
            summary TEXT NOT NULL,
            file_path TEXT,
            created_at TEXT NOT NULL,
            consolidated_at TEXT
        );
        INSERT INTO work_lessons
         (id, target_id, run_id, source_kind, explicitness, scope, rule_ref, repeat_violation,
          deterministic_check_candidate, summary, created_at, consolidated_at)
        VALUES
         ('hl-1', 'order-up', 'older', 'review_finding', 'observed', 'repo', 'no-unwrap', 1, 1, 'Avoid unwrap', '2026-12-09T17:00:00Z', NULL),
         ('hl-2', 'order-up', 'newer', 'review_finding', 'observed', 'repo', 'no-unwrap', 1, 1, 'Avoid unwrap again', '2026-12-09T17:05:00Z', NULL);",
    )
    .await
    .unwrap();
    // Legacy read-only snapshots have no publication journal or area in the task.
    for (id, lessons) in [("first", vec!["a", "b"]), ("second", vec!["b", "a", "b"])] {
        sqlx::query("INSERT INTO runs(id, issue_id, identifier, title, instructions, fingerprint, stage, created, updated, task_spec)
        VALUES (?, -1, ?, ?, '', '', 'needs_you', '2026-12-09T17:00:00Z', '2026-12-09T17:00:00Z', ?)")
        .bind(id).bind(id).bind(id).bind(serde_json::json!({"inputs":{"kind":"skill-consolidate","lesson_ids":lessons}}).to_string())
        .execute(&mut conn).await.unwrap();
    }
    drop(conn);

    for (path, expected_fragments) in [
        (
            "/evals",
            vec![
                "Evals &amp; model scorecards",
                "01 · Unified model scorecard",
                "02 · Eval catalog — what these evals test",
                "03 · Persisted eval run history",
                "href=\"/evals\"",
                "href=\"/providers\"",
            ],
        ),
        (
            "/providers",
            vec![
                "Providers &amp; model routing",
                "01 · Active routing assignments",
                "02 · Order up providers",
                "Cross-Provider Advisor",
                "Codebase Recon",
            ],
        ),
        (
            "/health",
            vec![
                "Kitchen health &amp; bottlenecks",
                "Self-correction &amp; learning",
                "Top repeated rules by target",
                "order-up: 2 unconsolidated",
                "Proposed regression checks",
                "/runs/newer",
                "/runs/older",
                "needs_you · 2 runs",
                "/runs/first",
                "/runs/second",
                "Automation &amp; schedule",
                "Weekday triage",
                "Builder watcher",
            ],
        ),
        (
            "/builder/",
            vec!["Managed runs", "LAB-88", "Build unified web UI"],
        ),
    ] {
        let (status, headers, body) =
            send(&state, Method::GET, path, Some("127.0.0.1:8741"), false).await;
        assert_eq!(status, StatusCode::OK, "expected 200 OK for {path}");
        assert_eq!(
            headers
                .get(header::CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(CSP),
            "expected strict CSP on {path}"
        );
        let html = String::from_utf8(body).unwrap();
        assert!(
            !html.contains("style="),
            "strict CSP forbids inline styles on {path}"
        );
        if path == "/health" {
            assert!(!html.contains("action=\"/health/promote-rule\""));
            assert!(
                !html.contains("action=\"/health/consolidate\""),
                "read-only /health must hide consolidation POST forms while still rendering counts"
            );
        }
        if path == "/evals" {
            assert!(
                !html.contains("action=\"/evals/run\""),
                "read-only /evals must hide eval launcher POST forms"
            );
        }
        for expected in expected_fragments {
            assert!(
                html.contains(expected),
                "expected `{expected}` in rendered HTML for {path}"
            );
        }
    }

    // Historical counts remain visible after the evidence ages out of promotion.
    let mut later = state.clone();
    later.make_mut().fixed_now = Some(state.now() + time::Duration::days(91));
    let (status, _, body) = send(
        &later,
        Method::GET,
        "/health",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let html = String::from_utf8(body).unwrap();
    assert!(html.contains("order-up: 2 unconsolidated"));
    assert!(!html.contains("Proposed regression checks"));

    // Read-only mode refuses form POSTs to /evals/run and /health/consolidate with 405.
    for path in ["/evals/run", "/health/consolidate", "/health/promote-rule"] {
        let (status, _, _) = send(&state, Method::POST, path, Some("127.0.0.1:8741"), false).await;
        assert_eq!(
            status,
            StatusCode::METHOD_NOT_ALLOWED,
            "expected 405 on {path} in read-only mode"
        );
    }

    // Read-write mode enforces browser CSRF (403 cross-origin) on new POST forms,
    // and routes same-origin POSTs to the handlers (503 when controller is detached).
    let rw_tmp = TempDir::new().unwrap();
    let (write_db, writer) =
        order_up_db::OrderUpWriteDb::open(&rw_tmp.path().join("rw.sqlite3"), 8, None)
            .await
            .unwrap();
    let rw_shutdown = CancellationToken::new();
    let rw_tok = rw_shutdown.clone();
    let rw_handle = tokio::spawn(async move {
        let _ = writer.run(rw_tok).await;
    });
    let mut rw_state = state.clone();
    rw_state.make_mut().writer = Some(write_db);
    for path in ["/evals/run", "/health/consolidate", "/health/promote-rule"] {
        let bad_req = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::HOST, "127.0.0.1:8741")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(header::ORIGIN, "https://evil.example.com")
            .body(Body::from(
                "kind=review_eval&target_id=order-up&proposal_id=example",
            ))
            .unwrap();
        let resp = router(rw_state.clone()).oneshot(bad_req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "expected 403 cross-origin CSRF rejection on {path}"
        );

        let good_req = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::HOST, "127.0.0.1:8741")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(header::ORIGIN, "http://127.0.0.1:8741")
            .body(Body::from(
                "kind=review_eval&target_id=order-up&proposal_id=example",
            ))
            .unwrap();
        let resp = router(rw_state.clone()).oneshot(good_req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "expected 503 controller-unavailable after CSRF passes on {path}"
        );
    }
    rw_shutdown.cancel();
    let _ = rw_handle.await;
}

#[tokio::test]
async fn verification_receipts_api_returns_filtered_receipts() {
    let (tmp, state) = seed_fixture().await;

    // Pre-0011 DB (no verification_receipts table) gracefully returns empty.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/verification-receipts?repo=example/order-up",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let empty: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(empty["count"], 0);
    assert_eq!(empty["receipts"].as_array().unwrap().len(), 0);
    assert_eq!(empty["in_flight"].as_array().unwrap().len(), 0);

    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    conn.execute(
        "CREATE TABLE verification_receipts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_id TEXT NOT NULL,
            repository TEXT NOT NULL,
            base_sha TEXT NOT NULL,
            commit_sha TEXT NOT NULL,
            tree_sha TEXT NOT NULL,
            policy_hash TEXT NOT NULL,
            profile_hash TEXT NOT NULL,
            tier TEXT NOT NULL,
            source TEXT NOT NULL,
            patch_id TEXT,
            changed_paths_json TEXT NOT NULL DEFAULT '[]',
            passed_stages_json TEXT NOT NULL DEFAULT '[]',
            scope_json TEXT NOT NULL DEFAULT '{}',
            run_id TEXT,
            pr_number INTEGER,
            verified_at TEXT NOT NULL
        );
        INSERT INTO verification_receipts
         (target_id, repository, base_sha, commit_sha, tree_sha, policy_hash, profile_hash,
          tier, source, patch_id, changed_paths_json, passed_stages_json, scope_json,
          run_id, pr_number, verified_at)
         VALUES
         ('order-up', 'example/order-up',
          '1111111111111111111111111111111111111111',
          '2222222222222222222222222222222222222222',
          '3333333333333333333333333333333333333333',
          'pol-1', 'prof-1', 'pr', 'pr_verify', NULL, '[\"src/lib.rs\"]', '[\"test\"]', '{}',
          NULL, 241, '2026-12-14T04:00:00Z'),
         ('demo', 'example/demo',
          '4444444444444444444444444444444444444444',
          '5555555555555555555555555555555555555555',
          '6666666666666666666666666666666666666666',
          'pol-2', 'prof-2', 'full', 'land_queue', NULL, '[]', '[\"gate\"]', '{}',
          NULL, 666, '2026-12-14T04:05:00Z');",
    )
    .await
    .unwrap();
    drop(conn);

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/verification-receipts?repo=example/order-up&pr=241",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let filtered: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(filtered["count"], 1);
    assert_eq!(filtered["receipts"][0]["target_id"], "order-up");
    assert_eq!(filtered["receipts"][0]["source"], "pr_verify");
    assert_eq!(filtered["receipts"][0]["tier"], "pr");
    assert_eq!(
        filtered["receipts"][0]["tree_sha"],
        "3333333333333333333333333333333333333333"
    );

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/verification-receipts?tree=6666666666666666666666666666666666666666",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let by_tree: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(by_tree["count"], 1);
    assert_eq!(by_tree["receipts"][0]["repository"], "example/demo");
    assert_eq!(by_tree["receipts"][0]["tier"], "full");
}

#[tokio::test]
async fn usage_endpoint_and_metrics_surface_token_cost_and_degrade_pre_0012() {
    let (tmp, state) = seed_fixture().await;

    // Pre-0012 database (without `session_usage` table) degrades cleanly to zero summary & empty list.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/usage",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let empty: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(empty["summary"]["total_sessions"], 0);
    assert_eq!(empty["sessions"].as_array().unwrap().len(), 0);

    // Create `session_usage` table matching 0012 and seed coder + reviewer rows.
    let db_path = tmp.path().join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE session_usage (
            id TEXT PRIMARY KEY,
            target_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            attempt INTEGER NOT NULL,
            role TEXT NOT NULL,
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            input_tokens INTEGER NOT NULL DEFAULT 0,
            output_tokens INTEGER NOT NULL DEFAULT 0,
            cached_tokens INTEGER NOT NULL DEFAULT 0,
            cache_write_tokens INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0,
            cost_usd REAL NOT NULL DEFAULT 0.0,
            duration_secs INTEGER,
            tool_calls INTEGER NOT NULL DEFAULT 0,
            tool_errors INTEGER NOT NULL DEFAULT 0,
            repeated_file_reads INTEGER NOT NULL DEFAULT 0,
            files_changed INTEGER NOT NULL DEFAULT 0,
            insertions INTEGER NOT NULL DEFAULT 0,
            deletions INTEGER NOT NULL DEFAULT 0,
            efficiency_rating TEXT,
            efficiency_suggestions INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        )",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO session_usage
         (id, target_id, run_id, attempt, role, provider, model,
          input_tokens, output_tokens, cached_tokens, cache_write_tokens, total_tokens,
          cost_usd, duration_secs, tool_calls, tool_errors, repeated_file_reads,
          files_changed, insertions, deletions, efficiency_rating, efficiency_suggestions, created_at)
         VALUES
         ('u-1', 'order-up', 'r1', 1, 'implement', 'codex', 'gpt-6.2-sol', 60000, 2000, 50000, 0, 112000, 0.22, 110, 18, 2, 3, 4, 90, 12, NULL, 0, '2026-12-12T20:00:00+00:00'),
         ('u-2', 'order-up', 'r1', 1, 'review', 'claude', 'claude-opus-5', 20000, 1000, 10000, 3000, 34000, 0.13, 35, 5, 0, 0, 4, 90, 12, 'moderate', 2, '2026-12-12T20:02:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/usage?target=order-up",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(report["summary"]["total_sessions"], 2);
    assert_eq!(report["summary"]["input_tokens"], 80000);
    assert_eq!(report["summary"]["output_tokens"], 3000);
    assert_eq!(report["summary"]["cached_tokens"], 60000);
    assert_eq!(report["summary"]["cache_write_tokens"], 3000);
    assert_eq!(report["summary"]["efficiency_suggestions"], 2);
    assert_eq!(report["summary"]["by_rating"]["moderate"], 1);
    assert_eq!(report["sessions"].as_array().unwrap().len(), 2);

    let (status, _, metrics_body) = send(
        &state,
        Method::GET,
        "/metrics",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let metrics_text = String::from_utf8(metrics_body).unwrap();
    assert!(
        metrics_text.contains("order_up_session_tokens_total{kind=\"input\"} 80000"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_session_cost_usd_total 0.350000"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_efficiency_suggestions_total 2"),
        "{metrics_text}"
    );
}

#[tokio::test]
async fn failing_nightly_surfaces_in_signals_summary_and_metrics() {
    let (tmp, state) = seed_fixture().await;
    let db_path = tmp.path().join("runs.sqlite3");

    let mut nightly = order_up_core::nightly::NightlySweepState::default();
    nightly.record_run(order_up_core::nightly::NightlyTargetRunUpdate {
        target_id: "order-up".to_owned(),
        repository: "example/order-up".to_owned(),
        branch: "main".to_owned(),
        status: order_up_core::nightly::NightlyStatus::Failed,
        head: Some("a".repeat(40)),
        stages: vec!["flake-check".to_owned()],
        failed_stage: Some("flake-check".to_owned()),
        summary: Some("NixOS VM check timed out".to_owned()),
        duration_ms: Some(45_000),
        log_path: None,
        now_unix: 1_765_550_000,
        now_iso: "2026-12-12T10:00:00+00:00".to_owned(),
        interval_secs: 86_400,
    });
    let nightly_json = serde_json::to_string(&nightly).unwrap();

    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .connect()
        .await
        .unwrap();
    sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
        .bind(order_up_core::nightly::NIGHTLY_SWEEP_SETTING_KEY)
        .bind(&nightly_json)
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS verification_phase_telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_id TEXT NOT NULL,
            repository TEXT NOT NULL,
            source TEXT NOT NULL,
            tier TEXT NOT NULL,
            stage_key TEXT NOT NULL,
            phase_name TEXT NOT NULL,
            outcome TEXT NOT NULL,
            duration_ms INTEGER NOT NULL DEFAULT 0,
            skip_reason TEXT,
            run_id TEXT,
            pr_number INTEGER,
            head_sha TEXT,
            recorded_at TEXT NOT NULL
        )",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO verification_phase_telemetry
         (target_id, repository, source, tier, stage_key, phase_name, outcome, duration_ms, skip_reason, recorded_at)
         VALUES
         ('order-up', 'example/order-up', 'nightly', 'full', 'flake-check', 'flake-check', 'failed', 45000, NULL, '2026-12-12T10:00:00+00:00'),
         ('order-up', 'example/order-up', 'land_queue', 'scoped', 'gate', 'ui', 'skipped', 0, 'no matching changed paths', '2026-12-12T10:01:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);

    // 1. `/api/v1/signals` surfaces `nightlySignals` and includes it in `totalSignals`.
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/signals",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let signals_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let nightly_items = signals_json["nightlySignals"].as_array().unwrap();
    assert_eq!(nightly_items.len(), 1);
    assert_eq!(nightly_items[0]["target"], "order-up");
    assert_eq!(nightly_items[0]["failedStage"], "flake-check");
    assert_eq!(nightly_items[0]["consecutiveFailures"], 1);
    assert!(signals_json["totalSignals"].as_u64().unwrap() >= 1);

    // 2. `/api/v1/summary` surfaces `nightlyFailures` and counts it in `signalsCount`.
    let (status, _, summary_body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let summary_json: serde_json::Value = serde_json::from_slice(&summary_body).unwrap();
    assert_eq!(summary_json["nightlyFailures"], 1);
    assert!(summary_json["signalsCount"].as_u64().unwrap() >= 1);

    // 3. `/signals` HTML page renders the failing nightly section.
    let (status, _, html_body) = send(
        &state,
        Method::GET,
        "/signals",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let html_text = String::from_utf8(html_body).unwrap();
    assert!(
        html_text.contains("Nightly scheduled checks failing (1)")
            && html_text.contains("flake-check"),
        "expected failing nightly card in /signals HTML"
    );

    // 4. `/metrics` exports nightly and phase telemetry Prometheus metrics.
    let (status, _, metrics_body) = send(
        &state,
        Method::GET,
        "/metrics",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let metrics_text = String::from_utf8(metrics_body).unwrap();
    assert!(
        metrics_text.contains("order_up_nightly_targets_total 1"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_nightly_targets_failing 1"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_nightly_failures_total 1"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_nightly_last_status{target=\"order-up\"} 0"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains(
            "order_up_nightly_last_run_timestamp_seconds{target=\"order-up\"} 1765550000"
        ),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_verification_phases_recorded_total 2"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_verification_phases_skipped_total 1"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_coder_loops_detected_total 0"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_coder_loops_broken_total 0"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("order_up_coder_loops_observed_total 0"),
        "{metrics_text}"
    );
}

#[tokio::test]
async fn run_assumptions_separate_disclosures_and_escape_agent_text() {
    let (tmp, state) = seed_fixture().await;
    let mut conn = SqliteConnectOptions::new()
        .filename(tmp.path().join("runs.sqlite3"))
        .connect()
        .await
        .unwrap();
    let choice = json!({
        "decision":"Hide <script>empty</script> rows", "basis":"Prior view", "impact":"Shorter list",
        "file":"src/page.rs", "line":18, "confidence":"medium", "reversibility":"easy"
    });
    let mut coder = choice.clone();
    coder["decision"] = json!("Use local time");
    let detail = json!({
        "verdict":{"assumptions":[choice]}, "coder":{"assumptions":[coder]},
        "private":"Internal metadata"
    });
    sqlx::query("INSERT INTO rounds (run_id, attempt, round, kind, head, finished, outcome, detail)
                 SELECT id, attempt, 1, 'review', head, updated, 'pass', ? FROM runs WHERE id = 'run-88'")
        .bind(detail.to_string()).execute(&mut conn).await.unwrap();
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/runs/run-88",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let html = String::from_utf8(body).unwrap();
    assert!(html.contains("Independent reviewer"));
    assert!(html.contains("Coder disclosures"));
    assert!(html.contains("src/page.rs:18"));
    assert!(html.contains("&lt;script&gt;empty&lt;/script&gt;"));
    assert!(!html.contains("<script>empty"));
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/runs/run-88",
        Some("localhost"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json["assumptions"]["review"]["assumptions"],
        json!([choice])
    );
    assert_eq!(json["assumptions"]["coder_disclosures"], json!([coder]));
    assert!(!json.to_string().contains("Internal metadata"));
}

#[tokio::test]
async fn summary_and_workstreams_share_owner_attention_with_legacy_questions() {
    let (tmp, mut state) = seed_fixture().await;
    let data = include_str!("../../order-up-core/tests/fixtures/focus.generated.json");
    let fixture: Value = serde_json::from_str(data).unwrap();
    state.make_mut().fixed_now = Some(
        time::OffsetDateTime::from_unix_timestamp(fixture["nowMs"].as_i64().unwrap() / 1000)
            .unwrap(),
    );
    let mut conn = SqliteConnectOptions::new()
        .filename(tmp.path().join("runs.sqlite3"))
        .connect()
        .await
        .unwrap();
    conn.execute("CREATE TABLE run_questions(run_id TEXT, attempt INTEGER, status TEXT)")
        .await
        .unwrap();
    conn.execute("INSERT INTO run_questions VALUES ('four',2,'pending'),('one',2,'pending')")
        .await
        .unwrap();
    let mut items = fixture["items"].clone();
    for item in items.as_array_mut().unwrap() {
        item.as_object_mut().unwrap().remove("section");
    }
    items[3]["action"] = json!("retry");
    sqlx::query("UPDATE settings SET value=? WHERE key='order_up_board'")
        .bind(json!({"projects":[],"unfiled":[],"needsYou":items,"needsYouCount":5}).to_string())
        .execute(&mut conn)
        .await
        .unwrap();
    for route in ["/api/v1/summary", "/api/v1/workstreams"] {
        let (status, _, body) =
            send(&state, Method::GET, route, Some("127.0.0.1:8741"), false).await;
        assert_eq!(status, StatusCode::OK);
        let data: Value = serde_json::from_slice(&body).unwrap();
        if route.ends_with("summary") {
            assert_eq!(data["attentionCounts"], fixture["counts"]);
        } else {
            assert_eq!(data["needsYou"], fixture["items"]);
        }
    }
}

#[tokio::test]
async fn summary_exposes_aggregate_only_expediter_without_per_run_or_stale_leakage() {
    use order_up_core::expediter::{
        DriveStateCounts, ExpediterActionKind, ExpediterConfig, ExpediterMode, ExpediterProposal,
        ExpediterState, ExpediterSweepPlan, ExpediterThreadState, ThreadDriveState,
        TrackedRunDrive, MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS, WORKSTREAM_EXPEDITER_SETTING_KEY,
    };

    let (tmp, mut state) = seed_fixture().await;
    let base_now = 1_800_000_000i64;
    state.make_mut().fixed_now = Some(time::OffsetDateTime::from_unix_timestamp(base_now).unwrap());

    let mut conn = SqliteConnectOptions::new()
        .filename(tmp.path().join("runs.sqlite3"))
        .connect()
        .await
        .unwrap();

    // 1. Absent setting omits `expediter` cleanly and preserves security headers & baseline counts.
    let (status, headers, baseline_body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    assert_eq!(headers.get("x-content-type-options").unwrap(), "nosniff");
    let baseline: Value = serde_json::from_slice(&baseline_body).unwrap();
    assert!(baseline.get("expediter").is_none());
    let base_needs_you = baseline["needsYouCount"].as_u64().unwrap();
    let base_signals = baseline["signalsCount"].as_u64().unwrap();
    let base_active = baseline["activeRuns"].as_u64().unwrap();

    // 2. Fresh shadow sweep with sensitive sentinels exposes strict camelCase aggregates only
    //    and never leaks per-run/PR/thread/reason fields or alters sidebar counts.
    let mut exp = ExpediterState {
        config: ExpediterConfig::default(),
        thread: Some(ExpediterThreadState {
            agent_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            created_at: base_now - 60,
            turn_count: 2,
            last_posted_at: base_now,
            rotations: 0,
            last_rotated_at: None,
        }),
        ..Default::default()
    };
    let first_plan = ExpediterSweepPlan {
        drive_counts: DriveStateCounts {
            driving: 1,
            waiting_external: 3,
            needs_owner: 2,
            done: 19,
            parked: 1,
        },
        tracked_runs: vec![TrackedRunDrive {
            run_id: "SENTINEL-RUN-ID-42".to_owned(),
            identifier: "SENTINEL-ISSUE-42".to_owned(),
            target_id: "SENTINEL-TARGET-PRIVATE".to_owned(),
            stage: "pr_open".to_owned(),
            drive_state: ThreadDriveState::WaitingExternal,
            reason: "SENTINEL-TRACKED-REASON".to_owned(),
            updated_at: base_now - 30,
            pr_url: Some("https://github.com/acme/sentinel-repo/pull/42".to_owned()),
            owner_brief: None,
        }],
        proposals: vec![ExpediterProposal {
            fingerprint: "sentinel-fp-42".to_owned(),
            run_id: "SENTINEL-RUN-ID-42".to_owned(),
            identifier: "SENTINEL-ISSUE-42".to_owned(),
            target_id: "SENTINEL-TARGET-PRIVATE".to_owned(),
            pr_url: Some("https://github.com/acme/sentinel-repo/pull/42".to_owned()),
            drive_state: ThreadDriveState::WaitingExternal,
            action: ExpediterActionKind::NudgeOwnerOrAutoLand,
            reason: "SENTINEL-PROPOSAL-REASON".to_owned(),
            proposed_at: base_now,
            owner_brief: None,
        }],
        active_ci_authorizations: std::collections::BTreeMap::new(),
    };
    exp.apply_sweep(&first_plan, base_now);
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&exp).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();

    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let raw_text = String::from_utf8(body.clone()).unwrap();
    for forbidden in [
        "SENTINEL-RUN-ID-42",
        "SENTINEL-ISSUE-42",
        "SENTINEL-TARGET-PRIVATE",
        "SENTINEL-TRACKED-REASON",
        "SENTINEL-PROPOSAL-REASON",
        "sentinel-repo",
        "sentinel-fp-42",
        "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "last_summary",
        "tracked_runs",
        "recent_proposals",
        "drive_counts",
        "pending_proposals_count",
        "waiting_external",
        "needs_owner",
    ] {
        assert!(
            !raw_text.contains(forbidden),
            "summary response leaked forbidden token `{forbidden}`: {raw_text}"
        );
    }
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["needsYouCount"].as_u64().unwrap(), base_needs_you);
    assert_eq!(json["signalsCount"].as_u64().unwrap(), base_signals);
    assert_eq!(json["activeRuns"].as_u64().unwrap(), base_active);
    assert_eq!(
        json["expediter"],
        json!({
            "mode": "shadow",
            "corrupt": false,
            "driveCounts": {
                "driving": 1,
                "waitingExternal": 3,
                "needsOwner": 2,
                "done": 19,
                "parked": 1
            },
            "pendingProposalsCount": 1
        })
    );

    // 3. Fresh empty sweep after earlier proposals updates driveCounts while preserving
    //    bounded shadow history count (matching Health for shadow mode).
    let t2 = base_now + 300;
    state.make_mut().fixed_now = Some(time::OffsetDateTime::from_unix_timestamp(t2 + 15).unwrap());
    let empty_plan = ExpediterSweepPlan {
        drive_counts: DriveStateCounts {
            driving: 0,
            waiting_external: 0,
            needs_owner: 0,
            done: 25,
            parked: 0,
        },
        tracked_runs: Vec::new(),
        proposals: Vec::new(),
        active_ci_authorizations: std::collections::BTreeMap::new(),
    };
    assert!(exp.apply_sweep(&empty_plan, t2).is_empty());
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&exp).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json["expediter"],
        json!({
            "mode": "shadow",
            "corrupt": false,
            "driveCounts": {
                "driving": 0,
                "waitingExternal": 0,
                "needsOwner": 0,
                "done": 25,
                "parked": 0
            },
            "pendingProposalsCount": 1
        })
    );

    // 4. Stale sweep scrubs driveCounts and pendingProposalsCount cleanly.
    state.make_mut().fixed_now = Some(
        time::OffsetDateTime::from_unix_timestamp(t2 + MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS + 1)
            .unwrap(),
    );
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json["expediter"],
        json!({
            "mode": "shadow",
            "corrupt": false,
            "driveCounts": null,
            "pendingProposalsCount": 0
        })
    );

    // 5. Future timestamp (`last_sweep_at > fixed_now`) scrubs counts fail-closed.
    state.make_mut().fixed_now = Some(time::OffsetDateTime::from_unix_timestamp(t2 - 10).unwrap());
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json["expediter"],
        json!({
            "mode": "shadow",
            "corrupt": false,
            "driveCounts": null,
            "pendingProposalsCount": 0
        })
    );

    // 6. Disabled (`off`) mode scrubs leftover counts/proposals even with fresh timestamp.
    state.make_mut().fixed_now = Some(time::OffsetDateTime::from_unix_timestamp(t2 + 15).unwrap());
    let mut off_exp = exp.clone();
    off_exp.config.mode = ExpediterMode::Off;
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&off_exp).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json["expediter"],
        json!({
            "mode": "off",
            "corrupt": false,
            "driveCounts": null,
            "pendingProposalsCount": 0
        })
    );

    // 6b. Live controller switched to `off` overrides a fresh `shadow` SQLite ledger
    //     (matching Health when sweeps stop without rewriting the stored ledger).
    state.make_mut().fixed_now = Some(time::OffsetDateTime::from_unix_timestamp(t2 + 15).unwrap());
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&exp).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();
    let ctrl_tmp = TempDir::new().unwrap();
    let (write_db, writer) =
        order_up_db::OrderUpWriteDb::open(&ctrl_tmp.path().join("ctrl.sqlite3"), 8, None)
            .await
            .unwrap();
    let ctrl_cancel = CancellationToken::new();
    let writer_handle = tokio::spawn({
        let cancel = ctrl_cancel.clone();
        async move { writer.run(cancel).await }
    });
    let off_ctrl_cfg: order_up_controller::ControllerConfig = serde_json::from_value(json!({
        "state": ctrl_tmp.path().join("state"),
        "runtime": "local",
        "owner": "alice",
        "repositories": {},
        "expediter": { "mode": "off" },
    }))
    .unwrap();
    let off_deps =
        support::build_hermetic_controller_deps(off_ctrl_cfg, Arc::new(write_db), ctrl_tmp.path());
    state.make_mut().controller = Some(Arc::new(order_up_controller::Controller::new(off_deps)));
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json["expediter"],
        json!({
            "mode": "off",
            "corrupt": false,
            "driveCounts": null,
            "pendingProposalsCount": 0
        })
    );
    state.make_mut().controller = None;
    ctrl_cancel.cancel();
    let _ = writer_handle.await;

    // 7. Duplicate key inside `cooldowns` of an otherwise 100% valid ledger emits fixed
    //    safe corrupt marker without leaking parser keys.
    let valid_json = serde_json::to_string(&exp).unwrap();
    let corrupt_raw = valid_json.replacen(
        r#""cooldowns":{"#,
        r#""cooldowns":{"dup_secret_token_999":1800000000,"dup_secret_token_999":1800000001,"#,
        1,
    );
    assert_ne!(corrupt_raw, valid_json);
    assert!(
        serde_json::from_str::<ExpediterState>(&corrupt_raw).is_ok(),
        "fixture must remain valid under permissive serde_json so duplicate-key rejection is isolated"
    );
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(&corrupt_raw)
        .execute(&mut conn)
        .await
        .unwrap();
    let (status, _, body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let raw_corrupt = String::from_utf8(body.clone()).unwrap();
    assert!(!raw_corrupt.contains("dup_secret_token_999"));
    assert!(!raw_corrupt.contains("duplicate"));
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json["expediter"],
        json!({
            "mode": "shadow",
            "corrupt": true,
            "driveCounts": null,
            "pendingProposalsCount": 0
        })
    );
}

#[tokio::test]
async fn summary_suppresses_fresh_expediter_counts_without_verified_hold() {
    use order_up_core::expediter::{
        DriveStateCounts, ExpediterConfig, ExpediterMode, ExpediterState, ExpediterSweepPlan,
        WORKSTREAM_EXPEDITER_SETTING_KEY,
    };

    async fn get_summary(state: &AppState) -> Value {
        let (status, _, body) = send(
            state,
            Method::GET,
            "/api/v1/summary",
            Some("127.0.0.1:8741"),
            false,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        serde_json::from_slice(&body).unwrap()
    }

    let (tmp, state) = seed_fixture().await;
    let mut conn = SqliteConnectOptions::new()
        .filename(tmp.path().join("runs.sqlite3"))
        .connect()
        .await
        .unwrap();
    let mut exp = ExpediterState {
        config: ExpediterConfig {
            mode: ExpediterMode::Active,
            ..Default::default()
        },
        ..Default::default()
    };
    exp.apply_sweep(
        &ExpediterSweepPlan {
            drive_counts: DriveStateCounts {
                driving: 1,
                ..Default::default()
            },
            tracked_runs: Vec::new(),
            proposals: Vec::new(),
            active_ci_authorizations: std::collections::BTreeMap::new(),
        },
        state.now().unix_timestamp(),
    );
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&exp).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();
    let fresh = get_summary(&state).await;
    assert_eq!(fresh["expediterHold"], "clear");
    assert_eq!(fresh["expediter"]["driveCounts"]["driving"], 1);

    // The permissive flow decoder accepts nested duplicates. The execution
    // decoder rejects them even if the outer hold appears clearly disabled.
    for (raw, expected) in [
        (r#"{"enabled":true}"#, Some("held")),
        (r#"{"enabled":false,"extra":{"x":1,"x":2}}"#, None),
        (r#"{"enabled":true,"enabled":false}"#, None),
        (r#"{"enabled":"false"}"#, None),
        ("{", None),
        (r#"{"enabled":false}"#, Some("clear")),
    ] {
        sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES ('execution_hold', ?)")
            .bind(raw)
            .execute(&mut conn)
            .await
            .unwrap();
        let payload = get_summary(&state).await;
        assert_eq!(payload["openOrders"], fresh["openOrders"]);
        if let Some(label) = expected {
            assert_eq!(payload["expediterHold"], label);
            assert_eq!(payload["hold"].is_string(), label == "held");
            assert_eq!(payload["expediter"], fresh["expediter"]);
        } else {
            assert!(payload.get("expediterHold").is_none());
            assert!(payload.get("expediter").is_none());
        }
    }

    // Fail only the flow map while both strict settings remain readable.
    conn.execute("ALTER TABLE pending_coder_cleanup RENAME TO unavailable_cleanup")
        .await
        .unwrap();
    let unavailable = get_summary(&state).await;
    assert_eq!(unavailable["openOrders"], fresh["openOrders"]);
    assert!(unavailable["hold"].is_null());
    assert!(unavailable.get("expediter").is_none());
    assert!(unavailable.get("expediterHold").is_none());
}

#[tokio::test]
async fn active_expediter_summary_and_health_show_actions_without_shadow_leakage() {
    use order_up_core::expediter::{
        DriveStateCounts, ExpediterActionKind, ExpediterActionOutcome, ExpediterActionRecord,
        ExpediterConfig, ExpediterMode, ExpediterProposal, ExpediterState, ExpediterSweepPlan,
        ThreadDriveState, WORKSTREAM_EXPEDITER_SETTING_KEY,
    };

    let (tmp, mut state) = seed_fixture().await;
    let base_now = 1_800_000_000i64;
    state.make_mut().fixed_now = Some(time::OffsetDateTime::from_unix_timestamp(base_now).unwrap());

    let mut conn = SqliteConnectOptions::new()
        .filename(tmp.path().join("runs.sqlite3"))
        .connect()
        .await
        .unwrap();

    // Seed an Active Expediter state that still carries legacy historical Shadow `recent_proposals`
    // and zero `recent_actions` yet: `/api/v1/summary` must report `mode = "active"` and
    // `pendingProposalsCount = 0`, and `/health` must NOT render the historical Shadow proposals.
    let mut active_exp = ExpediterState {
        config: ExpediterConfig {
            mode: ExpediterMode::Active,
            ..Default::default()
        },
        recent_proposals: vec![ExpediterProposal {
            fingerprint: "legacy-shadow-only".to_owned(),
            run_id: "r-old".to_owned(),
            identifier: "LEGACY-SHADOW-99".to_owned(),
            target_id: "demo".to_owned(),
            drive_state: ThreadDriveState::WaitingExternal,
            action: ExpediterActionKind::EnqueueReviseForCi,
            reason: "HISTORICAL-SHADOW-MUST-NOT-RENDER-IN-ACTIVE".to_owned(),
            pr_url: None,
            proposed_at: base_now - 600,
            owner_brief: None,
        }],
        ..Default::default()
    };
    active_exp.apply_sweep(
        &ExpediterSweepPlan {
            drive_counts: DriveStateCounts {
                driving: 1,
                waiting_external: 2,
                needs_owner: 0,
                done: 5,
                parked: 0,
            },
            tracked_runs: Vec::new(),
            proposals: Vec::new(),
            active_ci_authorizations: std::collections::BTreeMap::new(),
        },
        base_now,
    );
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&active_exp).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();

    let (status, _, summary_body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let summary_json: Value = serde_json::from_slice(&summary_body).unwrap();
    assert_eq!(
        summary_json["expediter"],
        json!({
            "mode": "active",
            "corrupt": false,
            "driveCounts": {
                "driving": 1,
                "waitingExternal": 2,
                "needsOwner": 0,
                "done": 5,
                "parked": 0
            },
            "pendingProposalsCount": 0
        })
    );

    let (status, _, health_empty_body) = send(
        &state,
        Method::GET,
        "/health",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let health_empty = String::from_utf8(health_empty_body).unwrap();
    assert!(health_empty.contains("active"));
    assert!(
        !health_empty.contains("HISTORICAL-SHADOW-MUST-NOT-RENDER-IN-ACTIVE"),
        "Active /health card must never display legacy Shadow recent_proposals"
    );

    // Record one Executed Active action and confirm `/health` displays it cleanly while
    // `/api/v1/summary` still stays aggregate-only without leaking per-run detail.
    assert!(active_exp.record_actions_for_sweep(
        active_exp.sweep_seq,
        base_now,
        vec![ExpediterActionRecord {
            fingerprint: "fp-act-1".to_owned(),
            run_id: "r-parent-1".to_owned(),
            identifier: "DEMO-ACTIVE-42".to_owned(),
            target_id: "demo".to_owned(),
            pr_url: Some("https://github.com/acme/demo/pull/42".to_owned()),
            action: ExpediterActionKind::EnqueueReviseForCi,
            outcome: ExpediterActionOutcome::Executed,
            detail: "Queued CI revision run child1234 for PR #42.".to_owned(),
            spawned_run_id: Some("child1234-run".to_owned()),
            recorded_at: base_now,
        }],
    ));
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&active_exp).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();

    let (status, _, health_act_body) = send(
        &state,
        Method::GET,
        "/health",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let health_act = String::from_utf8(health_act_body).unwrap();
    assert!(health_act.contains("DEMO-ACTIVE-42"));
    assert!(health_act.contains("executed"));
    assert!(health_act.contains("Queued CI revision run child1234"));
    assert!(!health_act.contains("HISTORICAL-SHADOW-MUST-NOT-RENDER-IN-ACTIVE"));

    let (status, _, summary_act_body) = send(
        &state,
        Method::GET,
        "/api/v1/summary",
        Some("127.0.0.1:8741"),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let summary_act_raw = String::from_utf8(summary_act_body).unwrap();
    assert!(!summary_act_raw.contains("DEMO-ACTIVE-42"));
    assert!(!summary_act_raw.contains("child1234"));
}
