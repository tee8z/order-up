//! End-to-end binary tests for `order-up provider <status|connect|verify>`
//! against a live loopback Axum `order-up-server` instance.

mod support;

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;

use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::{Controller, ControllerConfig};
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_db::OrderUpWriteDb;
use order_up_server::router::router;
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use tempfile::TempDir;
use time::macros::datetime;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

async fn spawn_loopback_server(runtime: &str) -> (TempDir, String, CancellationToken) {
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
        controller: Some(controller),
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

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(state);
    let serve_cancel = cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                serve_cancel.cancelled().await;
            })
            .await;
    });

    (tmp, format!("http://{addr}"), cancel)
}

#[tokio::test]
async fn order_up_provider_cli_status_help_secret_guard_and_remote_mode() {
    let bin = env!("CARGO_BIN_EXE_order-up");

    // 1. --help exits 0 and documents subcommands.
    let help = Command::new(bin)
        .args(["provider", "--help"])
        .output()
        .await
        .unwrap();
    assert!(help.status.success());
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(help_text.contains("order-up provider status"));
    assert!(help_text.contains("order-up provider connect"));

    // 2. Rejects passing secrets via CLI flags.
    let bad_secret = Command::new(bin)
        .args([
            "provider",
            "connect",
            "kitchen-maple",
            "--use",
            "coding",
            "--api-key",
            "should-never-pass-on-argv",
        ])
        .output()
        .await
        .unwrap();
    assert!(!bad_secret.status.success());
    assert!(String::from_utf8_lossy(&bad_secret.stderr).contains("shell history"));

    // 3. `status --json` against loopback local server succeeds with zero model turns.
    let (_tmp_local, local_url, cancel_local) = spawn_loopback_server("local").await;
    let status_out = Command::new(bin)
        .args(["provider", "status", "--json", "--server-url", &local_url])
        .env_remove("ORDER_UP_API_TOKEN")
        .env_remove("ORDER_UP_API_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(
        status_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(parsed["host_mode"], "local_builder");
    assert!(parsed["connections"].is_array());
    cancel_local.cancel();

    // 4. Remote (Ghost Kitchen) mode refuses local cook connect via CLI.
    let (_tmp_remote, remote_url, cancel_remote) = spawn_loopback_server("remote").await;
    let remote_connect = Command::new(bin)
        .args([
            "provider",
            "connect",
            "kitchen-maple",
            "--use",
            "coding",
            "--server-url",
            &remote_url,
        ])
        .stdin(Stdio::null())
        .env_remove("ORDER_UP_API_TOKEN")
        .env_remove("ORDER_UP_API_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(!remote_connect.status.success());
    assert!(String::from_utf8_lossy(&remote_connect.stderr).contains("Ghost Kitchen"));
    cancel_remote.cancel();
}
