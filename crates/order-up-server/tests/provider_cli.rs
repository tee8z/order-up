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
use order_up_core::provider_onboarding::{
    AuthState, CredentialOwner, EnrollmentState, InstallState, ProviderInstanceId, UsageState,
    VerificationState,
};
use order_up_db::{OrderUpWriteDb, StoredProviderConnection};
use order_up_server::router::router;
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use tempfile::TempDir;
use time::macros::datetime;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

async fn spawn_loopback_server(
    runtime: &str,
) -> (TempDir, String, OrderUpWriteDb, CancellationToken) {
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
        writer: Some(write_db.clone()),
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

    (tmp, format!("http://{addr}"), write_db, cancel)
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
    let (_tmp_local, local_url, local_db, cancel_local) = spawn_loopback_server("local").await;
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

    // 3b. Native Maple browser onboarding rejects `--stage-replacement` BEFORE
    // launching any Maple binary or browser OAuth flow.
    let staged_maple = Command::new(bin)
        .args([
            "provider",
            "connect",
            "maple",
            "--use",
            "usage",
            "--stage-replacement",
            "--maple-bin",
            "/nonexistent/should-never-run-maple",
            "--server-url",
            &local_url,
        ])
        .stdin(Stdio::null())
        .env_remove("ORDER_UP_API_TOKEN")
        .env_remove("ORDER_UP_API_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(
        !staged_maple.status.success(),
        "native Maple browser flow must refuse --stage-replacement"
    );
    let staged_stderr = String::from_utf8_lossy(&staged_maple.stderr);
    assert!(
        staged_stderr.contains("Refusing `--stage-replacement`"),
        "expected explicit refusal message, got: {staged_stderr}"
    );
    assert!(
        !staged_stderr.contains("should-never-run-maple"),
        "must fail before invoking maple binary: {staged_stderr}"
    );

    // 3c. Seed a connected operator Maple connection and confirm pre-rotation
    // disclosure is still printed to stderr even when `--json` is passed.
    let http = reqwest::Client::new();
    let start_resp = http
        .post(format!("{local_url}/api/v1/providers/onboarding/start"))
        .header("X-Order-Up-Local", "1")
        .json(&json!({
            "provider_id": "maple",
            "uses": ["usage_reporting"],
            "mechanism": "browser_callback",
            "ttl_secs": 300
        }))
        .send()
        .await
        .unwrap();
    assert!(
        start_resp.status().is_success(),
        "onboarding start failed: {}",
        start_resp.status()
    );
    let started: Value = start_resp.json().await.unwrap();
    let sid = started["session_id"].as_str().unwrap();
    let submit_res = http
        .post(format!(
            "{local_url}/api/v1/providers/onboarding/{sid}/submit"
        ))
        .header("X-Order-Up-Local", "1")
        .json(&json!({
            "account_label": "Existing Maple",
            "verify_coding": false
        }))
        .send()
        .await
        .unwrap();
    assert!(
        submit_res.status().is_success(),
        "onboarding submit failed: {}",
        submit_res.status()
    );

    let maple_rotate_json = Command::new(bin)
        .args([
            "provider",
            "connect",
            "maple",
            "--use",
            "usage",
            "--json",
            "--maple-bin",
            "/nonexistent/maple-after-disclosure",
            "--server-url",
            &local_url,
        ])
        .stdin(Stdio::null())
        .env_remove("ORDER_UP_API_TOKEN")
        .env_remove("ORDER_UP_API_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(!maple_rotate_json.status.success());
    let rotate_stderr = String::from_utf8_lossy(&maple_rotate_json.stderr);
    assert!(
        rotate_stderr.contains("Note before rotating maple:"),
        "pre-rotation disclosure must be emitted on stderr even with --json: {rotate_stderr}"
    );

    // 3d. `disconnect maple --use coding --force` MUST preserve the explicitly
    // named operator provider `maple`, be rejected by the server, and leave
    // `kitchen-maple` connection and `settings.agents` completely untouched.
    let cook_maple_id = ProviderInstanceId::parse("kitchen-maple").unwrap();
    local_db
        .upsert_provider_connection(StoredProviderConnection {
            provider_id: cook_maple_id.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Cook Key".to_owned()),
                auth_method: Some("api_key".to_owned()),
            },
            verification: VerificationState::Passed {
                verified_at: "2026-12-29T22:00:00Z".to_owned(),
                model: Some("kimi-k2-5".to_owned()),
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
    let initial_agents = json!({
        "coder": "kitchen-maple",
        "disabled": [],
        "revision": 1,
    });
    local_db
        .set_setting("agents".to_owned(), initial_agents.clone())
        .await
        .unwrap();
    let cook_before = local_db
        .read_handle()
        .get_provider_connection(cook_maple_id.clone())
        .await
        .unwrap()
        .expect("seeded kitchen-maple");

    let bad_disconnect = Command::new(bin)
        .args([
            "provider",
            "disconnect",
            "maple",
            "--use",
            "coding",
            "--force",
            "--server-url",
            &local_url,
        ])
        .stdin(Stdio::null())
        .env_remove("ORDER_UP_API_TOKEN")
        .env_remove("ORDER_UP_API_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(
        !bad_disconnect.status.success(),
        "disconnect maple --use coding must fail instead of rewriting to kitchen-maple"
    );
    let cook_after = local_db
        .read_handle()
        .get_provider_connection(cook_maple_id)
        .await
        .unwrap()
        .expect("kitchen-maple still present");
    assert_eq!(
        cook_after, cook_before,
        "disconnect maple --use coding must leave kitchen-maple connection untouched"
    );
    let agents_after = local_db
        .read_handle()
        .setting_json("agents")
        .await
        .unwrap()
        .expect("settings.agents present");
    assert_eq!(
        agents_after, initial_agents,
        "disconnect maple --use coding must leave settings.agents untouched"
    );

    // 3e. When server-side `maple logout` fails (hermetic OfflineCommandRunner)
    // and the CLI fallback `--maple-bin` succeeds, JSON output MUST reflect
    // `local_credentials_removed = true` and updated post-logout disclosure.
    let stub_dir = TempDir::new().unwrap();
    let stub_log = stub_dir.path().join("maple-args.log");
    let stub_maple = stub_dir.path().join("fake-maple");
    std::fs::write(
        &stub_maple,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
            stub_log.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(&stub_maple).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&stub_maple, perms).unwrap();
    }
    let fallback_disc = Command::new(bin)
        .args([
            "provider",
            "disconnect",
            "maple",
            "--json",
            "--maple-bin",
            stub_maple.to_str().unwrap(),
            "--server-url",
            &local_url,
        ])
        .stdin(Stdio::null())
        .env_remove("ORDER_UP_API_TOKEN")
        .env_remove("ORDER_UP_API_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(
        fallback_disc.status.success(),
        "fallback disconnect maple failed: {}",
        String::from_utf8_lossy(&fallback_disc.stderr)
    );
    let fallback_json: Value = serde_json::from_slice(&fallback_disc.stdout).unwrap();
    assert_eq!(
        fallback_json["effect"]["local_credentials_removed"], true,
        "successful CLI maple logout fallback must update local_credentials_removed: {fallback_json}"
    );
    let disclosure = fallback_json["effect"]["disclosure"].as_str().unwrap();
    assert!(
        disclosure.contains("Removed local operator session via `maple logout`"),
        "disclosure must reflect completed CLI fallback logout: {disclosure}"
    );
    assert!(
        !disclosure.contains("run the native client logout locally"),
        "disclosure must not ask for manual logout after CLI fallback succeeded: {disclosure}"
    );
    assert_eq!(std::fs::read_to_string(&stub_log).unwrap().trim(), "logout");

    // 3g. Ordinary API-key onboarding checks `credential_writer_available` BEFORE
    // prompting for secrets or starting an onboarding session on hosts without a
    // configured credential writer (both isolated cook and operator API-key flows).
    let no_writer_cook = Command::new(bin)
        .args([
            "provider",
            "connect",
            "kitchen-maple",
            "--use",
            "coding",
            "--server-url",
            &local_url,
        ])
        .stdin(Stdio::null())
        .env_remove("ORDER_UP_API_TOKEN")
        .env_remove("ORDER_UP_API_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(!no_writer_cook.status.success());
    let cook_stderr = String::from_utf8_lossy(&no_writer_cook.stderr);
    assert!(
        cook_stderr.contains("order-up-cook-login maple")
            && cook_stderr.contains("order-up provider verify kitchen-maple"),
        "expected local cook workflow guidance without secret prompt: {cook_stderr}"
    );
    assert!(!cook_stderr.contains("Enter credential"));

    let no_writer_op = Command::new(bin)
        .args([
            "provider",
            "connect",
            "openrouter",
            "--use",
            "usage",
            "--server-url",
            &local_url,
        ])
        .stdin(Stdio::null())
        .env_remove("ORDER_UP_API_TOKEN")
        .env_remove("ORDER_UP_API_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(!no_writer_op.status.success());
    let op_stderr = String::from_utf8_lossy(&no_writer_op.stderr);
    assert!(
        op_stderr.contains("order-up provider verify openrouter"),
        "expected operator local workflow guidance without secret prompt: {op_stderr}"
    );
    assert!(!op_stderr.contains("Enter credential"));

    cancel_local.cancel();

    // 4. Remote (Ghost Kitchen) mode refuses local cook connect via CLI.
    let (_tmp_remote, remote_url, _remote_db, cancel_remote) =
        spawn_loopback_server("remote").await;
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
