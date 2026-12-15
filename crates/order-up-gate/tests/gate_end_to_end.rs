use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use serde_json::Value;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, Executor};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_order-up-gate")
}

fn make_executable(path: &Path, content: &str) {
    std::fs::write(path, content).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

async fn create_hold_db(state_dir: &Path, hold_json: &str) {
    std::fs::create_dir_all(state_dir).unwrap();
    let db = state_dir.join("runs.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        .await
        .unwrap();
    sqlx::query("INSERT INTO settings (key, value) VALUES ('execution_hold', ?)")
        .bind(hold_json)
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
}

#[test]
fn builder_slot_cli_enforces_released_reserved_and_fail_closed() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    let state = home.join("state");

    // 1. Missing config -> fail closed (exit 75).
    let missing = Command::new(bin())
        .arg("builder-slot")
        .env("HOME", home)
        .env_remove("ORDER_UP_CONFIG")
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(75));

    // 2. Legacy config path fallback -> released (exit 0).
    rt.block_on(create_hold_db(&state, r#"{"enabled":false}"#));
    let legacy_cfg = home.join(".config/paseo-lific-factory/config.json");
    std::fs::create_dir_all(legacy_cfg.parent().unwrap()).unwrap();
    std::fs::write(
        &legacy_cfg,
        serde_json::json!({ "state": state.to_string_lossy() }).to_string(),
    )
    .unwrap();

    let released = Command::new(bin())
        .arg("builder-slot")
        .env("HOME", home)
        .env_remove("ORDER_UP_CONFIG")
        .output()
        .unwrap();
    assert_eq!(released.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&released.stdout).contains("Reservation released"));

    // 3. ORDER_UP_CONFIG override pointing to reserved DB -> exit 75 with RESERVED message.
    let state2 = home.join("state2");
    rt.block_on(create_hold_db(
        &state2,
        r#"{"enabled":true,"reason":"Mutation run owns builder"}"#,
    ));
    let custom_cfg = home.join("custom.json");
    std::fs::write(
        &custom_cfg,
        serde_json::json!({ "state": state2.to_string_lossy() }).to_string(),
    )
    .unwrap();
    let reserved = Command::new(bin())
        .arg("builder-slot")
        .env("HOME", home)
        .env("ORDER_UP_CONFIG", &custom_cfg)
        .output()
        .unwrap();
    assert_eq!(reserved.status.code(), Some(75));
    assert!(
        String::from_utf8_lossy(&reserved.stdout).contains("RESERVED: Mutation run owns builder")
    );
}

#[test]
fn gate_cleanup_probe_and_validation() {
    let mut child = Command::new(bin())
        .args(["gate-cleanup", "root"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(br#"{"probe":"gate-cleanup"}"#)
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    let body: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["cleanup"], 1);

    let bad = Command::new(bin())
        .args(["gate-cleanup", "root", "--unit", "not-a-gate.service"])
        .output()
        .unwrap();
    assert_ne!(bad.status.code(), Some(0));
}

#[test]
fn validate_policy_cli_accepts_valid_and_rejects_broken() {
    let tmp = tempfile::tempdir().unwrap();
    let good = tmp.path().join("good.toml");
    std::fs::write(
        &good,
        r#"
default_class = "normal"
[classes.release]
priority = 100
bumps = ["campaign"]
units = ["demo-production-build@*.service"]
[classes.normal]
priority = 50
[classes.campaign]
priority = 50
bumpable = true
[[match]]
unit = "demo-production-build@*.service"
class = "release"
"#,
    )
    .unwrap();
    let ok = Command::new(bin())
        .arg("validate-policy")
        .env("ORDER_UP_GATE_POLICY", &good)
        .output()
        .unwrap();
    assert_eq!(
        ok.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&ok.stderr)
    );

    let bad = tmp.path().join("bad.toml");
    std::fs::write(&bad, "[classes.normal]\npriority = 'high'\n").unwrap();
    let fail = Command::new(bin())
        .args(["validate-policy", bad.to_str().unwrap()])
        .output()
        .unwrap();
    assert_ne!(fail.status.code(), Some(0));

    let good_timeouts = tmp.path().join("good-timeouts.toml");
    std::fs::write(
        &good_timeouts,
        r#"
default_class = "normal"
[timeouts]
ordinary_seconds = 1800
background_seconds = 1800
exclusive_seconds = 5400
hung_test_seconds = 300
[classes.normal]
priority = 50
[classes.release]
priority = 100
max_runtime_seconds = 1800
units = ["demo-mainline-build.service"]
"#,
    )
    .unwrap();
    let ok_t = Command::new(bin())
        .args(["validate-policy", good_timeouts.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(
        ok_t.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&ok_t.stderr)
    );

    let bad_timeouts = tmp.path().join("bad-timeouts.toml");
    std::fs::write(
        &bad_timeouts,
        "[timeouts]\nunknown_key = 60\n[classes.normal]\npriority = 50\n",
    )
    .unwrap();
    let fail_t = Command::new(bin())
        .args(["validate-policy", bad_timeouts.to_str().unwrap()])
        .output()
        .unwrap();
    assert_ne!(fail_t.status.code(), Some(0));
}

#[test]
fn gate_queue_cli_reports_empty_and_active_queue() {
    let tmp = tempfile::tempdir().unwrap();
    let out = Command::new(bin())
        .args(["gate", "--queue"])
        .env("HOME", tmp.path())
        .env("ORDER_UP_GATE_POLICY", tmp.path().join("missing.toml"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("running: none"));
    assert!(stdout.contains("waiting: none"));
}

#[test]
fn job_run_wait_and_paseo_handoff_round_trip() {
    let tmp = tempfile::tempdir().unwrap();
    let state_home = tmp.path().join("state");
    let paseo_home = tmp.path().join("paseo-home");
    let capture_args = tmp.path().join("paseo-args.txt");
    let capture_pw = tmp.path().join("paseo-pw.txt");

    let fake_paseo = tmp.path().join("fake-paseo");
    make_executable(
        &fake_paseo,
        &format!(
            "#!/bin/sh\n\
             printf '%s' \"${{PASEO_PASSWORD:-UNSET}}\" > {}\n\
             if [ \"$1\" = \"agent\" ] && [ \"$2\" = \"logs\" ]; then\n\
               printf 'User: fix the bug\\nAssistant: %s\\n' \"$(printf 'detail %.0s' $(seq 1 300))\"\n\
               exit 0\n\
             fi\n\
             printf '%s\\n' \"$@\" > {}\n",
            capture_pw.display(),
            capture_args.display()
        ),
    );

    // 1. job-run records failure exit code 75, writes JSON, calls fake paseo without PASEO_PASSWORD.
    let run_out = Command::new(bin())
        .args(["job-run", "check-fail", "--", "sh", "-c", "exit 75"])
        .env("XDG_STATE_HOME", &state_home)
        .env("PASEO_HOME", &paseo_home)
        .env("LAB_JOB_PASEO_BIN", &fake_paseo)
        .env("LAB_JOB_NOTIFY_AGENT", "agent-1234")
        .env("PASEO_PASSWORD", "top-secret")
        .output()
        .unwrap();
    assert_eq!(run_out.status.code(), Some(75));
    assert!(
        String::from_utf8_lossy(&run_out.stdout)
            .contains("=== lab-job-done unit=lab-job-check-fail exit=75 ===")
    );
    assert_eq!(std::fs::read_to_string(&capture_pw).unwrap(), "UNSET");
    let recorded_args = std::fs::read_to_string(&capture_args).unwrap();
    assert!(recorded_args.contains("agent-1234"));
    assert!(recorded_args.contains("--behavior\nqueue"));
    assert!(recorded_args.contains("[lab-job] lab-job-check-fail finished (exit=75)"));

    let state_json: Value = serde_json::from_str(
        &std::fs::read_to_string(state_home.join("lab-job/check-fail.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(state_json["unit"], "lab-job-check-fail");
    assert_eq!(state_json["state"], "failed");
    assert_eq!(state_json["exit_code"], 75);
    assert_eq!(state_json["notify_agent"], "agent-1234");

    // 2. job-wait polls while state is "running" and returns recorded exit code on completion.
    let wait_file = state_home.join("lab-job/build1.json");
    std::fs::write(&wait_file, r#"{"unit":"lab-job-build1","state":"running"}"#).unwrap();
    let fake_bin = tmp.path().join("bin");
    std::fs::create_dir_all(&fake_bin).unwrap();
    make_executable(&fake_bin.join("systemctl"), "#!/bin/sh\necho active\n");
    let orig_path = std::env::var("PATH").unwrap_or_default();
    let wait_path = format!("{}:{orig_path}", fake_bin.display());

    let wait_file_bg = wait_file.clone();
    let writer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(150));
        std::fs::write(
            &wait_file_bg,
            r#"{"unit":"lab-job-build1","state":"succeeded","exit_code":0}"#,
        )
        .unwrap();
    });
    let wait_out = Command::new(bin())
        .args([
            "job-wait",
            "lab-job-build1",
            "--interval",
            "0.05",
            "--timeout",
            "5",
        ])
        .env("XDG_STATE_HOME", &state_home)
        .env("PATH", &wait_path)
        .output()
        .unwrap();
    writer.join().unwrap();
    assert_eq!(wait_out.status.code(), Some(0));
    let waited: Value = serde_json::from_slice(&wait_out.stdout).unwrap();
    assert_eq!(waited["exit_code"], 0);

    // 3. paseo-handoff builds bounded markdown with recent lab-jobs.
    let handoff = Command::new(bin())
        .args([
            "paseo-handoff",
            "abc12345",
            "--cwd",
            tmp.path().to_str().unwrap(),
            "--max-chars",
            "900",
        ])
        .env("XDG_STATE_HOME", &state_home)
        .env("LAB_JOB_PASEO_BIN", &fake_paseo)
        .env("PASEO_PASSWORD", "top-secret")
        .output()
        .unwrap();
    assert_eq!(
        handoff.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&handoff.stderr)
    );
    let brief = String::from_utf8_lossy(&handoff.stdout);
    assert!(brief.contains("# Handoff from Paseo agent abc12345"));
    assert!(brief.contains("lab-job-build1: succeeded exit=0"));
    assert!(brief.chars().count() <= 950);
    assert_eq!(std::fs::read_to_string(&capture_pw).unwrap(), "UNSET");
    let _ = PathBuf::from(&state_home);
}
