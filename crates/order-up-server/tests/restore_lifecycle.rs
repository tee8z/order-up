//! Real controller, migrations, lock and SIGTERM. Only copying the checkpointed
//! database from the backup is simulated.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use order_up_controller::ControllerLock;
use serde_json::{json, Value};
use sqlx::{sqlite::SqliteConnectOptions, Connection, SqliteConnection};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::time::timeout;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(20);
const MIGRATE_WAIT: Duration = Duration::from_secs(45);
const REAP_WAIT: Duration = Duration::from_secs(3);
const SERVER: &[&str] = &[
    "--listen",
    "127.0.0.1:0",
    "--controller",
    "--read-write",
    "--config",
    "config.json",
];
const INIT: &[&str] = &[
    "restore",
    "--config",
    "config.json",
    "--from",
    "file:///fixture",
];

fn tool(name: &str) -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join(name))
        .find(|file| file.is_absolute() && file.is_file())
        .unwrap_or_else(|| panic!("test requires {name}"))
}

fn configure(root: &Path, state: &Path) {
    let config = json!({
        "runtime": "remote",
        "owner": "synthetic",
        "state": state,
        "github_write_enabled": false,
        "nightly_interval_secs": 0,
        "remote_paseo_cwd": root,
    });
    fs::write(root.join("config.json"), config.to_string()).unwrap();
}

fn server(root: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_order-up-server"));
    cmd.current_dir(root)
        .env_clear()
        .env("HOME", root)
        .env("TMPDIR", root)
        .env("PASEO_HOME", root.join("paseo"))
        .env("PATH", root.join("bin"))
        .env("TOKIO_WORKER_THREADS", "2")
        .env("COPY_PROGRAM", tool("cp"))
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .args(args);
    cmd
}

async fn checked_exit(
    phase: &'static str,
    mut cmd: Command,
    limit: Duration,
    code: i32,
) -> Vec<u8> {
    // Never print arguments or child output. Both can contain the fixture token.
    let mut child = cmd
        .stdout(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("{phase}: spawn failed ({:?})", e.kind()));
    let mut stderr = child.stderr.take().expect("piped stderr");
    let mut bytes = Vec::new();
    let result = timeout(limit, async {
        tokio::try_join!(child.wait(), stderr.read_to_end(&mut bytes))
    })
    .await;
    let status = match result {
        Ok(Ok((status, _))) => status,
        failure => {
            let reason = if failure.is_ok() {
                "wait or stderr read failed"
            } else if child.id().is_none() {
                "stderr deadline after exit"
            } else {
                "exit deadline exceeded"
            };
            // Retain the child across cancellation. Tokio kill also waits for exit.
            let cleanup = match timeout(REAP_WAIT, child.kill()).await {
                Ok(Ok(())) => "reaped",
                Ok(Err(_)) => "kill or reap failed",
                Err(_) => "reap timed out",
            };
            panic!("{phase}: {reason} (limit {limit:?}, child {cleanup})");
        }
    };
    assert_eq!(status.code(), Some(code), "{phase}: unexpected exit");
    bytes
}

async fn migrate(root: &Path, state: &Path, phase: &'static str) {
    // Limit concurrent cold schema creation in this test binary. Each case still
    // creates its own real database. Release the guard before any server boot.
    static MIGRATION: Mutex<()> = Mutex::const_new(());
    let _guard = timeout(MIGRATE_WAIT + REAP_WAIT, MIGRATION.lock())
        .await
        .unwrap_or_else(|_| panic!("{phase}: migration slot timed out"));
    let mut cmd = server(root, &["migrate", "up", "--database"]);
    cmd.arg(state.join("runs.sqlite3")).arg("--create");
    checked_exit(phase, cmd, MIGRATE_WAIT, 0).await;
}

async fn run(phase: &'static str, cmd: Command, code: i32, message: &str) {
    let stderr = checked_exit(phase, cmd, WAIT, code).await;
    assert!(
        String::from_utf8_lossy(&stderr).contains(message),
        "{phase}: expected diagnostic missing"
    );
}

async fn get(port: u16, path: &str) -> Value {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
        .get(format!("http://127.0.0.1:{port}/{path}"))
        .header("X-Order-Up-Local", "1")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn start(root: &Path) -> (Child, Uuid) {
    let (child, port) = listen(server(root, SERVER)).await;
    let kitchen = get(port, "api/v1/kitchen").await;
    let id = Uuid::parse_str(kitchen["kitchen_id"].as_str().unwrap()).unwrap();
    assert_eq!(id.get_version_num(), 4);
    (child, id)
}

async fn listen(mut cmd: Command) -> (Child, u16) {
    let mut child = cmd.spawn().unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let port = timeout(WAIT, async {
        let mut log = String::new();
        loop {
            let n = stderr.read_line(&mut log).await.unwrap();
            assert_ne!(n, 0, "server exited before listening: {log}");
            if let Some((_, bound)) =
                log.split_once("serving controller+read-write http://127.0.0.1:")
            {
                return bound.split_once('/').unwrap().0.parse::<u16>().unwrap();
            }
        }
    })
    .await
    .expect("server did not bind loopback");
    child.stderr = Some(stderr.into_inner());
    let ready = get(port, "ready").await;
    assert_eq!(ready["ready"], true);
    assert_eq!(ready["mode"], "controller");
    (child, port)
}

async fn terminate(child: Child, state: &Path) {
    // The Nix development shell supplies a shell builtin but may lack kill(1).
    let signal = Command::new(tool("sh"))
        .env_clear()
        .args(["-c", "kill -TERM \"$1\"", "sh"])
        .arg(child.id().unwrap().to_string())
        .status()
        .await
        .unwrap();
    assert!(signal.success());
    let output = timeout(WAIT, child.wait_with_output())
        .await
        .expect("controller failed to drain")
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(ControllerLock::acquire(state).is_ok(), "lock not released");
}

#[tokio::test]
async fn restore_survives_restart_and_refuses_a_changed_kitchen_on_every_boot() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let source = root.join("source");
    let target = root.join("target");
    fs::create_dir(&source).unwrap();
    fs::create_dir(root.join("bin")).unwrap();
    configure(root, &source);
    migrate(root, &source, "restore/migrate").await;

    let (first, kitchen) = start(root).await;
    run("lock/server", server(root, SERVER), 2, "controller lock").await;
    run("lock/restore", server(root, INIT), 2, "controller lock").await;
    terminate(first, &source).await;

    // Restore into a different volume with no local database or identity pin.
    configure(root, &target);
    let mock = root.join("bin/litestream");
    let script = format!(
        r#"#!{}
set -eu
[ "$#" = 5 ] && [ "$1" = restore ] && [ "$2" = -if-replica-exists ] &&
    [ "$3" = -o ] && [ "$5" = file:///fixture ] || exit 70
exec "$COPY_PROGRAM" "$HOME/source/runs.sqlite3" "$4"
"#,
        tool("sh").display()
    );
    fs::write(&mock, script).unwrap();
    fs::set_permissions(&mock, fs::Permissions::from_mode(0o700)).unwrap();
    let mut wrong_path = server(root, SERVER);
    wrong_path.args(["--restore-from", "file:///fixture", "--db", "other.db"]);
    run("restore/wrong-db", wrong_path, 2, "omit --db").await;
    assert!(!root.join("other.db").exists());
    run("restore/copy", server(root, INIT), 0, "").await;
    let pin = target.join("runs.sqlite3.kitchen-id");
    assert_eq!(
        fs::read_to_string(&pin).unwrap().trim(),
        kitchen.to_string()
    );
    let (second, restored) = start(root).await;
    assert_eq!(restored, kitchen);
    terminate(second, &target).await;

    // Replace only the DB identity with another valid UUID. The pin must
    // survive a failed startup so a pod restart cannot legitimize the change.
    let options = SqliteConnectOptions::new().filename(target.join("runs.sqlite3"));
    let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
    let changed = sqlx::query("UPDATE kitchen_identity SET kitchen_id = ? WHERE id = 1")
        .bind(Uuid::new_v4().to_string())
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    conn.close().await.unwrap();
    for _ in 0..2 {
        run("id/restore", server(root, INIT), 2, "kitchen identity").await;
        run("id/server", server(root, SERVER), 2, "kitchen identity").await;
        assert_eq!(
            fs::read_to_string(&pin).unwrap().trim(),
            kitchen.to_string()
        );
        assert!(ControllerLock::acquire(&target).is_ok());
    }
}

#[tokio::test]
async fn projected_api_token_is_required_and_read_once_per_boot() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let state = root.join("state");
    fs::create_dir(&state).unwrap();
    configure(root, &state);
    migrate(root, &state, "token/migrate").await;
    let path = root.join("projected");
    let first = "a".repeat(32);
    let next = "b".repeat(32);
    fs::write(&path, format!("{first}\n")).unwrap();
    std::os::unix::fs::symlink("projected", root.join("token")).unwrap();
    let boot = || {
        let mut cmd = server(root, SERVER);
        cmd.args(["--api-token-file", "token"]);
        cmd
    };
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    for expected in [&first, &next] {
        let (child, port) = listen(boot()).await;
        fs::write(&path, &next).unwrap();
        for supplied in [None, Some(&first), Some(&next)] {
            let mut request = client
                .post(format!("http://127.0.0.1:{port}/api/v1/rpc"))
                .header("X-Order-Up-Local", "1")
                .json(&json!({"action":"lific_status"}));
            if let Some(token) = supplied {
                request = request.header("X-Order-Up-Token", token);
            }
            let response = request.send().await.unwrap();
            // No relay is enrolled. An authenticated lookup reaches the controller
            // and fails there, while the write guard rejects all other callers.
            if supplied == Some(expected) {
                assert_eq!(response.status(), 400);
            } else {
                assert_eq!(response.status(), 403);
            }
        }
        terminate(child, &state).await;
    }
}

#[tokio::test]
async fn invalid_api_credentials_stop_startup_without_printing_contents() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let token = "test-secret-value".repeat(2);
    let path = root.join("token");
    for raw in [
        None,
        Some("".into()),
        Some("short".into()),
        Some(format!("{token} bad")),
        Some(format!("{token}\n{token}")),
        Some("x".repeat(4097)),
    ] {
        if let Some(raw) = raw {
            fs::write(&path, raw).unwrap();
        }
        let cmd = server(root, &["--api-token-file", "token"]);
        let stderr = checked_exit("token/invalid-file", cmd, WAIT, 2).await;
        let err = String::from_utf8_lossy(&stderr);
        assert!(err.contains("invalid or unreadable --api-token-file"));
        assert!(!err.contains(&token));
    }
    fs::write(path, &token).unwrap();
    for args in [
        ["--api-token", &token, "--api-token-file", "token"],
        ["--api-token-file", "token", "--api-token", &token],
        ["--api-token-file", "token", "--api-token-file", "token"],
    ] {
        run("token/flags", server(root, &args), 2, "only one API token").await;
    }
}
