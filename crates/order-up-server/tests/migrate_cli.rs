use std::process::Command;

use tempfile::TempDir;

#[test]
fn order_up_and_order_up_server_migrate_clis_work_offline() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("cli.sqlite3");

    // `order-up migrate up --database PATH --create`
    let up = Command::new(env!("CARGO_BIN_EXE_order-up"))
        .args(["migrate", "up", "--database"])
        .arg(&db_path)
        .arg("--create")
        .output()
        .expect("run order-up migrate up");
    assert!(
        up.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&up.stderr)
    );
    let up_json: serde_json::Value = serde_json::from_slice(&up.stdout).expect("valid json");
    assert_eq!(up_json["applied"].as_array().unwrap().len(), 22);

    // `order-up-server migrate status --database PATH` works without server config or HOME.
    let status = Command::new(env!("CARGO_BIN_EXE_order-up-server"))
        .env_remove("HOME")
        .args(["migrate", "status", "--database"])
        .arg(&db_path)
        .output()
        .expect("run order-up-server migrate status");
    assert!(
        status.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status_json: serde_json::Value =
        serde_json::from_slice(&status.stdout).expect("valid json");
    assert_eq!(status_json["needs_baseline_adoption"], false);
    assert_eq!(status_json["applied"].as_array().unwrap().len(), 22);

    // Invalid action exits with code 2.
    let bad = Command::new(env!("CARGO_BIN_EXE_order-up"))
        .args(["migrate", "bogus", "--database"])
        .arg(&db_path)
        .output()
        .expect("run order-up migrate bogus");
    assert_eq!(bad.status.code(), Some(2));
}
