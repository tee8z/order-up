use std::process::Command;

use serde_json::{json, Value};

fn trace() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_order-up"));
    cmd.arg("trace")
        .env_remove("ORDER_UP_TRACE_FILE")
        .env_remove("ORDER_UP_TRACE_SLOW_MS")
        .env_remove("ORDER_UP_TRACE_PLAIN_FIELDS");
    cmd
}

#[test]
fn trace_uses_the_host_command_and_environment_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("trace.jsonl");
    let other = dir.path().join("unrelated.jsonl");
    let help = trace()
        .env("ORDER_UP_TRACE_FILE", &file)
        .env("SPANSHOT_FILE", &other)
        .arg("--help")
        .output()
        .unwrap();
    assert!(help.status.success());
    let usage = String::from_utf8(help.stdout).unwrap();
    assert!(usage.contains("order-up trace show FILE"));
    assert!(usage.contains("order-up trace diff BEFORE AFTER"));
    assert!(file.is_file());
    assert!(!other.exists());

    let bad = trace()
        .env("ORDER_UP_TRACE_FILE", file)
        .env("ORDER_UP_TRACE_SLOW_MS", "invalid")
        .arg("--help")
        .output()
        .unwrap();
    assert!(bad.status.success());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("ORDER_UP_TRACE_SLOW_MS"));
}

#[test]
fn trace_reads_v1_relay_records_and_reports_a_resolved_error() {
    let dir = tempfile::tempdir().unwrap();
    let before = dir.path().join("before.jsonl");
    let after = dir.path().join("after.jsonl");
    let mut record = json!({"v":1, "root":{
        "name":"conn", "target":"buzz_relay", "dur_us":25,
        "marks":[{"level":"error", "at":"relay.rs:12", "target":"buzz_relay"}]
    }});
    std::fs::write(&before, record.to_string()).unwrap();
    let show = trace()
        .arg("show")
        .arg(&before)
        .args(["--errors", "--json"])
        .output()
        .unwrap();
    assert!(show.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&show.stdout).unwrap(),
        record
    );

    record["root"]["marks"] = json!([]);
    std::fs::write(&after, record.to_string()).unwrap();
    let diff = trace()
        .arg("diff")
        .arg(before)
        .arg(after)
        .arg("--json")
        .output()
        .unwrap();
    assert!(diff.status.success());
    let result: Value = serde_json::from_slice(&diff.stdout).unwrap();
    assert_eq!(
        result["changes"],
        json!([{
            "kind":"errors", "path":"conn", "before":1, "after":0,
            "new_sites":[], "gone_sites":["relay.rs:12"]
        }])
    );
}
