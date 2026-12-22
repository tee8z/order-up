//! End-to-end single-binary CLI integration tests for `order-up check` (`LAB-379`).

use std::io::Write;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

fn order_up_bin() -> &'static str {
    env!("CARGO_BIN_EXE_order-up")
}

#[test]
fn check_cli_detect_and_polyglot_parse_round_trip() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"demo\"\n",
    )
    .expect("write Cargo.toml");

    // 1. Ecosystem detection.
    let detect = Command::new(order_up_bin())
        .args([
            "check",
            "detect",
            "--repo-root",
            dir.path().to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run detect");
    assert!(
        detect.status.success(),
        "detect failed: {}",
        String::from_utf8_lossy(&detect.stderr)
    );
    let detect_json: Value = serde_json::from_slice(&detect.stdout).expect("detect JSON");
    assert_eq!(detect_json["ecosystems"], json!(["rust"]));

    // 2. Parse Cargo JSON via stdin, prioritizing `--edited-file`, deduplicating spans,
    //    and verifying exact CLI stdout byte budget (including trailing `\n`).
    let cargo_ndjson = [
        json!({
            "reason": "compiler-message",
            "message": {
                "level": "error",
                "message": "downstream broken callsite",
                "code": { "code": "E0061" },
                "spans": [{ "file_name": "src/other.rs", "line_start": 40, "column_start": 2, "is_primary": true }]
            }
        })
        .to_string(),
        json!({
            "reason": "compiler-message",
            "message": {
                "level": "error",
                "message": "mismatched types",
                "code": { "code": "E0308" },
                "spans": [{ "file_name": "src/edited.rs", "line_start": 12, "column_start": 7, "is_primary": true }],
                "children": [{
                    "level": "help",
                    "message": "convert to String",
                    "spans": [{ "suggested_replacement": "x.to_owned()" }]
                }]
            }
        })
        .to_string(),
        json!({
            "reason": "compiler-message",
            "message": {
                "level": "error",
                "message": "mismatched types",
                "code": { "code": "E0308" },
                "spans": [{ "file_name": "src/edited.rs", "line_start": 12, "column_start": 7, "is_primary": true }]
            }
        })
        .to_string(),
    ]
    .join("\n");

    let mut child = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "cargo",
            "--edited-file",
            "src/edited.rs",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn parse cargo");
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(cargo_ndjson.as_bytes())
        .expect("write stdin");
    let cargo_out = child.wait_with_output().expect("wait parse cargo");
    assert!(
        cargo_out.status.success(),
        "parse cargo failed: {}",
        String::from_utf8_lossy(&cargo_out.stderr)
    );
    let exact_len = cargo_out.stdout.len();
    let cargo_report: Value = serde_json::from_slice(&cargo_out.stdout).expect("parse JSON");
    assert_eq!(cargo_report["passed"], false);
    assert_eq!(cargo_report["diagnostics"].as_array().unwrap().len(), 2);
    assert_eq!(cargo_report["diagnostics"][0]["file"], "src/edited.rs");
    assert_eq!(cargo_report["diagnostics"][0]["in_edited_files"], true);
    assert_eq!(
        cargo_report["diagnostics"][0]["suggested_fix"],
        "convert to String: `x.to_owned()`"
    );

    // Exact-fit `--max-bytes` check: CLI stdout length (including trailing newline) MUST be <= exact_len.
    let mut exact_child = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "cargo",
            "--edited-file",
            "src/edited.rs",
            "--max-bytes",
            &exact_len.to_string(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn exact-fit parse");
    exact_child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(cargo_ndjson.as_bytes())
        .expect("write stdin");
    let exact_out = exact_child.wait_with_output().expect("wait exact-fit");
    assert!(exact_out.status.success());
    assert!(
        exact_out.stdout.len() <= exact_len,
        "CLI stdout {} exceeded exact-fit budget {exact_len}",
        exact_out.stdout.len()
    );
    let exact_json: Value = serde_json::from_slice(&exact_out.stdout).expect("valid JSON");
    assert_eq!(exact_json["diagnostics"].as_array().unwrap().len(), 2);

    // 3. Parse TypeScript `tsc` (including parenthesized route path AND fileless error!).
    let tsc_path = dir.path().join("tsc.log");
    std::fs::write(
        &tsc_path,
        "app/(group)/page.ts(15,3): error TS2322: Type 'number' is not assignable to type 'string'.\nerror TS18003: No inputs were found.\n",
    )
    .expect("write tsc");
    let tsc_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "tsc",
            "--input",
            tsc_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse tsc");
    assert!(tsc_out.status.success());
    let tsc_json: Value = serde_json::from_slice(&tsc_out.stdout).expect("tsc JSON");
    assert_eq!(tsc_json["passed"], false);
    assert_eq!(tsc_json["diagnostics"].as_array().unwrap().len(), 2);
    assert!(tsc_json["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .any(|d| d["file"] == "app/(group)/page.ts" && d["code"] == "TS2322"));
    assert!(tsc_json["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .any(|d| d["file"] == "<tsconfig>" && d["code"] == "TS18003"));

    // 4. Parse Go `go test -json` from file.
    let go_test_path = dir.path().join("go-test.json");
    std::fs::write(
        &go_test_path,
        [
            json!({"Action":"output","Package":"example.com/app","Test":"TestSync","Output":"sync_test.go:19: timeout waiting for peer\n"}).to_string(),
            json!({"Action":"fail","Package":"example.com/app","Test":"TestSync"}).to_string(),
        ]
        .join("\n"),
    )
    .expect("write go test json");
    let go_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "go-test",
            "--input",
            go_test_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse go-test");
    assert!(go_out.status.success());
    let go_report: Value = serde_json::from_slice(&go_out.stdout).expect("go JSON");
    assert_eq!(go_report["ecosystem"], "go");
    assert_eq!(go_report["test_failures"][0]["test"], "TestSync");
    assert_eq!(go_report["test_failures"][0]["line"], 19);

    // 5. Explicitly failed Vitest suites with empty `assertionResults` and absent/blank `message`
    // must report `passed: false` with fallback `<suite>` failures.
    let vitest_path = dir.path().join("vitest-failed-suite.json");
    std::fs::write(
        &vitest_path,
        json!({
            "testResults": [
                {
                    "name": "/repo/src/broken_import.test.ts",
                    "status": "failed",
                    "assertionResults": []
                },
                {
                    "name": "/repo/src/blank_msg.test.ts",
                    "status": "failed",
                    "message": "   \n\t  ",
                    "assertionResults": []
                }
            ]
        })
        .to_string(),
    )
    .expect("write vitest json");
    let vitest_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "vitest",
            "--repo-root",
            "/repo",
            "--input",
            vitest_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse vitest");
    assert!(vitest_out.status.success());
    let vitest_report: Value = serde_json::from_slice(&vitest_out.stdout).expect("vitest JSON");
    assert_eq!(vitest_report["passed"], false);
    assert_eq!(vitest_report["test_failures"].as_array().unwrap().len(), 2);
    assert_eq!(vitest_report["test_failures"][0]["test"], "<suite>");
    assert_eq!(
        vitest_report["test_failures"][0]["message"],
        "test suite failed"
    );
    assert_eq!(vitest_report["test_failures"][1]["test"], "<suite>");
    assert_eq!(
        vitest_report["test_failures"][1]["message"],
        "test suite failed"
    );

    // 6. Pyright JSON parsing distinguishes a valid empty array from malformed JSON,
    // missing `generalDiagnostics`, and input truncated at the 16 MiB byte cap.
    let py_ok_path = dir.path().join("pyright-ok.json");
    std::fs::write(&py_ok_path, r#"{"generalDiagnostics":[]}"#).expect("write valid pyright");
    let py_ok_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "pyright",
            "--input",
            py_ok_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse valid pyright");
    assert!(py_ok_out.status.success());
    let py_ok_json: Value = serde_json::from_slice(&py_ok_out.stdout).expect("py ok JSON");
    assert_eq!(py_ok_json["passed"], true);
    assert!(py_ok_json["diagnostics"].as_array().unwrap().is_empty());

    let py_bad_path = dir.path().join("pyright-malformed.json");
    std::fs::write(&py_bad_path, r#"{"generalDiagnostics": [{"file": "a.py""#)
        .expect("write malformed pyright");
    let py_bad_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "pyright",
            "--input",
            py_bad_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse malformed pyright");
    assert!(py_bad_out.status.success());
    let py_bad_json: Value = serde_json::from_slice(&py_bad_out.stdout).expect("py bad JSON");
    assert_eq!(py_bad_json["passed"], false);
    assert_eq!(py_bad_json["diagnostics"][0]["code"], "parse-error");

    let py_missing_path = dir.path().join("pyright-missing-array.json");
    std::fs::write(&py_missing_path, r#"{"version":"1.1.0","summary":{}}"#)
        .expect("write missing-array pyright");
    let py_missing_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "pyright",
            "--input",
            py_missing_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse missing-array pyright");
    assert!(py_missing_out.status.success());
    let py_missing_json: Value =
        serde_json::from_slice(&py_missing_out.stdout).expect("py missing JSON");
    assert_eq!(py_missing_json["passed"], false);
    assert_eq!(py_missing_json["diagnostics"][0]["code"], "parse-error");

    // Input truncated at the 16 MiB byte cap must fail closed (`passed: false`).
    let py_trunc_path = dir.path().join("pyright-truncated.json");
    let mut huge = String::from(r#"{"generalDiagnostics":[],"pad":""#);
    huge.push_str(&"a".repeat(16 * 1024 * 1024 + 128));
    huge.push_str("\"}");
    std::fs::write(&py_trunc_path, &huge).expect("write oversized pyright");
    let py_trunc_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "pyright",
            "--input",
            py_trunc_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse truncated pyright");
    assert!(py_trunc_out.status.success());
    let py_trunc_json: Value = serde_json::from_slice(&py_trunc_out.stdout).expect("py trunc JSON");
    assert_eq!(py_trunc_json["passed"], false);
    assert_eq!(py_trunc_json["raw_output_bytes_truncated"], true);

    // 7. Vitest JSON parsing distinguishes valid empty `testResults` from malformed JSON,
    // missing `testResults`, and 16 MiB byte-cap truncation.
    let v_ok_path = dir.path().join("vitest-ok.json");
    std::fs::write(&v_ok_path, r#"{"testResults":[]}"#).expect("write valid vitest");
    let v_ok_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "vitest",
            "--input",
            v_ok_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse valid vitest");
    assert!(v_ok_out.status.success());
    let v_ok_json: Value = serde_json::from_slice(&v_ok_out.stdout).expect("vitest ok JSON");
    assert_eq!(v_ok_json["passed"], true);
    assert!(v_ok_json["test_failures"].as_array().unwrap().is_empty());

    let v_run_fail_path = dir.path().join("vitest-run-fail.json");
    std::fs::write(&v_run_fail_path, r#"{"success":false,"testResults":[]}"#)
        .expect("write success=false vitest");
    let v_run_fail_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "vitest",
            "--input",
            v_run_fail_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse success=false vitest");
    assert!(v_run_fail_out.status.success());
    let v_run_fail_json: Value =
        serde_json::from_slice(&v_run_fail_out.stdout).expect("vitest run-fail JSON");
    assert_eq!(v_run_fail_json["passed"], false);
    assert_eq!(v_run_fail_json["test_failures"][0]["test"], "<run>");

    let v_bad_path = dir.path().join("vitest-malformed.json");
    std::fs::write(&v_bad_path, r#"{"testResults": [{"name": "a.test.ts""#)
        .expect("write malformed vitest");
    let v_bad_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "vitest",
            "--input",
            v_bad_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse malformed vitest");
    assert!(v_bad_out.status.success());
    let v_bad_json: Value = serde_json::from_slice(&v_bad_out.stdout).expect("vitest bad JSON");
    assert_eq!(v_bad_json["passed"], false);
    assert_eq!(v_bad_json["test_failures"][0]["test"], "<parse-error>");

    let v_missing_path = dir.path().join("vitest-missing.json");
    std::fs::write(&v_missing_path, r#"{"success":true}"#).expect("write missing vitest");
    let v_missing_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "vitest",
            "--input",
            v_missing_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse missing vitest");
    assert!(v_missing_out.status.success());
    let v_missing_json: Value =
        serde_json::from_slice(&v_missing_out.stdout).expect("vitest missing JSON");
    assert_eq!(v_missing_json["passed"], false);
    assert_eq!(v_missing_json["test_failures"][0]["test"], "<parse-error>");

    let v_trunc_path = dir.path().join("vitest-truncated.json");
    let mut v_huge = String::from(r#"{"testResults":[],"pad":""#);
    v_huge.push_str(&"b".repeat(16 * 1024 * 1024 + 128));
    v_huge.push_str("\"}");
    std::fs::write(&v_trunc_path, &v_huge).expect("write oversized vitest");
    let v_trunc_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "vitest",
            "--input",
            v_trunc_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse truncated vitest");
    assert!(v_trunc_out.status.success());
    let v_trunc_json: Value =
        serde_json::from_slice(&v_trunc_out.stdout).expect("vitest trunc JSON");
    assert_eq!(v_trunc_json["passed"], false);
    assert_eq!(v_trunc_json["raw_output_bytes_truncated"], true);

    // 8. Truncated text-format input (e.g. `tsc` whose only error sits past the 16 MiB cap)
    // must fail closed in both JSON and `--text` modes.
    let tsc_trunc_path = dir.path().join("tsc-truncated.log");
    let mut tsc_huge = " ".repeat(16 * 1024 * 1024 + 64);
    tsc_huge.push_str("\nsrc/late.ts(1,1): error TS2322: late error past cap.\n");
    std::fs::write(&tsc_trunc_path, &tsc_huge).expect("write oversized tsc");
    let tsc_trunc_json_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "tsc",
            "--input",
            tsc_trunc_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse truncated tsc json");
    assert!(tsc_trunc_json_out.status.success());
    let tsc_trunc_json: Value =
        serde_json::from_slice(&tsc_trunc_json_out.stdout).expect("tsc trunc JSON");
    assert_eq!(tsc_trunc_json["passed"], false);
    assert_eq!(tsc_trunc_json["raw_output_bytes_truncated"], true);
    assert_eq!(tsc_trunc_json["diagnostics"][0]["code"], "truncated-input");

    let tsc_trunc_text_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "tsc",
            "--text",
            "--input",
            tsc_trunc_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse truncated tsc text");
    assert!(tsc_trunc_text_out.status.success());
    let tsc_trunc_text = String::from_utf8(tsc_trunc_text_out.stdout).expect("utf8 text");
    assert!(
        tsc_trunc_text.contains("status=fail") && tsc_trunc_text.contains("truncated-input"),
        "expected status=fail + truncated-input in text output, got: {tsc_trunc_text}"
    );

    // 9. Pytest JSON report handles collection errors, nonzero exit codes, and valid empty runs.
    let pytest_collect_path = dir.path().join("pytest-collect-err.json");
    std::fs::write(
        &pytest_collect_path,
        json!({
            "exitcode": 2,
            "tests": [],
            "collectors": [{
                "nodeid": "tests/test_broken_import.py",
                "outcome": "failed",
                "longrepr": "ImportError: cannot import name 'MissingSymbol'"
            }]
        })
        .to_string(),
    )
    .expect("write pytest collect error");
    let pytest_collect_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "pytest",
            "--input",
            pytest_collect_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse pytest collect error");
    assert!(pytest_collect_out.status.success());
    let pytest_collect_json: Value =
        serde_json::from_slice(&pytest_collect_out.stdout).expect("pytest collect JSON");
    assert_eq!(pytest_collect_json["passed"], false);
    assert_eq!(pytest_collect_json["test_failures"][0]["test"], "<collect>");
    assert_eq!(
        pytest_collect_json["test_failures"][0]["suite"],
        "tests/test_broken_import.py"
    );

    let pytest_exit_path = dir.path().join("pytest-nonzero-exit.json");
    std::fs::write(&pytest_exit_path, r#"{"exitcode":2,"tests":[]}"#)
        .expect("write pytest nonzero exit");
    let pytest_exit_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "pytest",
            "--input",
            pytest_exit_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse pytest nonzero exit");
    assert!(pytest_exit_out.status.success());
    let pytest_exit_json: Value =
        serde_json::from_slice(&pytest_exit_out.stdout).expect("pytest exit JSON");
    assert_eq!(pytest_exit_json["passed"], false);
    assert_eq!(pytest_exit_json["test_failures"][0]["test"], "<run>");

    let pytest_ok_path = dir.path().join("pytest-ok-empty.json");
    std::fs::write(&pytest_ok_path, r#"{"exitcode":0,"tests":[]}"#).expect("write pytest ok empty");
    let pytest_ok_out = Command::new(order_up_bin())
        .args([
            "check",
            "parse",
            "--format",
            "pytest",
            "--input",
            pytest_ok_path.to_str().unwrap(),
        ])
        .output()
        .expect("run parse pytest ok empty");
    assert!(pytest_ok_out.status.success());
    let pytest_ok_json: Value =
        serde_json::from_slice(&pytest_ok_out.stdout).expect("pytest ok JSON");
    assert_eq!(pytest_ok_json["passed"], true);
    assert!(pytest_ok_json["test_failures"]
        .as_array()
        .unwrap()
        .is_empty());

    // 10. Reject invalid `--max-bytes` and unknown flags cleanly.
    let bad = Command::new(order_up_bin())
        .args(["check", "parse", "--format", "cargo", "--max-bytes", "10"])
        .output()
        .expect("run bad max-bytes");
    assert!(!bad.status.success());
}

#[cfg(unix)]
#[test]
fn check_cli_parse_rejects_fifo_device_and_directory_promptly_under_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fifo = dir.path().join("no_writer.pipe");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &fifo,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )
    .expect("create fifo");
    let subdir = dir.path().join("a_dir");
    std::fs::create_dir(&subdir).expect("create dir");

    for (label, target) in [
        ("fifo", fifo.as_path()),
        ("device", std::path::Path::new("/dev/null")),
        ("directory", subdir.as_path()),
    ] {
        let mut child = Command::new(order_up_bin())
            .args([
                "check",
                "parse",
                "--format",
                "cargo",
                "--input",
                target.to_str().unwrap(),
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn parse special file");

        let start = Instant::now();
        let deadline = Duration::from_secs(3);
        let status = loop {
            if let Some(st) = child.try_wait().expect("try_wait") {
                break st;
            }
            if start.elapsed() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{label} input hung past {deadline:?} deadline");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(
            !status.success(),
            "{label} input should have been rejected as non-regular file"
        );
    }
}
