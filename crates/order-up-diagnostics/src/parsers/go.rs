//! Go parsers for `go vet -json`, `go build`, and `go test -json`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::Value;

use crate::model::{normalize_diag_path, CodeDiagnostic, Severity, Stage, TestFailure};
use crate::parsers::ParsedBucket;

const MAX_BUFFERED_LINES_PER_TEST: usize = 32;

/// Parse `go vet -json` (including `# package` header-prefixed JSON objects) as well as
/// standard `go build` / `go vet` compiler diagnostics (`pkg/file.go:18:9: message`)
/// into a bounded [`ParsedBucket`].
pub fn parse_go_vet_or_build_into(
    stdout: &str,
    stderr: &str,
    repo_root: Option<&Path>,
    stage: Stage,
    bucket: &mut ParsedBucket,
) {
    let mut parsed_any_json = false;
    for stream in [stdout, stderr] {
        if stream.is_empty() {
            continue;
        }
        parsed_any_json |= parse_go_vet_stream(stream, repo_root, stage, bucket);
    }

    if !parsed_any_json {
        for stream in [stdout, stderr] {
            for raw_line in stream.lines() {
                let trimmed = raw_line.trim();
                if trimmed.starts_with("vet:") {
                    bucket.push_diagnostic(CodeDiagnostic {
                        file: "<unknown>".to_owned(),
                        line: None,
                        col: None,
                        end_line: None,
                        end_col: None,
                        severity: Severity::Error,
                        code: Some("vet".to_owned()),
                        message: trimmed.to_owned(),
                        suggested_fix: None,
                        in_edited_files: false,
                        stage,
                    });
                }
            }
        }
    }
}

/// Scan a Go stream that may interleave `# package` headers, framed `go vet -json`
/// objects, and plain compiler error lines (`./pkg/file.go:18:9: undefined: X`).
fn parse_go_vet_stream(
    text: &str,
    repo_root: Option<&Path>,
    stage: Stage,
    bucket: &mut ParsedBucket,
) -> bool {
    let mut parsed_any_json = false;
    let bytes = text.as_bytes();
    let mut offset = 0usize;

    while offset < bytes.len() {
        // Skip leading whitespace/newlines.
        while offset < bytes.len() && bytes[offset].is_ascii_whitespace() {
            offset += 1;
        }
        if offset >= bytes.len() {
            break;
        }

        // If the current position begins a JSON object, deserialize it and advance by exact byte_offset.
        if bytes[offset] == b'{' {
            let slice = &text[offset..];
            let mut stream = serde_json::Deserializer::from_str(slice).into_iter::<Value>();
            if let Some(Ok(val)) = stream.next() {
                let consumed = stream.byte_offset();
                if consumed > 0 {
                    parsed_any_json |= ingest_go_vet_json_object(&val, repo_root, stage, bucket);
                    offset += consumed;
                    continue;
                }
            }
        }

        // Otherwise consume one non-JSON line (e.g. `# example.com/pkg` header or compiler error).
        let line_end = text[offset..]
            .find('\n')
            .map_or(bytes.len(), |rel| offset + rel + 1);
        let line = text[offset..line_end].trim();
        offset = line_end;

        if line.is_empty() || line.starts_with('#') || line.starts_with('{') {
            continue;
        }
        if let Some(diag) = parse_go_compiler_line(line, repo_root, stage) {
            bucket.push_diagnostic(diag);
        }
    }

    parsed_any_json
}

fn ingest_go_vet_json_object(
    val: &Value,
    repo_root: Option<&Path>,
    stage: Stage,
    bucket: &mut ParsedBucket,
) -> bool {
    let Some(pkg_map) = val.as_object() else {
        return false;
    };
    let mut found = false;
    for (_pkg, analyzers) in pkg_map {
        let Some(analyzer_map) = analyzers.as_object() else {
            continue;
        };
        for (analyzer_name, findings) in analyzer_map {
            let Some(arr) = findings.as_array() else {
                continue;
            };
            found = true;
            for finding in arr {
                let posn = finding.get("posn").and_then(Value::as_str).unwrap_or("");
                let msg = finding
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if msg.is_empty() {
                    continue;
                }
                let (file, line, col) = parse_go_posn(posn, repo_root);
                bucket.push_diagnostic(CodeDiagnostic {
                    file,
                    line,
                    col,
                    end_line: None,
                    end_col: None,
                    severity: Severity::Error,
                    code: Some(analyzer_name.clone()),
                    message: msg.to_owned(),
                    suggested_fix: None,
                    in_edited_files: false,
                    stage,
                });
            }
        }
    }
    found
}

fn parse_go_posn(posn: &str, repo_root: Option<&Path>) -> (String, Option<u32>, Option<u32>) {
    let parts: Vec<&str> = posn.rsplitn(3, ':').collect();
    if parts.len() == 3 {
        if let (Ok(col), Ok(line)) = (parts[0].parse::<u32>(), parts[1].parse::<u32>()) {
            return (
                normalize_diag_path(parts[2], repo_root),
                Some(line),
                Some(col),
            );
        }
    }
    let parts2: Vec<&str> = posn.rsplitn(2, ':').collect();
    if parts2.len() == 2 {
        if let Ok(line) = parts2[0].parse::<u32>() {
            return (normalize_diag_path(parts2[1], repo_root), Some(line), None);
        }
    }
    (normalize_diag_path(posn, repo_root), None, None)
}

fn parse_go_compiler_line(
    line: &str,
    repo_root: Option<&Path>,
    stage: Stage,
) -> Option<CodeDiagnostic> {
    let (file_raw, rest) = line.split_once(':')?;
    if !file_raw.ends_with(".go") {
        return None;
    }
    let (line_str, after_line) = rest.split_once(':')?;
    let line_num = line_str.trim().parse::<u32>().ok()?;
    let (col_num, msg) = match after_line.split_once(':') {
        Some((maybe_col, tail)) if maybe_col.trim().parse::<u32>().is_ok() => {
            (maybe_col.trim().parse::<u32>().ok(), tail.trim())
        }
        _ => (None, after_line.trim()),
    };
    if msg.is_empty() {
        return None;
    }
    Some(CodeDiagnostic {
        file: normalize_diag_path(file_raw, repo_root),
        line: Some(line_num),
        col: col_num,
        end_line: None,
        end_col: None,
        severity: Severity::Error,
        code: None,
        message: msg.to_owned(),
        suggested_fix: None,
        in_edited_files: false,
        stage,
    })
}

#[derive(Debug, Default, Clone, Copy)]
struct GoTestAuxStats {
    max_buffers: usize,
    max_failed_pkgs: usize,
    max_pkg_failures: usize,
    max_drain_live_bytes: usize,
    drain_ops: usize,
}

/// Parse NDJSON emitted by `go test -json` into a bounded [`ParsedBucket`].
pub fn parse_go_test_json_into(stdout: &str, repo_root: Option<&Path>, bucket: &mut ParsedBucket) {
    let _ = parse_go_test_json_inner(stdout, repo_root, bucket);
}

fn parse_go_test_json_inner(
    stdout: &str,
    repo_root: Option<&Path>,
    bucket: &mut ParsedBucket,
) -> GoTestAuxStats {
    let mut buffers: BTreeMap<(String, String), (Vec<String>, usize)> = BTreeMap::new();
    let mut failed_pkgs_with_test: BTreeSet<String> = BTreeSet::new();
    let mut failed_pkgs_charged = 0usize;
    let mut pkg_failures: BTreeMap<String, usize> = BTreeMap::new();
    let mut pending_pkg_bytes = 0usize;
    let mut stats = GoTestAuxStats::default();

    for raw_line in stdout.lines() {
        let trimmed = raw_line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let action = val.get("Action").and_then(Value::as_str).unwrap_or("");
        let pkg = val
            .get("Package")
            .and_then(Value::as_str)
            .unwrap_or("go")
            .to_owned();
        let test = val
            .get("Test")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();

        match action {
            "output" | "build-output" => {
                if let Some(text) = val.get("Output").and_then(Value::as_str) {
                    let clean = text.trim();
                    if !clean.is_empty()
                        && !clean.starts_with("=== RUN")
                        && !clean.starts_with("--- FAIL:")
                    {
                        let key = (pkg, test);
                        let line_cost = std::mem::size_of::<String>() + clean.len();
                        if let Some(entry) = buffers.get_mut(&key) {
                            if entry.0.len() < MAX_BUFFERED_LINES_PER_TEST
                                && bucket.try_charge_aux(line_cost)
                            {
                                entry.0.push(clean.to_owned());
                                entry.1 += line_cost;
                            }
                        } else {
                            let key_cost = std::mem::size_of::<(String, String)>()
                                + key.0.len()
                                + key.1.len()
                                + 48;
                            let total_cost = key_cost + line_cost;
                            if bucket.try_charge_aux(total_cost) {
                                buffers.insert(key, (vec![clean.to_owned()], total_cost));
                                stats.max_buffers = stats.max_buffers.max(buffers.len());
                            }
                        }
                    }
                }
            }
            "pass" | "skip" => {
                if let Some((_, charged)) = buffers.remove(&(pkg, test)) {
                    bucket.release_aux(charged);
                }
            }
            "fail" | "build-fail" => {
                if !test.is_empty() {
                    if !failed_pkgs_with_test.contains(&pkg) {
                        let pkg_cost = std::mem::size_of::<String>() + pkg.len() + 32;
                        if bucket.try_charge_aux(pkg_cost) {
                            failed_pkgs_with_test.insert(pkg.clone());
                            failed_pkgs_charged = failed_pkgs_charged.saturating_add(pkg_cost);
                            stats.max_failed_pkgs =
                                stats.max_failed_pkgs.max(failed_pkgs_with_test.len());
                        }
                    }
                    let (lines, charged) = buffers
                        .remove(&(pkg.clone(), test.clone()))
                        .unwrap_or_default();
                    bucket.release_aux(charged);
                    let (file, line, msg) = extract_go_test_failure(&lines, repo_root);
                    bucket.push_failure(TestFailure {
                        suite: pkg,
                        test,
                        file,
                        line,
                        message: if msg.is_empty() {
                            "go test failed".to_owned()
                        } else {
                            msg
                        },
                    });
                } else if !failed_pkgs_with_test.contains(&pkg) && !pkg_failures.contains_key(&pkg)
                {
                    let pkg_cost = std::mem::size_of::<String>() + pkg.len() + 32;
                    if bucket.try_charge_aux(pkg_cost) {
                        pkg_failures.insert(pkg, pkg_cost);
                        pending_pkg_bytes = pending_pkg_bytes.saturating_add(pkg_cost);
                        stats.max_pkg_failures = stats.max_pkg_failures.max(pkg_failures.len());
                    } else {
                        bucket.record_dropped_failure();
                    }
                }
            }
            _ => {}
        }
    }

    // Drain package-only failures incrementally, releasing each entry's auxiliary charge only
    // as that individual package name is consumed so unprocessed pending names remain charged.
    while let Some((pkg, pkg_cost)) = pkg_failures.pop_first() {
        let already_covered = failed_pkgs_with_test.contains(&pkg);
        let (lines, buf_charged) = buffers
            .remove(&(pkg.clone(), String::new()))
            .unwrap_or_default();
        let (file, line, msg) = if already_covered {
            (None, None, String::new())
        } else {
            extract_go_test_failure(&lines, repo_root)
        };
        drop(lines);
        bucket.release_aux(buf_charged);
        pending_pkg_bytes = pending_pkg_bytes.saturating_sub(pkg_cost);
        bucket.release_aux(pkg_cost);
        if !already_covered {
            bucket.push_failure(TestFailure {
                suite: pkg,
                test: "<package>".to_owned(),
                file,
                line,
                message: if msg.is_empty() {
                    "package failed".to_owned()
                } else {
                    msg
                },
            });
        }
        stats.drain_ops = stats.drain_ops.saturating_add(1);
        stats.max_drain_live_bytes = stats
            .max_drain_live_bytes
            .max(pending_pkg_bytes.saturating_add(bucket.retained_failure_bytes()));
    }

    bucket.release_aux(failed_pkgs_charged);
    for (_, (_, charged)) in buffers {
        bucket.release_aux(charged);
    }
    stats
}

fn extract_go_test_failure(
    lines: &[String],
    repo_root: Option<&Path>,
) -> (Option<String>, Option<u32>, String) {
    let mut file = None;
    let mut line_num = None;
    let mut msgs = Vec::new();
    for raw in lines {
        let t = raw.trim();
        if file.is_none() {
            if let Some((f_raw, rest)) = t.split_once(':') {
                if f_raw.ends_with(".go") {
                    if let Some((l_str, tail)) = rest.split_once(':') {
                        if let Ok(l) = l_str.trim().parse::<u32>() {
                            file = Some(normalize_diag_path(f_raw, repo_root));
                            line_num = Some(l);
                            if !tail.trim().is_empty() {
                                msgs.push(tail.trim().to_owned());
                                continue;
                            }
                        }
                    }
                }
            }
        }
        if !t.starts_with("FAIL") {
            msgs.push(t.to_owned());
        }
    }
    (file, line_num, msgs.join(" | "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_header_prefixed_multi_package_go_vet_json_and_compiler_errors() {
        let multi_vet = format!(
            "# example.com/app/channel\n{}\n# example.com/app/pay\n{}\n",
            json!({
                "example.com/app/channel": {
                    "printf": [{
                        "posn": "/repo/channel/open.go:27:14",
                        "message": "fmt.Errorf format %d has arg id of wrong type string"
                    }]
                }
            }),
            json!({
                "example.com/app/pay": {
                    "lostcancel": [{
                        "posn": "/repo/pay/send.go:91:2",
                        "message": "the cancel function is not used on all paths"
                    }]
                }
            })
        );
        let stderr = "./channel/close.go:11:5: undefined: CloseRequest\n";

        let mut bucket = ParsedBucket::default();
        parse_go_vet_or_build_into(
            &multi_vet,
            stderr,
            Some(Path::new("/repo")),
            Stage::Check,
            &mut bucket,
        );
        let diags = bucket.diagnostics_vec();
        assert_eq!(diags.len(), 3);
        assert_eq!(diags[0].file, "channel/open.go");
        assert_eq!(diags[0].line, Some(27));
        assert_eq!(diags[0].code.as_deref(), Some("printf"));

        assert_eq!(diags[1].file, "pay/send.go");
        assert_eq!(diags[1].line, Some(91));
        assert_eq!(diags[1].code.as_deref(), Some("lostcancel"));

        assert_eq!(diags[2].file, "channel/close.go");
        assert_eq!(diags[2].line, Some(11));
    }

    #[test]
    fn go_vet_bounds_retained_memory_with_long_shared_analyzer_name() {
        let long_analyzer = "analyzer_".repeat(150);
        let mut findings = Vec::new();
        for i in 0..400 {
            findings.push(json!({
                "posn": format!("/repo/pkg/f.go:{}:1", i + 1),
                "message": "bad"
            }));
        }
        let vet_json = json!({
            "example.com/pkg": {
                long_analyzer: findings
            }
        })
        .to_string();

        let budget = 8 * 1024;
        let mut bucket = ParsedBucket::with_budget(budget);
        parse_go_vet_or_build_into(
            &vet_json,
            "",
            Some(Path::new("/repo")),
            Stage::Check,
            &mut bucket,
        );
        assert!(
            bucket.high_water_bytes() <= budget,
            "high-water {} exceeded budget {budget}",
            bucket.high_water_bytes()
        );
        assert!(bucket.dropped_diagnostics > 0);
        assert!(bucket.has_any_errors());
    }

    #[test]
    fn parses_go_test_json_failures() {
        let ndjson = [
            json!({"Action":"run","Package":"example.com/app/pay","Test":"TestPayInvoice"}).to_string(),
            json!({"Action":"output","Package":"example.com/app/pay","Test":"TestPayInvoice","Output":"    pay_test.go:53: got status failed, want settled\n"}).to_string(),
            json!({"Action":"fail","Package":"example.com/app/pay","Test":"TestPayInvoice"}).to_string(),
            json!({"Action":"fail","Package":"example.com/app/pay"}).to_string(),
        ]
        .join("\n");

        let mut bucket = ParsedBucket::default();
        parse_go_test_json_into(&ndjson, None, &mut bucket);
        assert_eq!(bucket.test_failures.len(), 1);
        assert_eq!(bucket.test_failures[0].suite, "example.com/app/pay");
        assert_eq!(bucket.test_failures[0].test, "TestPayInvoice");
        assert_eq!(bucket.test_failures[0].file.as_deref(), Some("pay_test.go"));
        assert_eq!(bucket.test_failures[0].line, Some(53));
    }

    #[test]
    fn go_test_parser_bounds_auxiliary_collections_under_tiny_budget() {
        let mut events = Vec::new();
        for i in 0..200 {
            let pkg = format!("example.com/very/long/package/path/pkg_{i:04}");
            let test = format!("TestVeryLongDistinctName_{i:04}");
            events.push(
                json!({
                    "Action": "output",
                    "Package": pkg,
                    "Test": test,
                    "Output": "some diagnostic line\n"
                })
                .to_string(),
            );
        }
        for i in 0..200 {
            let pkg = format!("example.com/very/long/failed/test/pkg_{i:04}");
            events.push(
                json!({
                    "Action": "fail",
                    "Package": pkg,
                    "Test": format!("TestFail_{i:04}")
                })
                .to_string(),
            );
        }
        for i in 0..200 {
            let pkg = format!("example.com/very/long/pkg/only/fail_{i:04}");
            events.push(json!({"Action": "fail", "Package": pkg}).to_string());
        }
        let ndjson = events.join("\n");

        let budget = 1024;
        let mut bucket = ParsedBucket::with_budget(budget);
        let stats = parse_go_test_json_inner(&ndjson, None, &mut bucket);

        assert!(
            stats.max_buffers <= 10,
            "buffers map grew unbounded past tiny budget: {}",
            stats.max_buffers
        );
        assert!(
            stats.max_failed_pkgs <= 10,
            "failed_pkgs_with_test grew unbounded past tiny budget: {}",
            stats.max_failed_pkgs
        );
        assert!(
            stats.max_pkg_failures <= 10,
            "pkg_failures grew unbounded past tiny budget: {}",
            stats.max_pkg_failures
        );
        assert!(bucket.high_water_bytes() <= budget);
        assert!(bucket.has_any_errors());
        assert!(bucket.dropped_test_failures > 0);

        // Drain-phase budget test: many package-only failures must keep pending names +
        // retained failures within budget at every drain step.
        let mut pkg_only = Vec::new();
        for i in 0..100 {
            let pkg = format!("example.com/drain/package/with/long/name_{i:04}");
            pkg_only.push(json!({"Action": "fail", "Package": pkg}).to_string());
        }
        let drain_ndjson = pkg_only.join("\n");
        let drain_budget = 2048;
        let mut drain_bucket = ParsedBucket::with_budget(drain_budget);
        let drain_stats = parse_go_test_json_inner(&drain_ndjson, None, &mut drain_bucket);
        assert!(
            drain_stats.max_drain_live_bytes <= drain_budget,
            "pending names + retained failures ({}) exceeded budget {drain_budget} during drain",
            drain_stats.max_drain_live_bytes
        );
        assert_eq!(
            drain_stats.drain_ops, drain_stats.max_pkg_failures,
            "drain loop must execute strictly O(1) work per pending package"
        );
        assert!(drain_bucket.high_water_bytes() <= drain_budget);
        assert!(drain_bucket.has_any_errors());
    }
}
