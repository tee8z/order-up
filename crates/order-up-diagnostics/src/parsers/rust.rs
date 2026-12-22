//! Rust parsers for `cargo check/clippy --message-format=json`, libtest JSON,
//! `cargo nextest`, and standard `cargo test` failure output.

use std::path::Path;

use serde_json::Value;

use crate::model::{normalize_diag_path, CodeDiagnostic, Severity, Stage, TestFailure};
use crate::parsers::ParsedBucket;

/// Parse NDJSON emitted by `cargo check --message-format=json` or
/// `cargo clippy --message-format=json` into a bounded [`ParsedBucket`].
pub fn parse_cargo_json_into(
    stdout: &str,
    repo_root: Option<&Path>,
    stage: Stage,
    bucket: &mut ParsedBucket,
) {
    for line in stdout.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if val.get("reason").and_then(Value::as_str) != Some("compiler-message") {
            continue;
        }
        let Some(msg) = val.get("message").and_then(Value::as_object) else {
            continue;
        };
        let level = msg.get("level").and_then(Value::as_str).unwrap_or("");
        let severity = match level {
            "error" | "error: internal compiler error" => Severity::Error,
            "warning" => Severity::Warning,
            _ => continue,
        };
        let raw_message = msg
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if raw_message.is_empty()
            || raw_message.starts_with("aborting due to")
            || raw_message.ends_with("warnings emitted")
            || raw_message.ends_with("warning emitted")
        {
            continue;
        }

        let code = msg
            .get("code")
            .and_then(|c| c.get("code"))
            .and_then(Value::as_str)
            .map(str::to_owned);

        let spans = msg.get("spans").and_then(Value::as_array);
        let primary_span = spans.and_then(|arr| {
            arr.iter()
                .find(|s| s.get("is_primary").and_then(Value::as_bool) == Some(true))
                .or_else(|| arr.first())
        });

        let file = primary_span
            .and_then(|s| s.get("file_name"))
            .and_then(Value::as_str)
            .map(|f| normalize_diag_path(f, repo_root))
            .unwrap_or_else(|| "<unknown>".to_owned());
        let line_num = primary_span
            .and_then(|s| s.get("line_start"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok());
        let col_num = primary_span
            .and_then(|s| s.get("column_start"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok());
        let end_line = primary_span
            .and_then(|s| s.get("line_end"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok());
        let end_col = primary_span
            .and_then(|s| s.get("column_end"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok());

        let suggested_fix = extract_cargo_suggestion(msg);

        bucket.push_diagnostic(CodeDiagnostic {
            file,
            line: line_num,
            col: col_num,
            end_line,
            end_col,
            severity,
            code,
            message: raw_message.to_owned(),
            suggested_fix,
            in_edited_files: false,
            stage,
        });
    }
}

fn extract_cargo_suggestion(msg: &serde_json::Map<String, Value>) -> Option<String> {
    if let Some(children) = msg.get("children").and_then(Value::as_array) {
        for child in children {
            let child_msg = child
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if let Some(spans) = child.get("spans").and_then(Value::as_array) {
                for span in spans {
                    if let Some(repl) = span.get("suggested_replacement").and_then(Value::as_str) {
                        let repl_trimmed = repl.trim();
                        if !repl_trimmed.is_empty() {
                            if !child_msg.is_empty() {
                                return Some(format!("{child_msg}: `{repl_trimmed}`"));
                            }
                            return Some(format!("replace with `{repl_trimmed}`"));
                        }
                    }
                }
            }
            if child.get("level").and_then(Value::as_str) == Some("help") && !child_msg.is_empty() {
                return Some(child_msg.to_owned());
            }
        }
    }
    None
}

/// Parse Rust test failures from libtest JSON (`--format=json`), `cargo nextest`, or
/// standard `cargo test` text output into a bounded [`ParsedBucket`].
pub fn parse_rust_test_output_into(
    stdout: &str,
    stderr: &str,
    repo_root: Option<&Path>,
    bucket: &mut ParsedBucket,
) {
    let combined = if stderr.is_empty() {
        stdout.to_owned()
    } else {
        format!("{stdout}\n{stderr}")
    };

    // 1. Try libtest JSON lines (`{"type":"test","event":"failed",...}`).
    let mut found_json = false;
    for line in combined.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if val.get("type").and_then(Value::as_str) == Some("test")
            && val.get("event").and_then(Value::as_str) == Some("failed")
        {
            found_json = true;
            let full_name = val
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("unknown_test");
            let (suite, test) = split_rust_test_name(full_name);
            let test_stdout = val.get("stdout").and_then(Value::as_str).unwrap_or("");
            let (file, line_num, message) = extract_rust_panic_summary(test_stdout, repo_root);
            bucket.push_failure(TestFailure {
                suite,
                test,
                file,
                line: line_num,
                message: if message.is_empty() {
                    "test failed".to_owned()
                } else {
                    message
                },
            });
        }
    }
    if found_json {
        return;
    }

    // 2. Stream standard `cargo test` failure blocks (`---- <name> stdout ----`) and
    // `cargo nextest` failure lines (`FAIL [ ... ]`) without collecting all lines into a Vec.
    let _ = parse_rust_text_test_stream(&combined, repo_root, bucket);
}

#[derive(Debug, Default, Clone, Copy)]
struct RustTextParseStats {
    max_block_lines: usize,
    max_panic_fallback_lines: usize,
}

fn parse_rust_text_test_stream(
    combined: &str,
    repo_root: Option<&Path>,
    bucket: &mut ParsedBucket,
) -> RustTextParseStats {
    const MAX_STDOUT_BLOCK_LINES: usize = 40;
    const MAX_NEXTEST_BLOCK_LINES: usize = 20;
    const MAX_BLOCK_BYTES: usize = 8 * 1024;

    let mut stats = RustTextParseStats::default();
    let mut current_suite = String::from("rust");
    let mut lines = combined.lines().peekable();

    while let Some(raw_line) = lines.next() {
        let trimmed = raw_line.trim();
        if let Some(rest) = trimmed.strip_prefix("Running ") {
            if let Some(paren_start) = rest.find('(') {
                if let Some(paren_end) = rest[paren_start + 1..].find(')') {
                    let target = &rest[paren_start + 1..paren_start + 1 + paren_end];
                    current_suite = normalize_diag_path(target, repo_root);
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix("---- ") {
            if let Some(name) = rest.strip_suffix(" stdout ----") {
                let mut body = String::new();
                let mut kept_lines = 0usize;
                while let Some(&next_line) = lines.peek() {
                    let l = next_line.trim();
                    if (l.starts_with("---- ") && l.ends_with(" stdout ----"))
                        || l == "failures:"
                        || l.starts_with("test result:")
                    {
                        break;
                    }
                    let line = lines.next().unwrap_or("");
                    if kept_lines < MAX_STDOUT_BLOCK_LINES && body.len() < MAX_BLOCK_BYTES {
                        if !body.is_empty() {
                            body.push('\n');
                        }
                        let remaining = MAX_BLOCK_BYTES.saturating_sub(body.len());
                        append_bounded_str(&mut body, line, remaining);
                        kept_lines += 1;
                    }
                }
                stats.max_block_lines = stats.max_block_lines.max(kept_lines);
                let (inferred_suite, test_name) = split_rust_test_name(name.trim());
                let suite = if inferred_suite == "rust" {
                    current_suite.clone()
                } else {
                    inferred_suite
                };
                let (file, line_num, message, fallback_used) =
                    extract_rust_panic_summary_with_stats(&body, repo_root);
                stats.max_panic_fallback_lines = stats.max_panic_fallback_lines.max(fallback_used);
                bucket.push_failure(TestFailure {
                    suite,
                    test: test_name,
                    file,
                    line: line_num,
                    message: if message.is_empty() {
                        "test failed".to_owned()
                    } else {
                        message
                    },
                });
                continue;
            }
        }
        // 3. Parse `cargo nextest` failure summary lines (`FAIL [ 0.012s] crate::bin test_name`).
        if let Some(rest) = trimmed.strip_prefix("FAIL [") {
            if let Some(close) = rest.find(']') {
                let after = rest[close + 1..].trim();
                let mut parts = after.split_whitespace();
                if let (Some(suite), Some(test)) = (parts.next(), parts.next()) {
                    let mut body = String::new();
                    let mut kept_lines = 0usize;
                    while let Some(&next_line) = lines.peek() {
                        if !(next_line.starts_with("  ") || next_line.trim().is_empty())
                            || kept_lines >= MAX_NEXTEST_BLOCK_LINES
                        {
                            break;
                        }
                        let line = lines.next().unwrap_or("");
                        if body.len() < MAX_BLOCK_BYTES {
                            if !body.is_empty() {
                                body.push('\n');
                            }
                            let remaining = MAX_BLOCK_BYTES.saturating_sub(body.len());
                            append_bounded_str(&mut body, line, remaining);
                            kept_lines += 1;
                        }
                    }
                    stats.max_block_lines = stats.max_block_lines.max(kept_lines);
                    let (file, line_num, message, fallback_used) =
                        extract_rust_panic_summary_with_stats(&body, repo_root);
                    stats.max_panic_fallback_lines =
                        stats.max_panic_fallback_lines.max(fallback_used);
                    bucket.push_failure(TestFailure {
                        suite: suite.to_owned(),
                        test: test.to_owned(),
                        file,
                        line: line_num,
                        message: if message.is_empty() {
                            "test failed".to_owned()
                        } else {
                            message
                        },
                    });
                }
            }
        }
    }
    stats
}

fn append_bounded_str(dst: &mut String, src: &str, max_bytes: usize) {
    if src.len() <= max_bytes {
        dst.push_str(src);
        return;
    }
    let mut end = max_bytes;
    while end > 0 && !src.is_char_boundary(end) {
        end -= 1;
    }
    dst.push_str(&src[..end]);
}

fn split_rust_test_name(full: &str) -> (String, String) {
    match full.rsplit_once("::") {
        Some((suite, test)) => (suite.to_owned(), test.to_owned()),
        None => ("rust".to_owned(), full.to_owned()),
    }
}

fn extract_rust_panic_summary(
    block: &str,
    repo_root: Option<&Path>,
) -> (Option<String>, Option<u32>, String) {
    let (file, line_num, msg, _) = extract_rust_panic_summary_with_stats(block, repo_root);
    (file, line_num, msg)
}

fn extract_rust_panic_summary_with_stats(
    block: &str,
    repo_root: Option<&Path>,
) -> (Option<String>, Option<u32>, String, usize) {
    const MAX_FALLBACK_LINES: usize = 4;
    let mut file = None;
    let mut line_num = None;
    let mut message_lines = Vec::new();
    let mut fallback_lines = Vec::new();
    let mut lines = block.lines();

    while let Some(raw) = lines.next() {
        let trimmed = raw.trim();
        if fallback_lines.len() < MAX_FALLBACK_LINES
            && !trimmed.is_empty()
            && !trimmed.starts_with("note: run with")
        {
            fallback_lines.push(trimmed.to_owned());
        }
        if let Some(at_pos) = trimmed.find("panicked at ") {
            let after = &trimmed[at_pos + "panicked at ".len()..];
            // Check legacy quoted format FIRST: `panicked at 'msg', src/foo.rs:42:9`
            if let Some(after_quote) = after.strip_prefix('\'') {
                if let Some((msg_part, loc_part)) = after_quote.rsplit_once("', ") {
                    if let Some((f, l)) = parse_file_line_prefix(loc_part, repo_root) {
                        file = Some(f);
                        line_num = Some(l);
                        message_lines.push(msg_part.to_owned());
                        break;
                    }
                }
            }
            // Modern Rust 1.73+ format: `thread '...' panicked at src/foo.rs:42:9:\n<reason>`
            if let Some((f, l)) = parse_file_line_prefix(after, repo_root) {
                file = Some(f);
                line_num = Some(l);
                for next in lines.by_ref().take(3) {
                    let nt = next.trim();
                    if nt.is_empty() || nt.starts_with("note: run with") {
                        break;
                    }
                    message_lines.push(nt.to_owned());
                }
                break;
            }
        }
    }

    let fallback_len = fallback_lines.len();
    if message_lines.is_empty() {
        message_lines = fallback_lines;
    }

    (file, line_num, message_lines.join(" | "), fallback_len)
}

fn parse_file_line_prefix(raw: &str, repo_root: Option<&Path>) -> Option<(String, u32)> {
    let cleaned = raw.trim().trim_end_matches(':');
    let parts: Vec<&str> = cleaned.rsplitn(3, ':').collect();
    if parts.len() == 3 {
        if let (Ok(_col), Ok(line)) = (parts[0].parse::<u32>(), parts[1].parse::<u32>()) {
            return Some((normalize_diag_path(parts[2], repo_root), line));
        }
    }
    let parts2: Vec<&str> = cleaned.rsplitn(2, ':').collect();
    if parts2.len() == 2 {
        if let Ok(line) = parts2[0].parse::<u32>() {
            return Some((normalize_diag_path(parts2[1], repo_root), line));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_cargo_json_diagnostics_and_suggested_fixes() {
        let ndjson = [
            json!({
                "reason": "compiler-message",
                "message": {
                    "level": "error",
                    "message": "mismatched types",
                    "code": { "code": "E0308" },
                    "spans": [{
                        "file_name": "crates/app/src/lib.rs",
                        "line_start": 14,
                        "line_end": 14,
                        "column_start": 9,
                        "column_end": 16,
                        "is_primary": true
                    }],
                    "children": [{
                        "level": "help",
                        "message": "try converting",
                        "spans": [{ "suggested_replacement": "value.to_string()" }]
                    }]
                }
            })
            .to_string(),
            json!({
                "reason": "compiler-message",
                "message": {
                    "level": "error",
                    "message": "aborting due to 1 previous error",
                    "spans": []
                }
            })
            .to_string(),
        ]
        .join("\n");

        let mut bucket = ParsedBucket::default();
        parse_cargo_json_into(&ndjson, None, Stage::Compile, &mut bucket);
        let diags = bucket.diagnostics_vec();
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].file, "crates/app/src/lib.rs");
        assert_eq!(diags[0].line, Some(14));
        assert_eq!(diags[0].col, Some(9));
        assert_eq!(diags[0].code.as_deref(), Some("E0308"));
        assert_eq!(
            diags[0].suggested_fix.as_deref(),
            Some("try converting: `value.to_string()`")
        );
    }

    #[test]
    fn parses_modern_and_legacy_rust_panic_formats_accurately() {
        let libtest_json = json!({
            "type": "test",
            "event": "failed",
            "name": "engine::tests::rejects_zero",
            "stdout": "thread 'engine::tests::rejects_zero' panicked at src/engine.rs:42:9:\nassertion `left == right` failed\n  left: 0\n right: 1\n"
        })
        .to_string();
        let mut bucket = ParsedBucket::default();
        parse_rust_test_output_into(&libtest_json, "", None, &mut bucket);
        assert_eq!(bucket.test_failures.len(), 1);
        assert_eq!(bucket.test_failures[0].suite, "engine::tests");
        assert_eq!(bucket.test_failures[0].test, "rejects_zero");
        assert_eq!(
            bucket.test_failures[0].file.as_deref(),
            Some("src/engine.rs")
        );
        assert_eq!(bucket.test_failures[0].line, Some(42));
        assert!(bucket.test_failures[0]
            .message
            .contains("assertion `left == right` failed"));

        // Legacy quoted panic format: `panicked at 'explicit panic', src/legacy.rs:19:7`
        let legacy_text = r#"
---- legacy::tests::old_panic stdout ----
thread 'legacy::tests::old_panic' panicked at 'explicit panic, with comma', src/legacy.rs:19:7
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
"#;
        let mut legacy_bucket = ParsedBucket::default();
        parse_rust_test_output_into(legacy_text, "", None, &mut legacy_bucket);
        assert_eq!(legacy_bucket.test_failures.len(), 1);
        assert_eq!(
            legacy_bucket.test_failures[0].file.as_deref(),
            Some("src/legacy.rs")
        );
        assert_eq!(legacy_bucket.test_failures[0].line, Some(19));
        assert_eq!(
            legacy_bucket.test_failures[0].message,
            "explicit panic, with comma"
        );
    }

    #[test]
    fn rust_test_streaming_parser_bounds_auxiliary_storage_on_newline_dense_input() {
        let mut dense = "\n".repeat(100_000);
        dense.push_str(
            "---- dense::tests::trailing_fail stdout ----\n\
             thread 'dense::tests::trailing_fail' panicked at src/dense.rs:77:3:\n\
             expected ok\n",
        );

        let mut bucket = ParsedBucket::default();
        let stats = parse_rust_text_test_stream(&dense, None, &mut bucket);
        assert!(stats.max_block_lines <= 40);
        assert!(stats.max_panic_fallback_lines <= 4);
        assert_eq!(bucket.test_failures.len(), 1);
        assert_eq!(
            bucket.test_failures[0].file.as_deref(),
            Some("src/dense.rs")
        );
        assert_eq!(bucket.test_failures[0].line, Some(77));

        let mut dense_panic = "\n".repeat(100_000);
        dense_panic.push_str("thread 't' panicked at src/p.rs:12:4:\nboom\n");
        let (file, line, msg, fallback_used) =
            extract_rust_panic_summary_with_stats(&dense_panic, None);
        assert!(fallback_used <= 4);
        assert_eq!(file.as_deref(), Some("src/p.rs"));
        assert_eq!(line, Some(12));
        assert_eq!(msg, "boom");
    }
}
