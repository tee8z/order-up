//! TypeScript parsers for `tsc --noEmit` and Vitest / Jest JSON reporters.

use std::path::Path;

use serde_json::Value;

use crate::model::{normalize_diag_path, CodeDiagnostic, Severity, Stage, TestFailure};
use crate::parsers::{extract_json_object, ParsedBucket};

/// Parse `tsc --noEmit` diagnostic output (both `--pretty false` `file(line,col): error TSxxxx: msg`,
/// pretty-style `file:line:col - error TSxxxx: msg`, paths containing parentheses like
/// `app/(group)/page.ts`, and fileless `error TSxxxx: ...` diagnostics) into a bounded [`ParsedBucket`].
pub fn parse_tsc_output_into(
    stdout: &str,
    stderr: &str,
    repo_root: Option<&Path>,
    stage: Stage,
    bucket: &mut ParsedBucket,
) {
    let combined = if stderr.is_empty() {
        stdout.to_owned()
    } else {
        format!("{stdout}\n{stderr}")
    };

    let mut last_kept = false;
    for raw_line in combined.lines() {
        if (raw_line.starts_with("  ") || raw_line.starts_with('\t')) && last_kept {
            let cont = raw_line.trim();
            if !cont.is_empty() && !cont.starts_with("Found ") {
                let _ = bucket.append_last_diagnostic_message(" | ", cont);
            }
            continue;
        }

        if let Some(diag) = parse_tsc_line(raw_line.trim(), repo_root, stage) {
            last_kept = bucket.push_diagnostic(diag);
        } else {
            last_kept = false;
        }
    }
}

fn parse_tsc_line(line: &str, repo_root: Option<&Path>, stage: Stage) -> Option<CodeDiagnostic> {
    if line.is_empty() {
        return None;
    }

    // Format A (`--pretty false`): `<path>(line,col): error TS2322: ...`
    // Match the `): ` immediately preceding the severity marker so paths like `app/(group)/page.ts`
    // parse cleanly instead of splitting at `(group)`.
    for marker in ["): error ", "): warning ", "): message "] {
        if let Some(sep_idx) = line.rfind(marker) {
            let before_close = &line[..sep_idx];
            let rest = &line[sep_idx + 3..];
            if let Some(open) = before_close.rfind('(') {
                let file_raw = &before_close[..open];
                let coords = &before_close[open + 1..];
                if let Some((l_str, c_str)) = coords.split_once(',') {
                    if let (Ok(line_num), Ok(col_num)) =
                        (l_str.trim().parse::<u32>(), c_str.trim().parse::<u32>())
                    {
                        if let Some((severity, code, message)) = parse_tsc_tail(rest) {
                            return Some(CodeDiagnostic {
                                file: normalize_diag_path(file_raw, repo_root),
                                line: Some(line_num),
                                col: Some(col_num),
                                end_line: None,
                                end_col: None,
                                severity,
                                code,
                                message: message.to_owned(),
                                suggested_fix: None,
                                in_edited_files: false,
                                stage,
                            });
                        }
                    }
                }
            }
        }
    }

    // Format B (`--pretty true` stripped): `src/app.ts:12:5 - error TS2322: Type ...`
    for marker in [" - error ", " - warning ", " - message "] {
        if let Some(sep_idx) = line.rfind(marker) {
            let loc_part = &line[..sep_idx];
            let rest = &line[sep_idx + 3..];
            let parts: Vec<&str> = loc_part.rsplitn(3, ':').collect();
            if parts.len() == 3 {
                if let (Ok(col_num), Ok(line_num)) =
                    (parts[0].parse::<u32>(), parts[1].parse::<u32>())
                {
                    if let Some((severity, code, message)) = parse_tsc_tail(rest) {
                        return Some(CodeDiagnostic {
                            file: normalize_diag_path(parts[2], repo_root),
                            line: Some(line_num),
                            col: Some(col_num),
                            end_line: None,
                            end_col: None,
                            severity,
                            code,
                            message: message.to_owned(),
                            suggested_fix: None,
                            in_edited_files: false,
                            stage,
                        });
                    }
                }
            }
        }
    }

    // Format C: fileless compiler/config error (`error TS18003: No inputs were found...`).
    if let Some((severity, code, message)) = parse_tsc_tail(line) {
        if code.as_deref().is_some_and(|c| c.starts_with("TS")) {
            return Some(CodeDiagnostic {
                file: "<tsconfig>".to_owned(),
                line: None,
                col: None,
                end_line: None,
                end_col: None,
                severity,
                code,
                message: message.to_owned(),
                suggested_fix: None,
                in_edited_files: false,
                stage,
            });
        }
    }

    None
}

fn parse_tsc_tail(rest: &str) -> Option<(Severity, Option<String>, &str)> {
    let (severity, after_sev) = if let Some(r) = rest.strip_prefix("error ") {
        (Severity::Error, r)
    } else if let Some(r) = rest.strip_prefix("warning ") {
        (Severity::Warning, r)
    } else if let Some(r) = rest.strip_prefix("message ") {
        (Severity::Note, r)
    } else {
        return None;
    };
    if let Some((code_part, msg_part)) = after_sev.split_once(": ") {
        let code = code_part.trim();
        let code_opt = (!code.is_empty()).then(|| code.to_owned());
        Some((severity, code_opt, msg_part.trim()))
    } else {
        Some((severity, None, after_sev.trim()))
    }
}

/// Parse Vitest or Jest `--reporter=json` output into a bounded [`ParsedBucket`].
/// Malformed JSON or a missing `testResults` array emits an explicit parse-error failure so
/// truncated or corrupt test reports never silently pass.
pub fn parse_js_test_json_into(stdout: &str, repo_root: Option<&Path>, bucket: &mut ParsedBucket) {
    let Some(root) = extract_json_object(stdout) else {
        bucket.push_failure(TestFailure {
            suite: "<vitest>".to_owned(),
            test: "<parse-error>".to_owned(),
            file: None,
            line: None,
            message: "malformed or truncated Vitest/Jest JSON report".to_owned(),
        });
        return;
    };
    let Some(suites) = root.get("testResults").and_then(Value::as_array) else {
        bucket.push_failure(TestFailure {
            suite: "<vitest>".to_owned(),
            test: "<parse-error>".to_owned(),
            file: None,
            line: None,
            message: "Vitest/Jest JSON report missing `testResults` array".to_owned(),
        });
        return;
    };

    let mut recorded_any_failure = false;
    for suite in suites {
        let raw_suite_file = suite
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let suite_rel = normalize_diag_path(raw_suite_file, repo_root);

        let mut had_assertion_failures = false;
        if let Some(assertions) = suite.get("assertionResults").and_then(Value::as_array) {
            for case in assertions {
                if case.get("status").and_then(Value::as_str) != Some("failed") {
                    continue;
                }
                had_assertion_failures = true;
                recorded_any_failure = true;
                let test_name = case
                    .get("fullName")
                    .or_else(|| case.get("title"))
                    .and_then(Value::as_str)
                    .unwrap_or("unknown_test")
                    .trim()
                    .to_owned();
                let line = case
                    .get("location")
                    .and_then(|l| l.get("line"))
                    .and_then(Value::as_u64)
                    .and_then(|n| u32::try_from(n).ok());
                let msg = case
                    .get("failureMessages")
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .and_then(Value::as_str)
                    .map(compact_js_failure_message)
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "test failed".to_owned());

                bucket.push_failure(TestFailure {
                    suite: suite_rel.clone(),
                    test: test_name,
                    file: Some(suite_rel.clone()),
                    line,
                    message: msg,
                });
            }
        }

        if !had_assertion_failures && suite.get("status").and_then(Value::as_str) == Some("failed")
        {
            recorded_any_failure = true;
            let msg = suite
                .get("message")
                .and_then(Value::as_str)
                .map(compact_js_failure_message)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "test suite failed".to_owned());
            bucket.push_failure(TestFailure {
                suite: suite_rel.clone(),
                test: "<suite>".to_owned(),
                file: Some(suite_rel),
                line: None,
                message: msg,
            });
        }
    }

    if !recorded_any_failure && root.get("success").and_then(Value::as_bool) == Some(false) {
        bucket.push_failure(TestFailure {
            suite: "<vitest>".to_owned(),
            test: "<run>".to_owned(),
            file: None,
            line: None,
            message: "Vitest/Jest reported success=false with no detailed failures".to_owned(),
        });
    }
}

fn compact_js_failure_message(raw: &str) -> String {
    raw.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("at "))
        .take(3)
        .collect::<Vec<_>>()
        .join(" | ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_tsc_parenthesized_paths_fileless_errors_and_continuation_lines() {
        let output = r#"
app/(group)/page.tsx(24,11): error TS2322: Type 'number' is not assignable to type 'string'.
  The expected type comes from property 'label' which is declared here.
src/api/client.ts:9:3 - error TS2554: Expected 2 arguments, but got 1.
error TS18003: No inputs were found in config file 'tsconfig.json'.
"#;
        let mut bucket = ParsedBucket::default();
        parse_tsc_output_into(output, "", None, Stage::Compile, &mut bucket);
        let diags = bucket.diagnostics_vec();
        assert_eq!(diags.len(), 3);
        assert_eq!(diags[0].file, "app/(group)/page.tsx");
        assert_eq!(diags[0].line, Some(24));
        assert_eq!(diags[0].col, Some(11));
        assert_eq!(diags[0].code.as_deref(), Some("TS2322"));
        assert!(diags[0].message.contains("property 'label'"));

        assert_eq!(diags[1].file, "src/api/client.ts");
        assert_eq!(diags[1].line, Some(9));
        assert_eq!(diags[1].code.as_deref(), Some("TS2554"));

        assert_eq!(diags[2].file, "<tsconfig>");
        assert_eq!(diags[2].code.as_deref(), Some("TS18003"));
        assert!(bucket.has_any_errors());
    }

    #[test]
    fn tsc_continuation_bytes_are_reclaimed_when_evicting_warning_for_edited_error() {
        use std::collections::BTreeSet;

        let warning_with_cont = format!(
            "src/downstream.ts(1,1): warning TS6133: unused.\n  {}\n",
            "continuation_detail_".repeat(20)
        );
        let edited_err = format!(
            "src/edited.ts(9,2): error TS2322: {}\n",
            "edited_error_payload_".repeat(16)
        );

        let mut probe_warn = ParsedBucket::default();
        parse_tsc_output_into(&warning_with_cont, "", None, Stage::Check, &mut probe_warn);
        let warn_total_bytes = probe_warn.retained_bytes();

        let mut probe_err = ParsedBucket::default();
        parse_tsc_output_into(&edited_err, "", None, Stage::Check, &mut probe_err);
        let err_bytes = probe_err.retained_bytes();

        // Budget fits the multiline warning OR the edited error, and evicting ONLY the warning's
        // base header (without its continuation bytes) would NOT free enough room for `edited_err`.
        let tight_budget = warn_total_bytes.max(err_bytes);
        let mut edited = BTreeSet::new();
        edited.insert("src/edited.ts".to_owned());

        let combined = format!("{warning_with_cont}{edited_err}");
        let mut bucket = ParsedBucket::with_budget_and_edited_files(tight_budget, edited);
        parse_tsc_output_into(&combined, "", None, Stage::Check, &mut bucket);

        let diags = bucket.diagnostics_vec();
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].file, "src/edited.ts");
        assert!(diags[0].in_edited_files);
        assert_eq!(diags[0].severity, Severity::Error);
    }

    #[test]
    fn js_test_json_handles_malformed_reversed_braces_missing_array_and_bounds_long_shared_suite_names(
    ) {
        // Malformed / reversed / unmatched braces must never panic and must fail closed.
        for bad in ["} reversed {", "plain text", "{ unclosed", "unopened }"] {
            let mut b = ParsedBucket::default();
            parse_js_test_json_into(bad, None, &mut b);
            assert_eq!(b.test_failures.len(), 1, "expected parse error for {bad:?}");
            assert_eq!(b.test_failures[0].test, "<parse-error>");
            assert!(b.has_any_errors());
        }

        let mut missing_arr = ParsedBucket::default();
        parse_js_test_json_into(r#"{"success":true}"#, None, &mut missing_arr);
        assert_eq!(missing_arr.test_failures.len(), 1);
        assert_eq!(missing_arr.test_failures[0].test, "<parse-error>");
        assert!(missing_arr.has_any_errors());

        let mut valid_empty = ParsedBucket::default();
        parse_js_test_json_into(
            r#"{"success":true,"testResults":[]}"#,
            None,
            &mut valid_empty,
        );
        assert!(valid_empty.test_failures.is_empty());
        assert!(!valid_empty.has_any_errors());

        let mut run_failed = ParsedBucket::default();
        parse_js_test_json_into(
            r#"{"success":false,"testResults":[]}"#,
            None,
            &mut run_failed,
        );
        assert_eq!(run_failed.test_failures.len(), 1);
        assert_eq!(run_failed.test_failures[0].test, "<run>");
        assert!(run_failed.has_any_errors());

        // Long shared suite path multiplied across 500 failed assertions must stay strictly
        // within the retained-byte budget!
        let long_suite = format!("/repo/{}/wallet.test.ts", "nested_dir/".repeat(80));
        let mut assertions = Vec::new();
        for i in 0..500 {
            assertions.push(json!({
                "fullName": format!("case_{i}"),
                "status": "failed",
                "location": { "line": i + 1 },
                "failureMessages": ["boom"]
            }));
        }
        let report = json!({
            "testResults": [{
                "name": long_suite,
                "status": "failed",
                "assertionResults": assertions
            }]
        })
        .to_string();

        let budget = 8 * 1024;
        let mut bounded = ParsedBucket::with_budget(budget);
        parse_js_test_json_into(&report, Some(Path::new("/repo")), &mut bounded);
        assert!(
            bounded.high_water_bytes() <= budget,
            "high-water {} exceeded budget {budget}",
            bounded.high_water_bytes()
        );
        assert!(bounded.dropped_test_failures > 0);
        assert!(bounded.has_any_errors());
    }
}
