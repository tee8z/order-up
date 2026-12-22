//! Python parsers for `pyright --outputjson` and `pytest`.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::Value;

use crate::model::{
    normalize_diag_path, strip_repo_root_cow, trim_leading_dot_components, CodeDiagnostic,
    Severity, Stage, TestFailure,
};
use crate::parsers::{extract_json_object, ParsedBucket};

/// Parse `pyright --outputjson` diagnostics into a bounded [`ParsedBucket`].
/// Malformed JSON or a missing `generalDiagnostics` array emits an explicit parse-error
/// diagnostic so truncated or corrupt reports are never misclassified as passing.
pub fn parse_pyright_json_into(
    stdout: &str,
    repo_root: Option<&Path>,
    stage: Stage,
    bucket: &mut ParsedBucket,
) {
    let Some(root) = extract_json_object(stdout) else {
        bucket.push_diagnostic(CodeDiagnostic {
            file: "<pyright>".to_owned(),
            line: None,
            col: None,
            end_line: None,
            end_col: None,
            severity: Severity::Error,
            code: Some("parse-error".to_owned()),
            message: "malformed or truncated pyright JSON report".to_owned(),
            suggested_fix: None,
            in_edited_files: false,
            stage,
        });
        return;
    };
    let Some(items) = root.get("generalDiagnostics").and_then(Value::as_array) else {
        bucket.push_diagnostic(CodeDiagnostic {
            file: "<pyright>".to_owned(),
            line: None,
            col: None,
            end_line: None,
            end_col: None,
            severity: Severity::Error,
            code: Some("parse-error".to_owned()),
            message: "pyright JSON report missing `generalDiagnostics` array".to_owned(),
            suggested_fix: None,
            in_edited_files: false,
            stage,
        });
        return;
    };

    for item in items {
        let raw_sev = item
            .get("severity")
            .and_then(Value::as_str)
            .unwrap_or("error");
        let severity = match raw_sev {
            "error" => Severity::Error,
            "warning" => Severity::Warning,
            "information" | "note" => Severity::Note,
            _ => Severity::Error,
        };
        let file = item
            .get("file")
            .and_then(Value::as_str)
            .map(|f| normalize_diag_path(f, repo_root))
            .unwrap_or_else(|| "<unknown>".to_owned());
        let range = item.get("range");
        // Pyright uses 0-based line/character; normalize to 1-based.
        let line = range
            .and_then(|r| r.get("start"))
            .and_then(|s| s.get("line"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n.saturating_add(1)).ok());
        let col = range
            .and_then(|r| r.get("start"))
            .and_then(|s| s.get("character"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n.saturating_add(1)).ok());
        let end_line = range
            .and_then(|r| r.get("end"))
            .and_then(|s| s.get("line"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n.saturating_add(1)).ok());
        let end_col = range
            .and_then(|r| r.get("end"))
            .and_then(|s| s.get("character"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n.saturating_add(1)).ok());
        let code = item.get("rule").and_then(Value::as_str).map(str::to_owned);
        let message = item
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if message.is_empty() {
            continue;
        }
        bucket.push_diagnostic(CodeDiagnostic {
            file,
            line,
            col,
            end_line,
            end_col,
            severity,
            code,
            message: message.to_owned(),
            suggested_fix: None,
            in_edited_files: false,
            stage,
        });
    }
}

#[derive(Debug, Clone)]
struct PytestTracebackLoc {
    file: Option<String>,
    line: Option<u32>,
    message: String,
}

/// Parse `pytest` failures from either `pytest-json-report` JSON or standard
/// `pytest --tb=short -q` output into a bounded [`ParsedBucket`].
pub fn parse_pytest_output_into(
    stdout: &str,
    stderr: &str,
    repo_root: Option<&Path>,
    bucket: &mut ParsedBucket,
) {
    // 1. Try `pytest-json-report` JSON if present (handles `tests`, `collectors`, and `exitcode`).
    if let Some(root) = extract_json_object(stdout.trim()) {
        let is_pytest_json = root.get("tests").and_then(Value::as_array).is_some()
            || root.get("collectors").and_then(Value::as_array).is_some()
            || root.get("exitcode").and_then(Value::as_i64).is_some();
        if is_pytest_json {
            let mut found_any = false;
            if let Some(tests) = root.get("tests").and_then(Value::as_array) {
                for t in tests {
                    let outcome = t.get("outcome").and_then(Value::as_str).unwrap_or("");
                    if outcome != "failed" && outcome != "error" {
                        continue;
                    }
                    found_any = true;
                    let nodeid = t.get("nodeid").and_then(Value::as_str).unwrap_or("unknown");
                    let (suite, test) = split_pytest_nodeid(nodeid, repo_root);
                    // Pick the phase whose own outcome actually failed (`setup` / `call` / `teardown`)
                    // so a teardown crash after a passing call is never masked by the passing call.
                    let phase = ["setup", "call", "teardown"]
                        .into_iter()
                        .filter_map(|k| t.get(k))
                        .find(|p| {
                            matches!(
                                p.get("outcome").and_then(Value::as_str),
                                Some("failed" | "error")
                            )
                        })
                        .or_else(|| {
                            ["call", "setup", "teardown"]
                                .into_iter()
                                .find_map(|k| t.get(k))
                        });
                    let crash = phase.and_then(|c| c.get("crash"));
                    let file = crash
                        .and_then(|c| c.get("path"))
                        .and_then(Value::as_str)
                        .map(|f| normalize_diag_path(f, repo_root))
                        .or_else(|| Some(suite.clone()));
                    let line = crash
                        .and_then(|c| c.get("lineno"))
                        .and_then(Value::as_u64)
                        .and_then(|n| u32::try_from(n).ok());
                    let msg = crash
                        .and_then(|c| c.get("message"))
                        .and_then(Value::as_str)
                        .or_else(|| {
                            phase
                                .and_then(|c| c.get("longrepr"))
                                .and_then(Value::as_str)
                        })
                        .unwrap_or("pytest failure");
                    bucket.push_failure(TestFailure {
                        suite,
                        test,
                        file,
                        line,
                        message: msg.trim().to_owned(),
                    });
                }
            }
            if let Some(collectors) = root.get("collectors").and_then(Value::as_array) {
                for c in collectors {
                    let outcome = c.get("outcome").and_then(Value::as_str).unwrap_or("");
                    if outcome != "failed" && outcome != "error" {
                        continue;
                    }
                    found_any = true;
                    let nodeid = c
                        .get("nodeid")
                        .and_then(Value::as_str)
                        .unwrap_or("<collect>");
                    let suite = normalize_diag_path(nodeid, repo_root);
                    let msg = c
                        .get("longrepr")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("pytest collection failed");
                    bucket.push_failure(TestFailure {
                        suite: suite.clone(),
                        test: "<collect>".to_owned(),
                        file: Some(suite),
                        line: None,
                        message: msg.to_owned(),
                    });
                }
            }
            if !found_any {
                if let Some(code) = root.get("exitcode").and_then(Value::as_i64) {
                    if code != 0 {
                        bucket.push_failure(TestFailure {
                            suite: "<pytest>".to_owned(),
                            test: "<run>".to_owned(),
                            file: None,
                            line: None,
                            message: format!(
                                "pytest exited with code {code} and no detailed failures"
                            ),
                        });
                    }
                }
            }
            return;
        }
    }

    // 2. Parse standard `pytest --tb=short` / `-q` output using O(1)/O(log N) indexing by
    //    `(heading, normalized_file)` so N modules sharing a test name never trigger N^2 scans.
    let combined = if stderr.is_empty() {
        stdout.to_owned()
    } else {
        format!("{stdout}\n{stderr}")
    };
    let _ = parse_pytest_text_output_inner(&combined, repo_root, bucket);
}

#[derive(Debug, Clone)]
enum TracebackEntry {
    Unique(PytestTracebackLoc),
    Ambiguous,
}

/// Zero-allocation pending traceback block borrowing directly from the input slice so no
/// heap allocation occurs before the bucket budget admits the flushed entry.
#[derive(Debug, Clone, Copy)]
struct PendingTraceback<'a> {
    heading: &'a str,
    file_raw: Option<&'a str>,
    line: Option<u32>,
    message: &'a str,
}

fn hash_path_normalized(s: &str, windows_sep: bool) -> u64 {
    // 64-bit FNV-1a over separator-normalized bytes (zero allocation).
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.bytes() {
        let norm = if windows_sep && b == b'\\' { b'/' } else { b };
        hash ^= u64::from(norm);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn eq_path_normalized(stored_norm: &str, candidate_trimmed: &str, windows_sep: bool) -> bool {
    stored_norm.len() == candidate_trimmed.len()
        && stored_norm
            .bytes()
            .zip(candidate_trimmed.bytes())
            .all(|(a, b)| {
                let b_norm = if windows_sep && b == b'\\' { b'/' } else { b };
                a == b_norm
            })
}

#[derive(Debug, Default)]
struct HeadingFileIndex {
    /// Buckets keyed by 64-bit separator-normalized path hash so duplicate detection and
    /// summary lookups run in O(log N) with zero heap allocations on both hits and misses,
    /// even when `candidate_trimmed` contains Windows backslashes.
    buckets: BTreeMap<u64, Vec<(String, TracebackEntry)>>,
}

impl HeadingFileIndex {
    fn lookup_existing_mut(
        &mut self,
        trimmed_stripped: &str,
        windows_sep: bool,
    ) -> Option<&mut TracebackEntry> {
        let h = hash_path_normalized(trimmed_stripped, windows_sep);
        let bucket = self.buckets.get_mut(&h)?;
        bucket
            .iter_mut()
            .find(|(stored, _)| eq_path_normalized(stored, trimmed_stripped, windows_sep))
            .map(|(_, entry)| entry)
    }

    fn lookup_normalized(
        &self,
        normalized_key: &str,
        windows_sep: bool,
    ) -> Option<&TracebackEntry> {
        let h = hash_path_normalized(normalized_key, windows_sep);
        let bucket = self.buckets.get(&h)?;
        bucket
            .iter()
            .find(|(stored, _)| eq_path_normalized(stored, normalized_key, windows_sep))
            .map(|(_, entry)| entry)
    }

    fn insert_unique(&mut self, key: String, loc: PytestTracebackLoc, windows_sep: bool) {
        let h = hash_path_normalized(&key, windows_sep);
        let bucket = self.buckets.entry(h).or_default();
        if bucket.len() == bucket.capacity() {
            bucket.reserve_exact(1);
        }
        bucket.push((key, TracebackEntry::Unique(loc)));
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct PytestTextParseStats {
    index_flushes: usize,
    index_file_lookups: usize,
    traceback_lookups: usize,
}

#[allow(clippy::too_many_arguments)]
fn flush_pytest_heading_block(
    block: Option<PendingTraceback<'_>>,
    repo_root: Option<&Path>,
    exact_by_heading_file: &mut BTreeMap<String, HeadingFileIndex>,
    fileless_by_heading: &mut BTreeMap<String, TracebackEntry>,
    bucket: &mut ParsedBucket,
    aux_charged: &mut usize,
    stats: &mut PytestTextParseStats,
    windows_sep: bool,
) {
    let Some(pending) = block else {
        return;
    };
    stats.index_flushes = stats.index_flushes.saturating_add(1);
    if let Some(raw_file) = pending.file_raw {
        // Pre-charge an upper bound using the borrowed slices BEFORE allocating owned Strings.
        if let Some(existing) = fileless_by_heading.get_mut(pending.heading) {
            *existing = TracebackEntry::Ambiguous;
        } else {
            let cost = std::mem::size_of::<TracebackEntry>() + pending.heading.len() + 32;
            if bucket.try_charge_aux(cost) {
                *aux_charged = aux_charged.saturating_add(cost);
                fileless_by_heading.insert(pending.heading.to_owned(), TracebackEntry::Ambiguous);
            }
        }
        // Strip repo_root and leading `./` (and `.\` on Windows) without allocating, then
        // check existing entries using allocation-free separator-normalized hashing/comparison.
        let stripped = strip_repo_root_cow(raw_file, repo_root);
        let trimmed = trim_leading_dot_components(stripped.as_ref(), windows_sep);
        if let Some(by_file) = exact_by_heading_file.get_mut(pending.heading) {
            stats.index_file_lookups = stats.index_file_lookups.saturating_add(1);
            if let Some(existing) = by_file.lookup_existing_mut(trimmed, windows_sep) {
                *existing = TracebackEntry::Ambiguous;
                return;
            }
        }
        let est_cost = std::mem::size_of::<TracebackEntry>()
            + pending.heading.len()
            + trimmed.len().saturating_mul(2)
            + pending.message.len()
            + 48;
        if !bucket.try_charge_aux(est_cost) {
            return;
        }
        let norm_owned = if windows_sep && trimmed.contains('\\') {
            trimmed.replace('\\', "/")
        } else {
            trimmed.to_owned()
        };
        let by_file = exact_by_heading_file
            .entry(pending.heading.to_owned())
            .or_default();
        if let Some(existing) = by_file.lookup_existing_mut(&norm_owned, windows_sep) {
            bucket.release_aux(est_cost);
            *existing = TracebackEntry::Ambiguous;
        } else {
            *aux_charged = aux_charged.saturating_add(est_cost);
            by_file.insert_unique(
                norm_owned.clone(),
                PytestTracebackLoc {
                    file: Some(norm_owned),
                    line: pending.line,
                    message: pending.message.to_owned(),
                },
                windows_sep,
            );
        }
    } else if let Some(existing) = fileless_by_heading.get_mut(pending.heading) {
        *existing = TracebackEntry::Ambiguous;
    } else {
        let cost = std::mem::size_of::<TracebackEntry>()
            + pending.heading.len()
            + pending.message.len()
            + 48;
        if bucket.try_charge_aux(cost) {
            *aux_charged = aux_charged.saturating_add(cost);
            fileless_by_heading.insert(
                pending.heading.to_owned(),
                TracebackEntry::Unique(PytestTracebackLoc {
                    file: None,
                    line: pending.line,
                    message: pending.message.to_owned(),
                }),
            );
        }
    }
}

fn parse_pytest_text_output_inner(
    combined: &str,
    repo_root: Option<&Path>,
    bucket: &mut ParsedBucket,
) -> PytestTextParseStats {
    parse_pytest_text_output_inner_with_sep(combined, repo_root, bucket, cfg!(windows))
}

fn parse_pytest_text_output_inner_with_sep(
    combined: &str,
    repo_root: Option<&Path>,
    bucket: &mut ParsedBucket,
    windows_sep: bool,
) -> PytestTextParseStats {
    let mut exact_by_heading_file: BTreeMap<String, HeadingFileIndex> = BTreeMap::new();
    let mut fileless_by_heading: BTreeMap<String, TracebackEntry> = BTreeMap::new();
    let mut aux_charged = 0usize;
    let mut current_block: Option<PendingTraceback<'_>> = None;
    let mut stats = PytestTextParseStats::default();

    for raw_line in combined.lines() {
        let trimmed = raw_line.trim();
        if trimmed.starts_with("___") && trimmed.ends_with("___") && trimmed.contains(' ') {
            let name = trimmed.trim_matches('_').trim();
            if !name.is_empty() {
                flush_pytest_heading_block(
                    current_block.take(),
                    repo_root,
                    &mut exact_by_heading_file,
                    &mut fileless_by_heading,
                    bucket,
                    &mut aux_charged,
                    &mut stats,
                    windows_sep,
                );
                current_block = Some(PendingTraceback {
                    heading: name,
                    file_raw: None,
                    line: None,
                    message: "",
                });
                continue;
            }
        }
        if trimmed.starts_with("===") && trimmed.ends_with("===") {
            flush_pytest_heading_block(
                current_block.take(),
                repo_root,
                &mut exact_by_heading_file,
                &mut fileless_by_heading,
                bucket,
                &mut aux_charged,
                &mut stats,
                windows_sep,
            );
            continue;
        }
        if let Some(ref mut entry) = current_block {
            if let Some(rest) = trimmed.strip_prefix("E   ") {
                if entry.message.is_empty() {
                    entry.message = rest.trim();
                }
            } else if let Some((file_part, line_num, msg_part)) =
                parse_pytest_short_tb_line_borrowed(trimmed)
            {
                if entry.file_raw.is_none() {
                    entry.file_raw = Some(file_part);
                    entry.line = Some(line_num);
                } else if entry.file_raw == Some(file_part) {
                    entry.line = Some(line_num);
                }
                if entry.message.is_empty() && !msg_part.is_empty() {
                    entry.message = msg_part;
                }
            }
        }
    }
    flush_pytest_heading_block(
        current_block.take(),
        repo_root,
        &mut exact_by_heading_file,
        &mut fileless_by_heading,
        bucket,
        &mut aux_charged,
        &mut stats,
        windows_sep,
    );

    for raw_line in combined.lines() {
        let trimmed = raw_line.trim();
        let rest = trimmed
            .strip_prefix("FAILED ")
            .or_else(|| trimmed.strip_prefix("ERROR "));
        let Some(rest) = rest else { continue };
        let (nodeid, summary_msg) = match rest.split_once(" - ") {
            Some((id, msg)) => (id.trim(), msg.trim()),
            None => (rest.trim(), ""),
        };
        if nodeid.is_empty() {
            continue;
        }
        let (suite, test) = split_pytest_nodeid(nodeid, repo_root);
        let leaf = test.rsplit("::").next().unwrap_or(test.as_str());

        let exact_entry = {
            stats.traceback_lookups = stats.traceback_lookups.saturating_add(1);
            exact_by_heading_file
                .get(&test)
                .and_then(|by_file| by_file.lookup_normalized(&suite, windows_sep))
                .or_else(|| {
                    if leaf != test {
                        stats.traceback_lookups = stats.traceback_lookups.saturating_add(1);
                        exact_by_heading_file
                            .get(leaf)
                            .and_then(|by_file| by_file.lookup_normalized(&suite, windows_sep))
                    } else {
                        None
                    }
                })
        };

        let matched = match exact_entry {
            Some(TracebackEntry::Unique(loc)) => Some(loc),
            Some(TracebackEntry::Ambiguous) => None,
            None => match fileless_by_heading.get(&test).or_else(|| {
                if leaf != test {
                    fileless_by_heading.get(leaf)
                } else {
                    None
                }
            }) {
                Some(TracebackEntry::Unique(loc)) => Some(loc),
                _ => None,
            },
        };

        let (file, line, tb_msg) = match matched {
            Some(loc) => (
                loc.file.clone().or_else(|| Some(suite.clone())),
                loc.line,
                loc.message.as_str(),
            ),
            None => (Some(suite.clone()), None, ""),
        };
        let message = if !summary_msg.is_empty() {
            summary_msg
        } else if !tb_msg.is_empty() {
            tb_msg
        } else {
            "pytest failure"
        };
        bucket.push_failure(TestFailure {
            suite,
            test,
            file,
            line,
            message: message.to_owned(),
        });
    }

    bucket.release_aux(aux_charged);
    stats
}

fn split_pytest_nodeid(nodeid: &str, repo_root: Option<&Path>) -> (String, String) {
    match nodeid.split_once("::") {
        Some((file, test)) => (normalize_diag_path(file, repo_root), test.to_owned()),
        None => (
            normalize_diag_path(nodeid, repo_root),
            "<module>".to_owned(),
        ),
    }
}

fn parse_pytest_short_tb_line_borrowed(line: &str) -> Option<(&str, u32, &str)> {
    let (file_raw, rest) = line.split_once(':')?;
    if !file_raw.ends_with(".py") {
        return None;
    }
    let (line_str, tail) = rest.split_once(':')?;
    let line_num = line_str.trim().parse::<u32>().ok()?;
    let msg = tail.trim();
    let msg_clean = if msg.starts_with("in ") { "" } else { msg };
    Some((file_raw, line_num, msg_clean))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pyright_json_handles_malformed_reversed_braces_missing_array_and_one_based_coords() {
        for bad in ["} reversed {", "plain text", "{ unclosed", "unopened }"] {
            let mut b = ParsedBucket::default();
            parse_pyright_json_into(bad, None, Stage::Compile, &mut b);
            let diags = b.diagnostics_vec();
            assert_eq!(diags.len(), 1, "expected parse error for {bad:?}");
            assert_eq!(diags[0].severity, Severity::Error);
            assert_eq!(diags[0].code.as_deref(), Some("parse-error"));
            assert!(b.has_any_errors());
        }

        let mut missing_arr = ParsedBucket::default();
        parse_pyright_json_into(
            r#"{"version":"1.1.0","summary":{"errorCount":0}}"#,
            None,
            Stage::Compile,
            &mut missing_arr,
        );
        let missing_diags = missing_arr.diagnostics_vec();
        assert_eq!(missing_diags.len(), 1);
        assert_eq!(missing_diags[0].code.as_deref(), Some("parse-error"));
        assert!(missing_arr.has_any_errors());

        let mut empty_valid = ParsedBucket::default();
        parse_pyright_json_into(
            r#"{"generalDiagnostics":[]}"#,
            None,
            Stage::Compile,
            &mut empty_valid,
        );
        assert_eq!(empty_valid.diagnostics_len(), 0);
        assert!(!empty_valid.has_any_errors());

        let report = json!({
            "generalDiagnostics": [{
                "file": "/repo/app_pkg/nodes.py",
                "severity": "error",
                "rule": "reportArgumentType",
                "message": "Argument of type \"int\" cannot be assigned to parameter \"node_id\" of type \"str\"",
                "range": {
                    "start": { "line": 18, "character": 12 },
                    "end": { "line": 18, "character": 15 }
                }
            }]
        })
        .to_string();

        let mut bucket = ParsedBucket::default();
        parse_pyright_json_into(
            &report,
            Some(Path::new("/repo")),
            Stage::Compile,
            &mut bucket,
        );
        let diags = bucket.diagnostics_vec();
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].file, "app_pkg/nodes.py");
        assert_eq!(diags[0].line, Some(19));
        assert_eq!(diags[0].col, Some(13));
        assert_eq!(diags[0].code.as_deref(), Some("reportArgumentType"));
    }

    #[test]
    fn pytest_disambiguates_duplicate_test_names_across_different_files() {
        let text = r#"
_______________________________ test_shared _______________________________
tests/test_alpha.py:12: in test_shared
    assert 1 == 2
E   assert 1 == 2
_______________________________ test_shared _______________________________
tests/test_beta.py:77: in test_shared
    assert "a" == "b"
E   assert 'a' == 'b'
=========================== short test summary info ============================
FAILED tests/test_alpha.py::test_shared - AssertionError: assert 1 == 2
FAILED tests/test_beta.py::test_shared - AssertionError: assert 'a' == 'b'
"#;
        let mut bucket = ParsedBucket::default();
        parse_pytest_output_into(text, "", None, &mut bucket);
        assert_eq!(bucket.test_failures.len(), 2);

        let alpha = bucket
            .test_failures
            .iter()
            .find(|f| f.suite == "tests/test_alpha.py")
            .unwrap();
        assert_eq!(alpha.file.as_deref(), Some("tests/test_alpha.py"));
        assert_eq!(alpha.line, Some(12));

        let beta = bucket
            .test_failures
            .iter()
            .find(|f| f.suite == "tests/test_beta.py")
            .unwrap();
        assert_eq!(beta.file.as_deref(), Some("tests/test_beta.py"));
        assert_eq!(beta.line, Some(77));
    }

    #[test]
    fn pytest_traceback_matching_scales_linearly_across_many_modules_and_marks_same_file_ambiguity()
    {
        let mut text = String::new();
        for i in 0..80u32 {
            text.push_str(&format!(
                "_______________________________ test_config _______________________________\n\
                 tests/mod_{i:03}.py:{}: in test_config\n\
                     assert False\n\
                 E   AssertionError: mod {i}\n",
                100 + i
            ));
        }
        // Two blocks with the same heading in the same file -> ambiguous (line must be None).
        text.push_str(
            "_______________________________ test_config _______________________________\n\
             tests/dup.py:11: in test_config\n\
             E   AssertionError: first\n\
             _______________________________ test_config _______________________________\n\
             tests/dup.py:22: in test_config\n\
             E   AssertionError: second\n",
        );
        text.push_str(
            "=========================== short test summary info ============================\n",
        );
        for i in 0..80u32 {
            text.push_str(&format!(
                "FAILED tests/mod_{i:03}.py::test_config - AssertionError: mod {i}\n"
            ));
        }
        text.push_str("FAILED tests/dup.py::test_config - AssertionError: dup\n");

        let mut bucket = ParsedBucket::default();
        let stats = parse_pytest_text_output_inner(&text, None, &mut bucket);
        assert_eq!(bucket.test_failures.len(), 81);
        assert_eq!(
            stats.index_flushes, 82,
            "expected 82 traceback flushes, got {}",
            stats.index_flushes
        );
        assert!(
            stats.index_file_lookups <= 82,
            "index construction must stay O(1) lookups per traceback block (<= 82), got {}",
            stats.index_file_lookups
        );
        assert_eq!(
            stats.traceback_lookups, 81,
            "expected strictly O(1) lookup per failure (81), got {}",
            stats.traceback_lookups
        );
        for i in 0..80usize {
            assert_eq!(
                bucket.test_failures[i].suite,
                format!("tests/mod_{i:03}.py")
            );
            assert_eq!(bucket.test_failures[i].line, Some(100 + i as u32));
        }
        let dup = &bucket.test_failures[80];
        assert_eq!(dup.suite, "tests/dup.py");
        assert_eq!(
            dup.line, None,
            "duplicate same-file heading must omit ambiguous line"
        );
    }

    #[test]
    fn pytest_oversized_traceback_borrows_without_exceeding_tiny_budget() {
        let huge_heading = "test_".to_owned() + &"h".repeat(32_768);
        let huge_msg = "E   AssertionError: ".to_owned() + &"m".repeat(32_768);
        let text = format!(
            "___ {huge_heading} ___\n\
             tests/test_big.py:14: in {huge_heading}\n\
             {huge_msg}\n\
             === short test summary info ===\n\
             FAILED tests/test_big.py::test_small - boom\n"
        );
        // Tiny budget cannot admit the 64 KiB traceback heading/message, so pending block must
        // stay borrowed and never allocate/charge beyond budget.
        let budget = 256;
        let mut bucket = ParsedBucket::with_budget(budget);
        let _ = parse_pytest_text_output_inner(&text, None, &mut bucket);
        assert!(
            bucket.high_water_bytes() <= budget,
            "high-water {} exceeded tiny budget {budget}",
            bucket.high_water_bytes()
        );
        assert!(bucket.has_any_errors());
    }

    #[test]
    fn pytest_tight_budget_marks_second_same_file_traceback_ambiguous_instead_of_reusing_first_line(
    ) {
        // Two matching traceback blocks for the same `(heading, file)` where only the first
        // fits the auxiliary budget (second uses a long repeated `./` path spelling + 4 KiB
        // message). The second block must normalize identically and downgrade the existing
        // entry to Ambiguous so neither summary receives line 11.
        let long_second_msg = "x".repeat(4096);
        let dotted_spelling = format!("{}tests/test_same.py", "./".repeat(64));
        let text = format!(
            "___ test_dup ___\n\
             tests/test_same.py:11: in test_dup\n\
             E   AssertionError: first\n\
             ___ test_dup ___\n\
             {dotted_spelling}:99: in test_dup\n\
             E   AssertionError: {long_second_msg}\n\
             === short test summary info ===\n\
             FAILED tests/test_same.py::test_dup - first failure\n\
             FAILED tests/test_same.py::test_dup - second failure\n"
        );
        // Budget admits the first traceback (~200 B) and both summaries, but rejects the 4 KiB
        // second traceback if it tries to allocate a new entry.
        let mut bucket = ParsedBucket::with_budget(1024);
        let _ = parse_pytest_text_output_inner(&text, None, &mut bucket);
        assert_eq!(bucket.test_failures.len(), 2);
        for fail in &bucket.test_failures {
            assert_eq!(fail.file.as_deref(), Some("tests/test_same.py"));
            assert_eq!(
                fail.line, None,
                "second same-file traceback under tight budget must downgrade entry to Ambiguous"
            );
        }
    }

    #[test]
    fn pytest_json_teardown_failure_preserves_teardown_crash_after_passing_call() {
        let json = r#"{
            "exitcode": 1,
            "tests": [
                {
                    "nodeid": "tests/test_cleanup.py::test_resource",
                    "outcome": "error",
                    "setup": { "outcome": "passed" },
                    "call": { "outcome": "passed" },
                    "teardown": {
                        "outcome": "failed",
                        "crash": {
                            "path": "/repo/tests/conftest.py",
                            "lineno": 88,
                            "message": "RuntimeError: failed to close fixture handle"
                        }
                    }
                }
            ]
        }"#;
        let mut bucket = ParsedBucket::default();
        parse_pytest_output_into(json, "", Some(Path::new("/repo")), &mut bucket);
        assert_eq!(bucket.test_failures.len(), 1);
        let f = &bucket.test_failures[0];
        assert_eq!(f.file.as_deref(), Some("tests/conftest.py"));
        assert_eq!(f.line, Some(88));
        assert_eq!(f.message, "RuntimeError: failed to close fixture handle");
    }

    #[test]
    fn pytest_windows_backslash_paths_dedup_ambiguity_and_reject_oversized_without_budget_breach() {
        // 1. Existing long key under exhausted headroom followed by:
        //    (a) an equal-length backslash miss (zero-allocation borrowed lookup returns None), and
        //    (b) an equivalent backslash + repeated `.\` spelling (zero-allocation borrowed lookup
        //        downgrades the existing entry to Ambiguous so neither summary gets line 11).
        let long_prefix_fwd = "dir/".repeat(40);
        let long_prefix_win = "dir\\".repeat(40);
        let stored_path = format!("{long_prefix_fwd}test_same.py");
        let equal_len_miss_win = format!("{long_prefix_win}test_miss.py");
        assert_eq!(stored_path.len(), equal_len_miss_win.len());
        let equiv_win_dotted = format!("{}{long_prefix_win}test_same.py", ".\\".repeat(16));

        // Direct check on `HeadingFileIndex::lookup_existing_mut` with a thread-scoped global
        // allocation counter proving zero heap allocations on both an equal-length backslash
        // miss and an equivalent backslash + repeated `.\` hit.
        let mut idx = HeadingFileIndex::default();
        idx.insert_unique(
            stored_path.clone(),
            PytestTracebackLoc {
                file: Some(stored_path.clone()),
                line: Some(11),
                message: "first".to_owned(),
            },
            true,
        );
        // Sanity check that the allocation counter observes heap allocations on this thread.
        let (_probe, probe_allocs) =
            crate::test_alloc::count_thread_allocs(|| String::from("alloc-probe"));
        assert!(
            probe_allocs >= 1,
            "thread-scoped allocation counter must detect allocations"
        );
        let (miss_found, miss_allocs) = crate::test_alloc::count_thread_allocs(|| {
            idx.lookup_existing_mut(&equal_len_miss_win, true).is_some()
        });
        assert!(!miss_found);
        assert_eq!(
            miss_allocs, 0,
            "equal-length Windows backslash lookup miss must perform 0 heap allocations, got {miss_allocs}"
        );
        let (hit_found, hit_allocs) = crate::test_alloc::count_thread_allocs(|| {
            let trimmed = trim_leading_dot_components(&equiv_win_dotted, true);
            if let Some(entry) = idx.lookup_existing_mut(trimmed, true) {
                *entry = TracebackEntry::Ambiguous;
                true
            } else {
                false
            }
        });
        assert!(hit_found);
        assert_eq!(
            hit_allocs, 0,
            "equivalent Windows backslash lookup hit + Ambiguous downgrade must perform 0 heap allocations, got {hit_allocs}"
        );
        assert!(matches!(
            idx.lookup_normalized(&stored_path, true),
            Some(TracebackEntry::Ambiguous)
        ));

        let pad_msg = "a".repeat(1500);
        let text = format!(
            "___ test_win ___\n\
             {stored_path}:11: in test_win\n\
             E   AssertionError: {pad_msg}\n\
             ___ test_win ___\n\
             {equal_len_miss_win}:55: in test_win\n\
             E   AssertionError: {pad_msg}\n\
             ___ test_win ___\n\
             {equiv_win_dotted}:99: in test_win\n\
             E   AssertionError: {pad_msg}\n\
             === short test summary info ===\n\
             FAILED {stored_path}::test_win - first\n\
             FAILED {stored_path}::test_win - second\n"
        );
        // Budget (3200 B) admits the first long entry (~2050 B), leaves ~1150 B headroom
        // (insufficient for the ~2050 B equal-length miss entry), and still fits both short
        // summary TestFailure records (~924 B) while the index stays live.
        let exhausted_budget = 3200;
        let mut bucket = ParsedBucket::with_budget(exhausted_budget);
        let _ = parse_pytest_text_output_inner_with_sep(&text, None, &mut bucket, true);
        assert!(bucket.high_water_bytes() <= exhausted_budget);
        assert_eq!(bucket.test_failures.len(), 2);
        for fail in &bucket.test_failures {
            assert_eq!(fail.line, None);
        }

        // 2. Oversized backslash path under a tiny budget fails admission without allocating.
        let huge_win_path = format!("a\\{}\\test_big.py", "d\\".repeat(16_384));
        let huge_text = format!(
            "___ test_big ___\n\
             {huge_win_path}:14: in test_big\n\
             E   AssertionError: boom\n\
             === short test summary info ===\n\
             FAILED tests/test_small.py::test_small - boom\n"
        );
        let tiny_budget = 256;
        let mut tiny = ParsedBucket::with_budget(tiny_budget);
        let _ = parse_pytest_text_output_inner_with_sep(&huge_text, None, &mut tiny, true);
        assert!(tiny.high_water_bytes() <= tiny_budget);
        assert!(tiny.has_any_errors());
    }
}
