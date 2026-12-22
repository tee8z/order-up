//! Domain models, deterministic deduplication, and strict byte-budget compaction
//! for `order-up check` structured diagnostics (`LAB-379`).

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};

/// Maximum stdout/stderr bytes retained per subprocess stream (16 MiB).
pub const DEFAULT_MAX_SUBPROCESS_BYTES: usize = 16 * 1024 * 1024;
/// Default aggregate retained-byte budget during parsing before report compaction (4 MiB).
pub const DEFAULT_MAX_PARSE_RETAINED_BYTES: usize = 4 * 1024 * 1024;
/// Default serialized report byte budget (32 KiB) so agents receive structured records
/// instead of raw truncated shell logs.
pub const DEFAULT_MAX_REPORT_BYTES: usize = 32 * 1024;
/// Minimum allowed serialized report byte budget (512 bytes).
pub const MIN_REPORT_BYTES: usize = 512;
/// Default maximum items per category (`diagnostics` and `test_failures`).
pub const DEFAULT_MAX_ITEMS: usize = 50;
/// Maximum allowed items per category.
pub const MAX_ITEMS_LIMIT: usize = 500;
/// Default per-stage wall-clock timeout in seconds.
pub const DEFAULT_TIMEOUT_SECS: u64 = 120;
/// Maximum diagnostic message characters retained per displayed record.
pub const MAX_MESSAGE_CHARS: usize = 400;
/// Maximum suggested-fix characters retained per displayed record.
pub const MAX_SUGGESTION_CHARS: usize = 240;

/// Supported polyglot project ecosystems.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ecosystem {
    Rust,
    TypeScript,
    Python,
    Go,
}

impl Ecosystem {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rust => "rust",
            Self::TypeScript => "typescript",
            Self::Python => "python",
            Self::Go => "go",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "rust" | "cargo" | "rs" => Some(Self::Rust),
            "typescript" | "ts" | "js" | "node" => Some(Self::TypeScript),
            "python" | "py" => Some(Self::Python),
            "go" | "golang" => Some(Self::Go),
            _ => None,
        }
    }
}

/// Ordered verification stage (`Check` edited files -> `Compile` downstream -> `Test` suites).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Check,
    Compile,
    Test,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Check => "check",
            Self::Compile => "compile",
            Self::Test => "test",
        }
    }

    pub fn parse_stage(raw: &str) -> Option<Self> {
        match raw {
            "check" => Some(Self::Check),
            "compile" => Some(Self::Compile),
            "test" => Some(Self::Test),
            _ => None,
        }
    }
}

/// Target stage progression requested by a caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StageTarget {
    Check,
    Compile,
    #[default]
    All,
}

impl StageTarget {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "check" => Some(Self::Check),
            "compile" => Some(Self::Compile),
            "test" | "all" => Some(Self::All),
            _ => None,
        }
    }

    pub fn stages(self) -> &'static [Stage] {
        match self {
            Self::Check => &[Stage::Check],
            Self::Compile => &[Stage::Check, Stage::Compile],
            Self::All => &[Stage::Check, Stage::Compile, Stage::Test],
        }
    }
}

/// Diagnostic severity level ordered `Error > Warning > Note`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Error,
    Warning,
    Note,
}

impl Severity {
    pub fn rank(self) -> u8 {
        match self {
            Self::Error => 3,
            Self::Warning => 2,
            Self::Note => 1,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warning => "warning",
            Self::Note => "note",
        }
    }
}

/// Normalized compiler, typechecker, or linter diagnostic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeDiagnostic {
    pub file: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub col: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_line: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_col: Option<u32>,
    pub severity: Severity,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggested_fix: Option<String>,
    pub in_edited_files: bool,
    pub stage: Stage,
}

impl CodeDiagnostic {
    pub fn approx_heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.file.capacity())
            .saturating_add(self.code.as_ref().map_or(0, String::capacity))
            .saturating_add(self.message.capacity())
            .saturating_add(self.suggested_fix.as_ref().map_or(0, String::capacity))
    }
}

/// Normalized test failure summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestFailure {
    pub suite: String,
    pub test: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    pub message: String,
}

impl TestFailure {
    /// Owned string heap capacity excluding the struct slot stored inside `Vec<TestFailure>`.
    pub fn payload_heap_bytes(&self) -> usize {
        self.suite
            .capacity()
            .saturating_add(self.test.capacity())
            .saturating_add(self.file.as_ref().map_or(0, String::capacity))
            .saturating_add(self.message.capacity())
    }

    pub fn approx_heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.payload_heap_bytes())
    }
}

/// Execution metadata for one stage run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageSummary {
    pub stage: Stage,
    pub passed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub command: Vec<String>,
    pub duration_ms: u64,
    pub diagnostics_total: usize,
    pub test_failures_total: usize,
}

/// Compact, deduplicated, strictly byte-budgeted diagnostics report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckReport {
    pub ecosystem: Ecosystem,
    pub passed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed_stage: Option<Stage>,
    pub stages: Vec<StageSummary>,
    pub diagnostics: Vec<CodeDiagnostic>,
    pub test_failures: Vec<TestFailure>,
    pub truncated_diagnostics: usize,
    pub truncated_test_failures: usize,
    pub raw_output_bytes_truncated: bool,
}

impl CheckReport {
    /// Serialize as one compact JSON line (including trailing `\n`).
    pub fn to_json_line(&self) -> anyhow::Result<String> {
        let mut s = serde_json::to_string(self)?;
        s.push('\n');
        Ok(s)
    }

    /// Render a concise, agent-friendly plain-text view strictly bounded to `max_bytes`.
    pub fn render_compact_text_bounded(&self, max_bytes: usize) -> String {
        if max_bytes == 0 {
            return String::new();
        }
        let full = self.render_compact_text();
        if full.len() <= max_bytes {
            return full;
        }
        let suffix = "\n... output truncated by byte budget\n";
        if max_bytes <= suffix.len() {
            return utf8_prefix_within_bytes(&full, max_bytes).to_owned();
        }
        let prefix_budget = max_bytes - suffix.len();
        let prefix = utf8_prefix_within_bytes(&full, prefix_budget);
        let mut out = String::with_capacity(prefix.len() + suffix.len());
        out.push_str(prefix);
        out.push_str(suffix);
        out
    }

    /// Render a concise, agent-friendly plain-text view of this structured report.
    pub fn render_compact_text(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "ecosystem={} status={}",
            self.ecosystem.as_str(),
            if self.passed { "pass" } else { "fail" }
        ));
        if let Some(stage) = self.failed_stage {
            out.push_str(&format!(" failed_stage={}", stage.as_str()));
        }
        out.push('\n');

        for s in &self.stages {
            out.push_str(&format!(
                "stage={} ok={} exit={} diags={} test_failures={} ms={}\n",
                s.stage.as_str(),
                s.passed,
                s.exit_code
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| if s.timed_out { "timeout" } else { "-" }.to_owned()),
                s.diagnostics_total,
                s.test_failures_total,
                s.duration_ms
            ));
        }

        for d in &self.diagnostics {
            let loc = match (d.line, d.col) {
                (Some(l), Some(c)) => format!("{}:{l}:{c}", d.file),
                (Some(l), None) => format!("{}:{l}", d.file),
                _ => d.file.clone(),
            };
            let code = d
                .code
                .as_deref()
                .map(|c| format!("[{c}] "))
                .unwrap_or_default();
            let edited = if d.in_edited_files { "*" } else { "" };
            out.push_str(&format!(
                "{edited}{} {loc}: {code}{}\n",
                d.severity.as_str(),
                d.message
            ));
            if let Some(fix) = &d.suggested_fix {
                out.push_str(&format!("  fix: {fix}\n"));
            }
        }
        if self.truncated_diagnostics > 0 {
            out.push_str(&format!(
                "... {} more diagnostics omitted by budget\n",
                self.truncated_diagnostics
            ));
        }

        for f in &self.test_failures {
            let loc = match (&f.file, f.line) {
                (Some(file), Some(l)) => format!(" ({file}:{l})"),
                (Some(file), None) => format!(" ({file})"),
                _ => String::new(),
            };
            out.push_str(&format!(
                "FAIL {}::{}{loc}: {}\n",
                f.suite, f.test, f.message
            ));
        }
        if self.truncated_test_failures > 0 {
            out.push_str(&format!(
                "... {} more test failures omitted by budget\n",
                self.truncated_test_failures
            ));
        }
        out
    }
}

fn utf8_prefix_within_bytes(s: &str, max_bytes: usize) -> &str {
    let mut end = 0usize;
    for (idx, ch) in s.char_indices() {
        let next = idx + ch.len_utf8();
        if next > max_bytes {
            break;
        }
        end = next;
    }
    &s[..end]
}

/// Deduplicate on unclipped full message text, deterministically merge ranges and
/// suggestions, clip display fields, and compact envelope + items so serialized JSON
/// (including its trailing `\n`) never exceeds `max_bytes`.
#[allow(clippy::too_many_arguments)]
pub fn finalize_report(
    ecosystem: Ecosystem,
    passed: bool,
    failed_stage: Option<Stage>,
    stages: Vec<StageSummary>,
    raw_diagnostics: Vec<CodeDiagnostic>,
    raw_test_failures: Vec<TestFailure>,
    dropped_diagnostics_during_parse: usize,
    dropped_failures_during_parse: usize,
    edited_files: &BTreeSet<String>,
    raw_output_bytes_truncated: bool,
    max_items: usize,
    max_bytes: usize,
) -> CheckReport {
    let clamped_items = max_items.clamp(1, MAX_ITEMS_LIMIT);
    let clamped_bytes = max_bytes.max(MIN_REPORT_BYTES);
    // Reserve 1 byte for the trailing newline printed by CLI stdout.
    let wire_budget = clamped_bytes.saturating_sub(1);

    // 1. Deduplicate diagnostics using FULL unclipped message text before display clipping.
    type DiagKey = (String, Option<u32>, Option<u32>, u8, Option<String>, String);
    let mut diag_map: BTreeMap<DiagKey, CodeDiagnostic> = BTreeMap::new();
    for mut d in raw_diagnostics {
        let full_msg = d.message.trim().to_owned();
        d.suggested_fix = d
            .suggested_fix
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        if edited_files.contains(&d.file) {
            d.in_edited_files = true;
        }
        let key: DiagKey = (
            d.file.clone(),
            d.line,
            d.col,
            d.severity.rank(),
            d.code.clone(),
            full_msg.clone(),
        );
        d.message = full_msg;
        diag_map
            .entry(key)
            .and_modify(|existing| {
                existing.in_edited_files |= d.in_edited_files;
                if d.stage < existing.stage {
                    existing.stage = d.stage;
                }
                // Deterministic, order-independent end-range merge: prefer populated, then
                // smaller `(end_line, end_col)`.
                let cur_end = (
                    existing.end_line.is_some(),
                    existing.end_col.is_some(),
                    Reverse(existing.end_line.unwrap_or(0)),
                    Reverse(existing.end_col.unwrap_or(0)),
                );
                let inc_end = (
                    d.end_line.is_some(),
                    d.end_col.is_some(),
                    Reverse(d.end_line.unwrap_or(0)),
                    Reverse(d.end_col.unwrap_or(0)),
                );
                if inc_end > cur_end {
                    existing.end_line = d.end_line;
                    existing.end_col = d.end_col;
                }
                match (&existing.suggested_fix, &d.suggested_fix) {
                    (None, Some(_)) => existing.suggested_fix = d.suggested_fix.clone(),
                    (Some(cur), Some(inc))
                        if (inc.len(), Reverse(inc.as_str()))
                            > (cur.len(), Reverse(cur.as_str())) =>
                    {
                        existing.suggested_fix = Some(inc.clone());
                    }
                    _ => {}
                }
            })
            .or_insert(d);
    }

    let mut all_diags: Vec<CodeDiagnostic> = diag_map
        .into_values()
        .map(|mut d| {
            d.message = clip_chars(&d.message, MAX_MESSAGE_CHARS);
            d.suggested_fix = d
                .suggested_fix
                .map(|s| clip_chars(&s, MAX_SUGGESTION_CHARS))
                .filter(|s| !s.is_empty());
            d
        })
        .collect();
    all_diags.sort_by(|a, b| {
        (
            Reverse(a.in_edited_files),
            Reverse(a.severity.rank()),
            a.stage,
            a.file.as_str(),
            a.line.unwrap_or(u32::MAX),
            a.col.unwrap_or(u32::MAX),
            a.code.as_deref().unwrap_or(""),
            a.message.as_str(),
        )
            .cmp(&(
                Reverse(b.in_edited_files),
                Reverse(b.severity.rank()),
                b.stage,
                b.file.as_str(),
                b.line.unwrap_or(u32::MAX),
                b.col.unwrap_or(u32::MAX),
                b.code.as_deref().unwrap_or(""),
                b.message.as_str(),
            ))
    });

    // 2. Deduplicate test failures on FULL unclipped message before display clipping.
    type FailKey = (String, String, Option<String>, Option<u32>, String);
    let mut fail_map: BTreeMap<FailKey, TestFailure> = BTreeMap::new();
    for mut f in raw_test_failures {
        let full_msg = f.message.trim().to_owned();
        let key: FailKey = (
            f.suite.clone(),
            f.test.clone(),
            f.file.clone(),
            f.line,
            full_msg.clone(),
        );
        f.message = full_msg;
        fail_map.entry(key).or_insert(f);
    }
    let all_fails: Vec<TestFailure> = fail_map
        .into_values()
        .map(|mut f| {
            f.message = clip_chars(&f.message, MAX_MESSAGE_CHARS);
            f
        })
        .collect();

    let total_diags = all_diags
        .len()
        .saturating_add(dropped_diagnostics_during_parse);
    let total_fails = all_fails
        .len()
        .saturating_add(dropped_failures_during_parse);

    let mut diags: Vec<CodeDiagnostic> = all_diags.into_iter().take(clamped_items).collect();
    let mut fails: Vec<TestFailure> = all_fails.into_iter().take(clamped_items).collect();

    // 3. Budget the envelope + stage summaries FIRST (compacting stage command metadata if needed).
    let mut report = CheckReport {
        ecosystem,
        passed,
        failed_stage,
        stages,
        diagnostics: Vec::new(),
        test_failures: Vec::new(),
        truncated_diagnostics: total_diags,
        truncated_test_failures: total_fails,
        raw_output_bytes_truncated,
    };
    compact_envelope_to_budget(&mut report, wire_budget);

    // 4. Add highest-priority diagnostics and test failures while staying within `wire_budget`.
    let mut kept_diags = Vec::new();
    for d in diags.drain(..) {
        kept_diags.push(d);
        report.diagnostics = kept_diags.clone();
        report.truncated_diagnostics = total_diags.saturating_sub(kept_diags.len());
        let size = serde_json::to_vec(&report).map_or(usize::MAX, |v| v.len());
        if size > wire_budget {
            kept_diags.pop();
            report.diagnostics = kept_diags.clone();
            report.truncated_diagnostics = total_diags.saturating_sub(kept_diags.len());
            break;
        }
    }

    let mut kept_fails = Vec::new();
    for f in fails.drain(..) {
        kept_fails.push(f);
        report.test_failures = kept_fails.clone();
        report.truncated_test_failures = total_fails.saturating_sub(kept_fails.len());
        let size = serde_json::to_vec(&report).map_or(usize::MAX, |v| v.len());
        if size > wire_budget {
            kept_fails.pop();
            report.test_failures = kept_fails.clone();
            report.truncated_test_failures = total_fails.saturating_sub(kept_fails.len());
            break;
        }
    }

    report
}

fn compact_envelope_to_budget(report: &mut CheckReport, wire_budget: usize) {
    let fits = |r: &CheckReport| serde_json::to_vec(r).is_ok_and(|v| v.len() <= wire_budget);
    if fits(report) {
        return;
    }
    // Step 1: clip long individual command arguments.
    for s in &mut report.stages {
        for arg in &mut s.command {
            if arg.chars().count() > 32 {
                *arg = clip_chars(arg, 32);
            }
        }
    }
    if fits(report) {
        return;
    }
    // Step 2: collapse each stage's command argv to `[program, "..."]`.
    for s in &mut report.stages {
        if s.command.len() > 2 {
            let prog = s.command[0].clone();
            s.command = vec![prog, "...".to_owned()];
        }
    }
    if fits(report) {
        return;
    }
    // Step 3: drop command argv vectors altogether if budget is extremely tight.
    for s in &mut report.stages {
        s.command.clear();
    }
    if fits(report) {
        return;
    }
    // Step 4: if even command-less stage entries exceed the minimum budget, drop
    // passing stages first (preserving any failing stage), then oldest stages until
    // the serialized envelope fits strictly within `wire_budget`.
    while !fits(report) && !report.stages.is_empty() {
        if let Some(pos) = report.stages.iter().position(|s| s.passed) {
            report.stages.remove(pos);
        } else {
            report.stages.remove(0);
        }
    }
}

/// Strip repeated leading `./` (and on Windows-style paths, `.\`) components without allocating.
pub(crate) fn trim_leading_dot_components(mut s: &str, windows_sep: bool) -> &str {
    loop {
        if let Some(rest) = s.strip_prefix("./") {
            s = rest;
        } else if windows_sep {
            if let Some(rest) = s.strip_prefix(".\\") {
                s = rest;
            } else {
                return s;
            }
        } else {
            return s;
        }
    }
}

/// Normalize Windows separators (`\` -> `/`) with leading dot-components already stripped in-place
/// (zero allocation when no backslash is present, and at most one allocation when `\` exists).
#[cfg(any(windows, test))]
pub(crate) fn normalize_windows_sep_and_dot_cow<'a>(
    s: std::borrow::Cow<'a, str>,
) -> std::borrow::Cow<'a, str> {
    use std::borrow::Cow;
    match s {
        Cow::Borrowed(b) => {
            let trimmed = trim_leading_dot_components(b, true);
            if trimmed.contains('\\') {
                Cow::Owned(trimmed.replace('\\', "/"))
            } else {
                Cow::Borrowed(trimmed)
            }
        }
        Cow::Owned(o) => {
            let trimmed = trim_leading_dot_components(&o, true);
            if trimmed.contains('\\') {
                Cow::Owned(trimmed.replace('\\', "/"))
            } else if trimmed.len() == o.len() {
                Cow::Owned(o)
            } else {
                Cow::Owned(trimmed.to_owned())
            }
        }
    }
}

/// Borrowed-when-possible prefix stripping relative to `repo_root` without separator conversion.
pub(crate) fn strip_repo_root_cow<'a>(
    raw: &'a str,
    repo_root: Option<&Path>,
) -> std::borrow::Cow<'a, str> {
    use std::borrow::Cow;

    if raw.is_empty() {
        return Cow::Borrowed("<unknown>");
    }
    let path = Path::new(raw);
    if let Some(root) = repo_root {
        if let Ok(rel) = path.strip_prefix(root) {
            match rel.to_str() {
                Some(s) => Cow::Borrowed(s),
                None => Cow::Owned(rel.to_string_lossy().into_owned()),
            }
        } else if let Ok(canon_root) = std::fs::canonicalize(root) {
            if let Ok(rel) = path.strip_prefix(&canon_root) {
                match rel.to_str() {
                    Some(s) => Cow::Borrowed(s),
                    None => Cow::Owned(rel.to_string_lossy().into_owned()),
                }
            } else {
                Cow::Borrowed(raw)
            }
        } else {
            Cow::Borrowed(raw)
        }
    } else {
        Cow::Borrowed(raw)
    }
}

/// Borrowed-when-possible path normalization relative to `repo_root`, preserving Unix
/// filename characters (no whitespace trimming or backslash rewriting on Unix).
pub fn normalize_diag_path_cow<'a>(
    raw: &'a str,
    repo_root: Option<&Path>,
) -> std::borrow::Cow<'a, str> {
    use std::borrow::Cow;

    let stripped = strip_repo_root_cow(raw, repo_root);

    #[cfg(windows)]
    {
        normalize_windows_sep_and_dot_cow(stripped)
    }
    #[cfg(not(windows))]
    {
        match stripped {
            Cow::Borrowed(s) => Cow::Borrowed(trim_leading_dot_components(s, false)),
            Cow::Owned(o) => {
                let trimmed = trim_leading_dot_components(&o, false);
                if trimmed.len() == o.len() {
                    Cow::Owned(o)
                } else {
                    Cow::Owned(trimmed.to_owned())
                }
            }
        }
    }
}

/// Normalize a diagnostic path relative to `repo_root` when possible, preserving
/// Unix filename characters (no whitespace trimming or backslash rewriting on Unix).
pub fn normalize_diag_path(raw: &str, repo_root: Option<&Path>) -> String {
    normalize_diag_path_cow(raw, repo_root).into_owned()
}

pub fn clip_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(3)).collect();
    out.push_str("...");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedup_is_order_independent_and_preserves_messages_differing_beyond_display_limit() {
        let prefix = "x".repeat(MAX_MESSAGE_CHARS + 20);
        let msg_a = format!("{prefix}_A");
        let msg_b = format!("{prefix}_B");

        let make_diag = |end_line: Option<u32>, end_col: Option<u32>, msg: &str| CodeDiagnostic {
            file: "src/lib.rs".to_owned(),
            line: Some(10),
            col: Some(2),
            end_line,
            end_col,
            severity: Severity::Error,
            code: Some("E0308".to_owned()),
            message: msg.to_owned(),
            suggested_fix: None,
            in_edited_files: false,
            stage: Stage::Compile,
        };

        let edited = BTreeSet::new();
        let fwd = finalize_report(
            Ecosystem::Rust,
            false,
            Some(Stage::Compile),
            vec![],
            vec![
                make_diag(Some(12), Some(8), &msg_a),
                make_diag(Some(10), Some(5), &msg_a),
                make_diag(Some(10), Some(5), &msg_b),
            ],
            vec![],
            0,
            0,
            &edited,
            false,
            50,
            32 * 1024,
        );
        let rev = finalize_report(
            Ecosystem::Rust,
            false,
            Some(Stage::Compile),
            vec![],
            vec![
                make_diag(Some(10), Some(5), &msg_b),
                make_diag(Some(10), Some(5), &msg_a),
                make_diag(Some(12), Some(8), &msg_a),
            ],
            vec![],
            0,
            0,
            &edited,
            false,
            50,
            32 * 1024,
        );

        assert_eq!(fwd, rev, "deduplication must be order-independent");
        // Distinct long messages differing after MAX_MESSAGE_CHARS must NOT collapse!
        assert_eq!(fwd.diagnostics.len(), 2);
        // Smaller `(end_line, end_col)` deterministically wins in both orders.
        assert_eq!(fwd.diagnostics[0].end_line, Some(10));
        assert_eq!(fwd.diagnostics[0].end_col, Some(5));
    }

    #[test]
    fn compact_text_bounded_strictly_honors_zero_tiny_and_multibyte_budgets() {
        let report = finalize_report(
            Ecosystem::Rust,
            false,
            Some(Stage::Check),
            vec![],
            vec![CodeDiagnostic {
                file: "src/🦀.rs".to_owned(),
                line: Some(1),
                col: Some(1),
                end_line: None,
                end_col: None,
                severity: Severity::Error,
                code: Some("E1".to_owned()),
                message: "héllo 🦀 world".to_owned(),
                suggested_fix: None,
                in_edited_files: true,
                stage: Stage::Check,
            }],
            vec![],
            0,
            0,
            &BTreeSet::new(),
            false,
            10,
            32 * 1024,
        );

        for budget in [0usize, 1, 5, 10, 20, 35, 50, 65] {
            let rendered = report.render_compact_text_bounded(budget);
            assert!(
                rendered.len() <= budget,
                "budget {budget} exceeded: got {} bytes ({rendered:?})",
                rendered.len()
            );
        }
        assert_eq!(report.render_compact_text_bounded(0), "");
    }

    #[test]
    fn envelope_compaction_honors_max_bytes_with_three_stages_and_long_argv() {
        let long_filter = "f".repeat(400);
        let stages = vec![
            StageSummary {
                stage: Stage::Check,
                passed: true,
                exit_code: Some(0),
                timed_out: false,
                command: vec!["cargo".to_owned(), "check".to_owned(), long_filter.clone()],
                duration_ms: 10,
                diagnostics_total: 0,
                test_failures_total: 0,
            },
            StageSummary {
                stage: Stage::Compile,
                passed: true,
                exit_code: Some(0),
                timed_out: false,
                command: vec!["cargo".to_owned(), "check".to_owned(), "--tests".to_owned()],
                duration_ms: 20,
                diagnostics_total: 0,
                test_failures_total: 0,
            },
            StageSummary {
                stage: Stage::Test,
                passed: true,
                exit_code: Some(0),
                timed_out: false,
                command: vec!["cargo".to_owned(), "test".to_owned(), long_filter],
                duration_ms: 30,
                diagnostics_total: 0,
                test_failures_total: 0,
            },
        ];
        let report = finalize_report(
            Ecosystem::Rust,
            true,
            None,
            stages.clone(),
            vec![],
            vec![],
            0,
            0,
            &BTreeSet::new(),
            false,
            50,
            MIN_REPORT_BYTES,
        );
        let wire = report.to_json_line().unwrap();
        assert!(
            wire.len() <= MIN_REPORT_BYTES,
            "3-stage report with long argv exceeded {} bytes: got {}",
            MIN_REPORT_BYTES,
            wire.len()
        );

        // At 768 bytes, all 3 stages survive with compacted commands and still stay strictly within budget.
        let report_768 = finalize_report(
            Ecosystem::Rust,
            true,
            None,
            stages.clone(),
            vec![],
            vec![],
            0,
            0,
            &BTreeSet::new(),
            false,
            50,
            768,
        );
        let wire_768 = report_768.to_json_line().unwrap();
        assert!(wire_768.len() <= 768, "got {}", wire_768.len());
        assert_eq!(report_768.stages.len(), 3);

        // When stage 3 fails under MIN_REPORT_BYTES, passing stages are dropped first so the failing stage survives.
        let mut failing_stages = stages;
        failing_stages[2].passed = false;
        failing_stages[2].exit_code = Some(101);
        let fail_report = finalize_report(
            Ecosystem::Rust,
            false,
            Some(Stage::Test),
            failing_stages,
            vec![],
            vec![],
            0,
            0,
            &BTreeSet::new(),
            false,
            50,
            MIN_REPORT_BYTES,
        );
        let fail_wire = fail_report.to_json_line().unwrap();
        assert!(
            fail_wire.len() <= MIN_REPORT_BYTES,
            "got {}",
            fail_wire.len()
        );
        assert!(
            fail_report
                .stages
                .iter()
                .any(|s| s.stage == Stage::Test && !s.passed),
            "failing stage should be preserved ahead of passing stages"
        );
    }

    #[cfg(unix)]
    #[test]
    fn normalize_diag_path_cow_borrows_canonical_suffix_under_symlink_repo_root() {
        use std::borrow::Cow;

        let dir = tempfile::tempdir().unwrap();
        let real_root = dir.path().join("real-repo");
        std::fs::create_dir_all(&real_root).unwrap();
        let symlink_root = dir.path().join("link-repo");
        std::os::unix::fs::symlink(&real_root, &symlink_root).unwrap();

        let canon_root = std::fs::canonicalize(&real_root).unwrap();
        let input = format!("{}/././src/lib.rs", canon_root.display());
        let norm = normalize_diag_path_cow(&input, Some(&symlink_root));
        assert!(
            matches!(norm, Cow::Borrowed("src/lib.rs")),
            "canonical-prefix branch must return Cow::Borrowed without copying, got: {norm:?}"
        );
    }

    #[test]
    fn normalize_windows_separators_before_stripping_leading_dot_components() {
        use std::borrow::Cow;

        for spelling in [
            r".\tests\a.py",
            r".\.\tests\a.py",
            r"tests\a.py",
            "./tests/a.py",
            "tests/a.py",
        ] {
            let norm = normalize_windows_sep_and_dot_cow(Cow::Borrowed(spelling));
            assert_eq!(
                norm.as_ref(),
                "tests/a.py",
                "Windows normalization mismatch for `{spelling}`"
            );
        }
    }
}
