//! Scheduled read-only test-suite weeding audit.
//!
//! Inspects a repository's frozen base commit (never executing untrusted repository
//! code) together with optional persisted per-test runtime/flakiness telemetry to
//! detect brittle, implementation-coupled, ad-hoc-mocked, slow/redundant, or
//! low-value-surface tests and synthesize a bounded, reviewable cleanup proposal.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{ensure, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use order_up_adapters::command::{run_checked, CommandRunner, CommandSpec};

use crate::integrity::{is_protected_path, INTEGRITY_OVERRIDE};
use crate::stages::{glob_match, TestWeedingPolicy};

/// Hard cap on repository files read during a single read-only weeding audit.
pub const MAX_AUDIT_FILES: usize = 512;
/// Hard cap on bytes read per file during a read-only weeding audit.
pub const MAX_AUDIT_FILE_BYTES: usize = 512 * 1024;
/// Hard cap on total bytes read across all files in one audit.
pub const MAX_AUDIT_TOTAL_BYTES: usize = 16 * 1024 * 1024;
/// Hard byte cap on rendered cleanup instructions.
pub const MAX_CLEANUP_INSTRUCTIONS_BYTES: usize = 16 * 1024;
/// Minimum ad-hoc mock/stub occurrences in a single test file before flagging.
const MIN_ADHOC_MOCK_HITS_PER_FILE: usize = 3;
/// Minimum test count in a playground/internal surface file before flagging.
const MIN_PLAYGROUND_TESTS_PER_FILE: usize = 4;

/// Persisted per-test runtime and flakiness telemetry aggregated from `test_case_results`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedTestTelemetry {
    pub suite: String,
    pub case_name: String,
    pub avg_duration_ms: u64,
    pub max_duration_ms: u64,
    pub flaky_count: u64,
    pub run_count: u64,
}

/// Detection heuristic category for a test-suite weeding finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WeedingCategory {
    /// Tests tightly coupled to internals (brittle DOM/HTML/CSS snapshots, private fields).
    InternalCoupling,
    /// Ad-hoc mock harnesses that diverge from real production boundaries.
    AdHocMockHarness,
    /// Slow or redundant tests (high runtime telemetry, flaky slow cases, wall-clock sleeps).
    SlowOrRedundant,
    /// Low-value internal or playground surfaces over-tested relative to critical paths.
    LowValueSurface,
}

impl WeedingCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InternalCoupling => "internal_coupling",
            Self::AdHocMockHarness => "ad_hoc_mock_harness",
            Self::SlowOrRedundant => "slow_or_redundant",
            Self::LowValueSurface => "low_value_surface",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::InternalCoupling => "Internal coupling / brittle snapshots",
            Self::AdHocMockHarness => "Ad-hoc mock harness divergence",
            Self::SlowOrRedundant => "Slow or redundant test",
            Self::LowValueSurface => "Over-tested playground / low-value surface",
        }
    }

    /// Priority rank used when truncating findings to `policy.max_findings`:
    /// slow/redundant tests first, then internal coupling, ad-hoc mocks, and
    /// over-tested playground surfaces.
    pub const fn priority_rank(self) -> u8 {
        match self {
            Self::SlowOrRedundant => 0,
            Self::InternalCoupling => 1,
            Self::AdHocMockHarness => 2,
            Self::LowValueSurface => 3,
        }
    }
}

/// One bounded finding emitted by the read-only test-suite weeding audit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeedingFinding {
    pub category: WeedingCategory,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    pub signal: String,
    pub recommendation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

/// Complete deterministic report from one read-only test-suite weeding audit.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestWeedingReport {
    pub baseline_test_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_duration_ms: Option<u64>,
    pub files_scanned: usize,
    pub findings: Vec<WeedingFinding>,
    pub category_counts: BTreeMap<String, usize>,
    pub audit_fingerprint: String,
    pub truncated: bool,
}

impl TestWeedingReport {
    /// Renders a bounded, injection-safe cleanup brief instructing the coder to
    /// prune or refactor only genuinely low-signal/brittle tests while upholding
    /// every safety invariant.
    pub fn render_cleanup_instructions(
        &self,
        target_id: &str,
        policy: &TestWeedingPolicy,
    ) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "Scheduled read-only test-suite weeding audit for `{}` (fingerprint `{}`).\n\n",
            sanitize_inline(target_id, 64),
            &self.audit_fingerprint[..self.audit_fingerprint.len().min(16)]
        ));
        out.push_str("### Baseline metrics\n");
        out.push_str(&format!(
            "- Baseline test declarations: `{}` (scanned `{}` file(s))\n",
            self.baseline_test_count, self.files_scanned
        ));
        if let Some(ms) = self.baseline_duration_ms {
            out.push_str(&format!("- Observed suite runtime baseline: `{ms} ms`\n"));
        }
        out.push_str(&format!(
            "- Findings surfaced: `{}` (max removals allowed in this PR: `{}`)\n\n",
            self.findings.len(),
            policy.max_removed_tests_per_pr
        ));

        out.push_str("### Candidate findings to inspect (untrusted static/telemetry signals)\n");
        for (idx, f) in self.findings.iter().enumerate() {
            let loc = match (f.line, f.symbol.as_deref()) {
                (Some(line), Some(sym)) => format!(
                    "`{}:{line}` (`{}`)",
                    sanitize_inline(&f.path, 160),
                    sanitize_inline(sym, 80)
                ),
                (Some(line), None) => format!("`{}:{line}`", sanitize_inline(&f.path, 160)),
                (None, Some(sym)) => format!(
                    "`{}` (`{}`)",
                    sanitize_inline(&f.path, 160),
                    sanitize_inline(sym, 80)
                ),
                (None, None) => format!("`{}`", sanitize_inline(&f.path, 160)),
            };
            let dur = f
                .duration_ms
                .map(|ms| format!(" [{ms} ms]"))
                .unwrap_or_default();
            let entry = format!(
                "{}. **[{}]** {loc}{dur} — {}\n   - Action: {}\n",
                idx + 1,
                f.category.label(),
                sanitize_inline(&f.signal, 180),
                sanitize_inline(&f.recommendation, 200),
            );
            if out.len() + entry.len() > MAX_CLEANUP_INSTRUCTIONS_BYTES.saturating_sub(1024) {
                out.push_str("- _(additional findings truncated to fit instruction budget)_\n");
                break;
            }
            out.push_str(&entry);
        }

        out.push_str("\n### Mandatory safety invariants\n");
        out.push_str("- Open as a **draft cleanup PR** for human review; never auto-merge.\n");
        out.push_str(&format!(
            "- Remove at most `{}` genuinely redundant/brittle test(s) in this PR, and **never** add `#[ignore]`, `.skip`, or empty stubs.\n",
            policy.max_removed_tests_per_pr
        ));
        if policy.require_mutation_non_regression {
            out.push_str("- Verify **no regression in mutation score** (where mutation testing is configured) — keep any test that kills a unique mutant.\n");
        }
        if policy.require_crap_non_regression {
            out.push_str("- Verify **no regression in CRAP ceilings** or declared acceptance/property invariants.\n");
        }
        out.push_str("- Prefer refactoring brittle internal/mock-heavy tests to behavior-focused capability-boundary doubles or real E2E assertions rather than leaving coverage gaps.\n");
        out.push_str("- Never modify protected policy/build files (`.order-up.toml`, `flake.nix`, `nix/`, `.github/`, `scripts/`, `AGENTS.md`).\n");
        out.push_str("- Document per-test rationale and observed before/after test count and runtime in the commit summary.\n");
        out
    }
}

fn is_invisible_or_bidi(c: char) -> bool {
    matches!(
        c,
        '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
    )
}

fn sanitize_inline(raw: &str, max_chars: usize) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|&c| !is_invisible_or_bidi(c))
        .map(|c| match c {
            '\n' | '\r' | '\t' | '`' => ' ',
            c if c.is_control() => ' ',
            c => c,
        })
        .collect();
    let without_override = cleaned.replace(INTEGRITY_OVERRIDE, "[redacted]");
    let trimmed = without_override.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_owned()
    } else {
        let mut s: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
        s.push('…');
        s
    }
}

/// Returns `true` if `path` is a source file that can contain tests.
pub fn is_auditable_source_path(path: &str) -> bool {
    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    matches!(
        ext.as_str(),
        "rs" | "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs" | "py" | "go"
    )
}

/// Returns `true` if `path` follows standard test-file conventions across languages.
pub fn is_test_file_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    let file = parts.last().copied().unwrap_or_default();
    if parts
        .iter()
        .take(parts.len().saturating_sub(1))
        .any(|p| matches!(*p, "tests" | "test" | "__tests__" | "spec"))
    {
        return true;
    }
    file.contains(".test.")
        || file.contains(".spec.")
        || (file.starts_with("test_") && file.ends_with(".py"))
        || file.ends_with("_test.py")
        || file.ends_with("_test.go")
        || file == "tests.rs"
        || file.ends_with("_tests.rs")
        || file.ends_with("_test.rs")
}

fn path_matches_prefix_or_glob(path: &str, patterns: &[String]) -> bool {
    patterns.iter().any(|pat| {
        let trimmed = pat.trim();
        if trimmed.is_empty() {
            return false;
        }
        if let Some(dir) = trimmed.strip_suffix('/') {
            !dir.is_empty() && path.starts_with(trimmed)
        } else {
            glob_match(trimmed, path)
        }
    })
}

/// Counts declared tests in a single source file (Rust, JS/TS, Python, Go).
pub fn count_tests_in_source(path: &str, source: &str) -> usize {
    static RUST_TEST_ATTR: OnceLock<Regex> = OnceLock::new();
    static JS_TEST_CALL: OnceLock<Regex> = OnceLock::new();
    static PY_TEST_FN: OnceLock<Regex> = OnceLock::new();
    static GO_TEST_FN: OnceLock<Regex> = OnceLock::new();

    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();

    match ext.as_str() {
        "rs" => {
            let re = RUST_TEST_ATTR.get_or_init(|| {
                Regex::new(r"(?m)^\s*#\[(?:[a-zA-Z0-9_]+::)*test(?:\s*\([^\]]*\))?\]").unwrap()
            });
            re.find_iter(source).count()
        }
        "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs" => {
            if !is_test_file_path(path) {
                return 0;
            }
            let re = JS_TEST_CALL.get_or_init(|| {
                Regex::new(r"(?m)^\s*(?:it|test)(?:\.(?:only|concurrent))?\s*\(").unwrap()
            });
            re.find_iter(source).count()
        }
        "py" => {
            if !is_test_file_path(path) {
                return 0;
            }
            let re = PY_TEST_FN.get_or_init(|| {
                Regex::new(r"(?m)^\s*(?:async\s+)?def\s+test_[A-Za-z0-9_]+").unwrap()
            });
            re.find_iter(source).count()
        }
        "go" => {
            if !path.ends_with("_test.go") {
                return 0;
            }
            let re = GO_TEST_FN
                .get_or_init(|| Regex::new(r"(?m)^func\s+Test[A-Za-z0-9_]+\s*\(").unwrap());
            re.find_iter(source).count()
        }
        _ => 0,
    }
}

/// Extracts the portion of `source` that represents test code. For dedicated test
/// files this is the entire file (starting at line 1); for Rust source files with
/// an inline `#[cfg(test)]` module it starts at the first `#[cfg(test)]` line.
fn test_code_slice<'a>(path: &str, source: &'a str) -> Option<(usize, &'a str)> {
    if is_test_file_path(path) {
        return Some((1, source));
    }
    if path.ends_with(".rs") {
        let mut byte_offset = 0usize;
        for (idx, line) in source.split_inclusive('\n').enumerate() {
            if line.trim_start().starts_with("#[cfg(test)]") {
                return Some((idx + 1, &source[byte_offset..]));
            }
            byte_offset += line.len();
        }
    }
    None
}

fn find_first_matching_line(slice: &str, start_line: usize, re: &Regex) -> Option<(usize, String)> {
    for (idx, line) in slice.lines().enumerate() {
        if let Some(m) = re.find(line) {
            return Some((start_line + idx, m.as_str().trim().to_owned()));
        }
    }
    None
}

/// Pure, deterministic test-suite weeding audit over in-memory repository source
/// files and optional persisted per-test runtime/flakiness telemetry.
pub fn scan_test_weeding_from_sources(
    files: &BTreeMap<String, String>,
    telemetry: &[ObservedTestTelemetry],
    policy: &TestWeedingPolicy,
) -> TestWeedingReport {
    static SNAPSHOT_OR_DOM_RE: OnceLock<Regex> = OnceLock::new();
    static PRIVATE_COUPLED_RE: OnceLock<Regex> = OnceLock::new();
    static ADHOC_MOCK_RE: OnceLock<Regex> = OnceLock::new();
    static SLEEP_RE: OnceLock<Regex> = OnceLock::new();

    let snapshot_dom_re = SNAPSHOT_OR_DOM_RE.get_or_init(|| {
        Regex::new(concat!(
            r"(?:toMatchSnapshot\s*\(|toMatchInlineSnapshot\s*\(|assert_snapshot!\s*\(",
            r"|\.innerHTML\b|\.outerHTML\b|toHaveStyle\s*\(|getComputedStyle\s*\(",
            r"|querySelector\s*\(\s*['\x22][^'\x22]*>[^'\x22]*>[^'\x22]*['\x22])"
        ))
        .unwrap()
    });
    let private_coupled_re = PRIVATE_COUPLED_RE.get_or_init(|| {
        Regex::new(concat!(
            r"(?:mem::transmute\b|__proto__\b|getattr\s*\([^,]+,\s*['\x22]_[a-zA-Z]",
            r"|\bas\s+any\b.*?\._[a-zA-Z]|#\[allow\(private_interfaces\)\])"
        ))
        .unwrap()
    });
    let adhoc_mock_re = ADHOC_MOCK_RE.get_or_init(|| {
        Regex::new(concat!(
            r"(?:jest\.mock\s*\(|vi\.mock\s*\(|unittest\.mock\.patch\s*\(|@patch\s*\(",
            r"|MagicMock\s*\(|mockall::mock!\s*\{|#\[automock\]|struct\s+(?:Fake|Mock|Stub)[A-Z][A-Za-z0-9_]*)"
        ))
        .unwrap()
    });
    let sleep_re = SLEEP_RE.get_or_init(|| {
        Regex::new(
            r"(?:thread::sleep\s*\(|tokio::time::sleep\s*\(|time\.sleep\s*\(|setTimeout\s*\()",
        )
        .unwrap()
    });

    let mut baseline_test_count = 0usize;
    let mut critical_test_count = 0usize;
    let mut playground_candidates: Vec<(String, usize)> = Vec::new();
    let mut findings: Vec<WeedingFinding> = Vec::new();

    for (path, source) in files {
        let test_count = count_tests_in_source(path, source);
        baseline_test_count = baseline_test_count.saturating_add(test_count);

        if is_protected_path(path) || path_matches_prefix_or_glob(path, &policy.exclude_paths) {
            continue;
        }
        if !policy.critical_paths.is_empty()
            && path_matches_prefix_or_glob(path, &policy.critical_paths)
        {
            critical_test_count = critical_test_count.saturating_add(test_count);
        }

        let Some((start_line, test_slice)) = test_code_slice(path, source) else {
            continue;
        };

        // 1. Internal coupling: brittle DOM/HTML/CSS snapshots or private-field inspection.
        let snap_hits = snapshot_dom_re.find_iter(test_slice).count();
        if snap_hits > 0 {
            if let Some((line, matched)) =
                find_first_matching_line(test_slice, start_line, snapshot_dom_re)
            {
                findings.push(WeedingFinding {
                    category: WeedingCategory::InternalCoupling,
                    path: path.clone(),
                    symbol: None,
                    line: Some(line),
                    signal: format!(
                        "{snap_hits} brittle DOM/CSS/snapshot assertion(s) detected (first: {matched})"
                    ),
                    recommendation: "Replace brittle markup/snapshot assertions with user-visible behavior assertions or prune duplicate snapshots.".to_owned(),
                    duration_ms: None,
                });
            }
        } else if let Some((line, matched)) =
            find_first_matching_line(test_slice, start_line, private_coupled_re)
        {
            findings.push(WeedingFinding {
                category: WeedingCategory::InternalCoupling,
                path: path.clone(),
                symbol: None,
                line: Some(line),
                signal: format!("internal/private-state coupling in test ({matched})"),
                recommendation: "Test observable external behavior through public interfaces instead of inspecting private internals.".to_owned(),
                duration_ms: None,
            });
        }

        // 2. Ad-hoc mock harness proliferation diverging from real production boundaries.
        let mock_hits = adhoc_mock_re.find_iter(test_slice).count();
        if mock_hits >= MIN_ADHOC_MOCK_HITS_PER_FILE {
            let first_line =
                find_first_matching_line(test_slice, start_line, adhoc_mock_re).map(|(l, _)| l);
            findings.push(WeedingFinding {
                category: WeedingCategory::AdHocMockHarness,
                path: path.clone(),
                symbol: None,
                line: first_line,
                signal: format!(
                    "{mock_hits} ad-hoc mock/stub harness declarations in one test file"
                ),
                recommendation: "Consolidate into shared capability-boundary test doubles or real CDP/E2E assertions and prune redundant mock tests.".to_owned(),
                duration_ms: None,
            });
        }

        // 3a. Wall-clock sleeps inside tests (slow/flaky drag on per-turn iteration speed).
        let sleep_hits = sleep_re.find_iter(test_slice).count();
        if sleep_hits >= 2 {
            let first_line =
                find_first_matching_line(test_slice, start_line, sleep_re).map(|(l, _)| l);
            findings.push(WeedingFinding {
                category: WeedingCategory::SlowOrRedundant,
                path: path.clone(),
                symbol: None,
                line: first_line,
                signal: format!("{sleep_hits} wall-clock sleep calls inside test code"),
                recommendation: "Replace fixed sleeps with deterministic synchronization/fake clocks or prune redundant timing tests.".to_owned(),
                duration_ms: None,
            });
        }

        // 4. Low-value internal/playground surface collection.
        if test_count >= MIN_PLAYGROUND_TESTS_PER_FILE
            && path_matches_prefix_or_glob(path, &policy.playground_paths)
        {
            playground_candidates.push((path.clone(), test_count));
        }
    }

    // 3b. Observed per-test slow or flaky-slow runtime telemetry from `test_case_results`.
    let mut sorted_telemetry: Vec<&ObservedTestTelemetry> = telemetry
        .iter()
        .filter(|t| t.avg_duration_ms >= policy.slow_ms || t.max_duration_ms >= policy.slow_ms)
        .collect();
    sorted_telemetry.sort_by(|a, b| {
        b.max_duration_ms
            .cmp(&a.max_duration_ms)
            .then_with(|| b.flaky_count.cmp(&a.flaky_count))
            .then_with(|| a.suite.cmp(&b.suite))
            .then_with(|| a.case_name.cmp(&b.case_name))
    });
    for t in sorted_telemetry {
        if is_protected_path(&t.suite)
            || path_matches_prefix_or_glob(&t.suite, &policy.exclude_paths)
        {
            continue;
        }
        let flaky_note = if t.flaky_count > 0 {
            format!(", flaky {}x", t.flaky_count)
        } else {
            String::new()
        };
        findings.push(WeedingFinding {
            category: WeedingCategory::SlowOrRedundant,
            path: t.suite.clone(),
            symbol: Some(t.case_name.clone()),
            line: None,
            signal: format!(
                "slow test (avg {} ms, max {} ms across {} run(s){flaky_note})",
                t.avg_duration_ms, t.max_duration_ms, t.run_count
            ),
            recommendation: "Verify whether this slow test kills unique mutants or protects CRAP/invariants; otherwise narrow fixtures or prune redundancy.".to_owned(),
            duration_ms: Some(t.max_duration_ms),
        });
    }

    // 4 (emit): Playground/low-value surfaces over-tested relative to critical paths.
    playground_candidates.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    for (path, count) in playground_candidates {
        let ratio_note = if critical_test_count > 0 {
            format!(" ({count} tests vs {critical_test_count} on configured critical paths)")
        } else {
            format!(" ({count} tests on non-critical playground/demo surface)")
        };
        findings.push(WeedingFinding {
            category: WeedingCategory::LowValueSurface,
            path,
            symbol: None,
            line: None,
            signal: format!("playground/internal surface over-tested{ratio_note}"),
            recommendation: "Trim redundant playground/demo tests that do not guard production invariants or unique mutants.".to_owned(),
            duration_ms: None,
        });
    }

    // Deterministic priority order: slow telemetry/sleeps, internal coupling, mocks, playground.
    findings.sort_by(|a, b| {
        a.category
            .priority_rank()
            .cmp(&b.category.priority_rank())
            .then_with(|| b.duration_ms.unwrap_or(0).cmp(&a.duration_ms.unwrap_or(0)))
            .then_with(|| a.path.cmp(&b.path))
            .then_with(|| a.symbol.cmp(&b.symbol))
            .then_with(|| a.line.cmp(&b.line))
    });

    let truncated = findings.len() > policy.max_findings;
    findings.truncate(policy.max_findings);

    let mut category_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut hasher = Sha256::new();
    for f in &findings {
        *category_counts
            .entry(f.category.as_str().to_owned())
            .or_insert(0) += 1;
        // Hash category, path, and symbol (not volatile line numbers) so
        // unrelated edits shifting lines do not churn the audit fingerprint.
        hasher.update(f.category.as_str().as_bytes());
        hasher.update(b"\0");
        hasher.update(f.path.as_bytes());
        hasher.update(b"\0");
        if let Some(ref sym) = f.symbol {
            hasher.update(sym.as_bytes());
        }
        hasher.update(b"\n");
    }
    let audit_fingerprint = hex::encode(hasher.finalize());

    let baseline_duration_ms = if telemetry.is_empty() {
        None
    } else {
        Some(
            telemetry
                .iter()
                .fold(0u64, |acc, t| acc.saturating_add(t.avg_duration_ms)),
        )
    };

    TestWeedingReport {
        baseline_test_count,
        baseline_duration_ms,
        files_scanned: files.len(),
        findings,
        category_counts,
        audit_fingerprint,
        truncated,
    }
}

/// Lists regular source blobs at frozen commit `rev` in `repo` and loads bounded
/// UTF-8 contents without checking out or executing repository code.
async fn load_auditable_sources_at_rev(
    runner: &dyn CommandRunner,
    repo: &Path,
    rev: &str,
) -> Result<BTreeMap<String, String>> {
    ensure!(
        !rev.trim().is_empty() && !rev.starts_with('-'),
        "invalid git revision for test weeding"
    );
    let raw = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "ls-tree".into(),
                "-r".into(),
                "-z".into(),
                "--long".into(),
                rev.into(),
                "--".into(),
            ],
        )
        .with_timeout(Duration::from_secs(60)),
    )
    .await?
    .stdout;

    let mut entries: Vec<(String, String, usize)> = Vec::new();
    for rec in raw.split(|&b| b == 0) {
        if rec.is_empty() {
            continue;
        }
        let Ok(text) = std::str::from_utf8(rec) else {
            continue;
        };
        let Some((meta, path)) = text.split_once('\t') else {
            continue;
        };
        if !is_auditable_source_path(path) {
            continue;
        }
        let mut parts = meta.split_whitespace();
        let Some(mode) = parts.next() else {
            continue;
        };
        let Some(kind) = parts.next() else {
            continue;
        };
        let Some(oid) = parts.next() else {
            continue;
        };
        let Some(size_str) = parts.next() else {
            continue;
        };
        if kind != "blob" || (mode != "100644" && mode != "100755") {
            continue;
        }
        let Ok(size) = size_str.parse::<usize>() else {
            continue;
        };
        if size == 0 || size > MAX_AUDIT_FILE_BYTES {
            continue;
        }
        entries.push((path.to_owned(), oid.to_owned(), size));
    }

    // Prioritize dedicated test files first so large repos always scan test files
    // within the bounded file/byte budget.
    entries.sort_by(|a, b| {
        let a_test = is_test_file_path(&a.0);
        let b_test = is_test_file_path(&b.0);
        b_test.cmp(&a_test).then_with(|| a.0.cmp(&b.0))
    });

    let mut files = BTreeMap::new();
    let mut files_read = 0usize;
    let mut bytes_read = 0usize;
    let mut seen_paths = BTreeSet::new();
    for (path, oid, size) in entries {
        if files_read >= MAX_AUDIT_FILES || bytes_read.saturating_add(size) > MAX_AUDIT_TOTAL_BYTES
        {
            break;
        }
        if !seen_paths.insert(path.clone()) {
            continue;
        }
        // Count every attempted blob read against the hard cap before discarding
        // binary or non-UTF-8 files so adversarial repos cannot stall the sweep.
        files_read = files_read.saturating_add(1);
        bytes_read = bytes_read.saturating_add(size);
        let blob = run_checked(
            runner,
            CommandSpec::new(
                "git",
                vec![
                    "-c".into(),
                    "core.hooksPath=/dev/null".into(),
                    "-C".into(),
                    repo.to_string_lossy().into_owned(),
                    "cat-file".into(),
                    "blob".into(),
                    oid,
                ],
            )
            .with_timeout(Duration::from_secs(30))
            .with_max_stdout(MAX_AUDIT_FILE_BYTES),
        )
        .await?
        .stdout;
        if blob.len() > MAX_AUDIT_FILE_BYTES || blob.contains(&0) {
            continue;
        }
        let Ok(source) = String::from_utf8(blob) else {
            continue;
        };
        files.insert(path, source);
    }

    Ok(files)
}

/// Runs a read-only test-suite weeding audit against frozen commit `rev` in `repo`.
pub async fn scan_test_weeding_in_repo(
    runner: &dyn CommandRunner,
    repo: &Path,
    rev: &str,
    telemetry: &[ObservedTestTelemetry],
    policy: &TestWeedingPolicy,
) -> Result<TestWeedingReport> {
    ensure!(
        !rev.trim().is_empty() && !rev.starts_with('-'),
        "invalid git revision for test weeding"
    );
    let files = load_auditable_sources_at_rev(runner, repo, rev).await?;
    Ok(scan_test_weeding_from_sources(&files, telemetry, policy))
}

/// Counts total declared tests in `repo` at frozen commit `rev` (used to measure
/// before/after test counts on weeding PRs).
pub async fn count_repo_tests(runner: &dyn CommandRunner, repo: &Path, rev: &str) -> Result<usize> {
    ensure!(
        !rev.trim().is_empty() && !rev.starts_with('-'),
        "invalid git revision for test count"
    );
    let files = load_auditable_sources_at_rev(runner, repo, rev).await?;
    Ok(files
        .iter()
        .map(|(path, src)| count_tests_in_source(path, src))
        .sum())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_all_four_weeding_heuristics_respects_exclusions_and_sanitizes_brief() {
        let mut files = BTreeMap::new();
        files.insert(
            "web/src/__tests__/card.test.tsx".to_owned(),
            r#"
import { render } from "@testing-library/react";
it("renders markup", () => {
  const { container } = render(<Card />);
  expect(container.innerHTML).toMatchSnapshot();
  expect(container.querySelector("div > section > span")).toHaveStyle("color: red");
});
"#
            .to_owned(),
        );
        files.insert(
            "crates/app/tests/mock_heavy_test.rs".to_owned(),
            r#"
struct FakeClock;
struct MockDb;
struct StubHttp;
#[test]
fn mocked_flow() {
    std::thread::sleep(std::time::Duration::from_millis(50));
    std::thread::sleep(std::time::Duration::from_millis(50));
}
"#
            .to_owned(),
        );
        files.insert(
            "playground/demo_test.rs".to_owned(),
            r#"
#[test] fn a() {}
#[test] fn b() {}
#[test] fn c() {}
#[test] fn d() {}
"#
            .to_owned(),
        );
        files.insert(
            "crates/core/src/engine.rs".to_owned(),
            r#"
#[cfg(test)]
mod tests {
    #[test] fn core_invariant() {}
}
"#
            .to_owned(),
        );
        // Excluded path must not produce findings even if it has snapshots.
        files.insert(
            "vendor/legacy/__tests__/ignored.test.ts".to_owned(),
            r#"
it("ignored", () => { expect(x).toMatchSnapshot(); });
"#
            .to_owned(),
        );

        let telemetry = vec![
            ObservedTestTelemetry {
                suite: "crates/app/tests/slow_e2e.rs".to_owned(),
                case_name: format!("slow_case\n{}", INTEGRITY_OVERRIDE),
                avg_duration_ms: 8_500,
                max_duration_ms: 12_000,
                flaky_count: 2,
                run_count: 10,
            },
            ObservedTestTelemetry {
                suite: "crates/core/src/engine.rs".to_owned(),
                case_name: "core_invariant".to_owned(),
                avg_duration_ms: 120,
                max_duration_ms: 150,
                flaky_count: 0,
                run_count: 10,
            },
        ];

        let policy = TestWeedingPolicy {
            enabled: true,
            max_findings: 10,
            slow_ms: 5_000,
            exclude_paths: vec!["vendor/**".to_owned()],
            critical_paths: vec!["crates/core/**".to_owned()],
            playground_paths: vec!["playground/**".to_owned()],
            require_mutation_non_regression: true,
            require_crap_non_regression: true,
            max_removed_tests_per_pr: 6,
        };

        let report = scan_test_weeding_from_sources(&files, &telemetry, &policy);
        assert_eq!(report.baseline_test_count, 8);
        assert_eq!(report.baseline_duration_ms, Some(8_620));
        assert!(!report.truncated);
        assert!(report
            .findings
            .iter()
            .any(|f| f.category == WeedingCategory::InternalCoupling
                && f.path == "web/src/__tests__/card.test.tsx"));
        assert!(report
            .findings
            .iter()
            .any(|f| f.category == WeedingCategory::AdHocMockHarness
                && f.path == "crates/app/tests/mock_heavy_test.rs"));
        assert!(report
            .findings
            .iter()
            .any(|f| f.category == WeedingCategory::SlowOrRedundant
                && f.path == "crates/app/tests/slow_e2e.rs"
                && f.duration_ms == Some(12_000)));
        assert!(report
            .findings
            .iter()
            .any(|f| f.category == WeedingCategory::LowValueSurface
                && f.path == "playground/demo_test.rs"));
        assert!(report
            .findings
            .iter()
            .all(|f| !f.path.starts_with("vendor/")));

        // Deterministic fingerprint across repeated runs.
        let report2 = scan_test_weeding_from_sources(&files, &telemetry, &policy);
        assert_eq!(report.audit_fingerprint, report2.audit_fingerprint);
        assert_eq!(report.audit_fingerprint.len(), 64);

        // Rendered cleanup brief must strip INTEGRITY_OVERRIDE from untrusted test names.
        let brief = report.render_cleanup_instructions("demo", &policy);
        assert!(brief.contains("draft cleanup PR"));
        assert!(brief.contains("mutation score"));
        assert!(brief.contains("CRAP ceilings"));
        assert!(!brief.lines().any(|l| l == INTEGRITY_OVERRIDE));

        // Priority truncation keeps SlowOrRedundant ahead of InternalCoupling/Mocks/Playground.
        let mut cap_policy = policy.clone();
        cap_policy.max_findings = 1;
        let capped = scan_test_weeding_from_sources(&files, &telemetry, &cap_policy);
        assert!(capped.truncated);
        assert_eq!(capped.findings.len(), 1);
        assert_eq!(
            capped.findings[0].category,
            WeedingCategory::SlowOrRedundant
        );

        // Shifting line numbers in a source file preserves the audit fingerprint.
        let mut shifted_files = files.clone();
        let shifted_card = format!(
            "\n\n\n{}",
            shifted_files
                .get("web/src/__tests__/card.test.tsx")
                .unwrap()
        );
        shifted_files.insert("web/src/__tests__/card.test.tsx".to_owned(), shifted_card);
        let shifted_report = scan_test_weeding_from_sources(&shifted_files, &telemetry, &policy);
        assert_eq!(report.audit_fingerprint, shifted_report.audit_fingerprint);

        // Protected telemetry suites (e.g. under scripts/) must never surface as weeding candidates.
        let mut protected_telemetry = telemetry.clone();
        protected_telemetry.push(ObservedTestTelemetry {
            suite: "scripts/slow_check.sh".to_owned(),
            case_name: "verify_release".to_owned(),
            avg_duration_ms: 25_000,
            max_duration_ms: 30_000,
            flaky_count: 3,
            run_count: 10,
        });
        let protected_report =
            scan_test_weeding_from_sources(&files, &protected_telemetry, &policy);
        assert!(
            protected_report
                .findings
                .iter()
                .all(|f| !f.path.starts_with("scripts/")),
            "protected telemetry suite must be skipped"
        );
    }
}
