//! Cross-session test health classification and log test-failure extraction.
//!
//! Combines GitHub Actions rerun flake detections, local `order-up-verifier`
//! failures, and `lab-gate` history outcomes into deterministic
//! `healthy | flaky | broken | unknown` verdicts that agents can query via
//! `GET /api/v1/tests` and `order-up-tests` before rewriting code.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};

/// Maximum distinct test names extracted from a single failure log tail.
pub const MAX_EXTRACTED_TESTS: usize = 64;
/// Maximum byte length of a stored test name.
pub const MAX_TEST_NAME_BYTES: usize = 200;

/// Observed outcome of a single test execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TestOutcome {
    Pass,
    Fail,
    Flaky,
    Hung,
}

impl TestOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::Flaky => "flaky",
            Self::Hung => "hung",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pass" => Some(Self::Pass),
            "fail" => Some(Self::Fail),
            "flaky" => Some(Self::Flaky),
            "hung" => Some(Self::Hung),
            _ => None,
        }
    }

    pub fn is_failure(self) -> bool {
        matches!(self, Self::Fail | Self::Hung | Self::Flaky)
    }
}

impl std::fmt::Display for TestOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Single observed test outcome from CI, verifier, or local `lab-gate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestOutcomeObservation {
    pub repository: String,
    pub test_name: String,
    pub source: String,
    pub outcome: TestOutcome,
    pub head: Option<String>,
    pub branch: Option<String>,
    pub run_id: Option<String>,
    pub detail_url: Option<String>,
    pub observed_at: String,
}

/// Health classification returned to agents and UI surfaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TestHealthStatus {
    Flaky,
    Broken,
    Healthy,
    Unknown,
}

impl TestHealthStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Flaky => "flaky",
            Self::Broken => "broken",
            Self::Healthy => "healthy",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "flaky" => Some(Self::Flaky),
            "broken" => Some(Self::Broken),
            "healthy" => Some(Self::Healthy),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }
}

/// Aggregated health summary for one `(repository, test_name)` pair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestHealthEntry {
    pub repository: String,
    pub test_name: String,
    pub health_status: TestHealthStatus,
    pub pass_count: usize,
    pub fail_count: usize,
    pub flake_count: usize,
    pub hung_count: usize,
    pub distinct_heads_failed: usize,
    pub last_outcome: TestOutcome,
    pub last_observed: String,
    pub last_head: Option<String>,
    pub last_url: Option<String>,
    pub open_flake_issue: Option<String>,
}

/// Count breakdown across health statuses in a report.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestHealthCounts {
    pub healthy: usize,
    pub flaky: usize,
    pub broken: usize,
    pub unknown: usize,
}

/// JSON payload served by `GET /api/v1/tests` and `order-up-tests --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestHealthReport {
    pub window_days: u32,
    pub repository: Option<String>,
    pub query: Option<String>,
    pub counts: TestHealthCounts,
    pub tests: Vec<TestHealthEntry>,
}

/// Deterministic linear-time wildcard matcher (`*` matches 0+ chars, `?` matches 1 char).
///
/// When `pattern` has no `*` or `?`, performs an exact string match.
pub fn test_name_matches(pattern: &str, name: &str) -> bool {
    if !pattern.contains('*') && !pattern.contains('?') {
        return pattern == name;
    }
    let p: Vec<char> = pattern.chars().collect();
    let s: Vec<char> = name.chars().collect();
    let m = p.len();
    let n = s.len();
    let mut prev = vec![false; n + 1];
    let mut curr = vec![false; n + 1];
    prev[0] = true;
    for i in 1..=m {
        curr[0] = p[i - 1] == '*' && prev[0];
        for j in 1..=n {
            curr[j] = match p[i - 1] {
                '*' => prev[j] || curr[j - 1],
                '?' => prev[j - 1],
                ch => prev[j - 1] && ch == s[j - 1],
            };
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[n]
}

/// Hard ceiling on automatic flaky retries, regardless of configuration.
pub const MAX_FLAKY_RETRIES: u32 = 2;

/// Whether a failed verification should be re-run before the entry is dequeued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlakyRetryDecision {
    /// Every failing test is known-flaky and retry budget remains.
    Retry,
    /// Dequeue now (or bisect): retries disabled/exhausted, no extracted tests, or
    /// at least one failing test is not known-flaky.
    GiveUp,
}

/// Pure retry policy: retry only when at least one failing test was extracted, every
/// one of them is currently `flaky`, and fewer than `min(max_retries, MAX_FLAKY_RETRIES)`
/// retries have been spent. `health_of` returns the current verdict for a test name.
pub fn decide_flaky_retry(
    failed_tests: &[String],
    health_of: impl Fn(&str) -> TestHealthStatus,
    retries_used: u32,
    max_retries: u32,
) -> FlakyRetryDecision {
    if retries_used >= max_retries.min(MAX_FLAKY_RETRIES)
        || failed_tests.is_empty()
        || !failed_tests
            .iter()
            .all(|t| health_of(t) == TestHealthStatus::Flaky)
    {
        return FlakyRetryDecision::GiveUp;
    }
    FlakyRetryDecision::Retry
}

/// Aggregate raw observations and open flake proposals into classified health entries.
pub fn summarize_test_health(
    observations: &[TestOutcomeObservation],
    open_flake_issues: &BTreeMap<(String, String), String>,
    repo_filter: Option<&str>,
    test_query: Option<&str>,
    status_filter: Option<TestHealthStatus>,
    window_days: u32,
    limit: usize,
) -> TestHealthReport {
    let repo_norm = repo_filter
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());
    let query_norm = test_query.map(str::trim).filter(|s| !s.is_empty());

    // Group observations by (repo_lower, test_name).
    let mut grouped: BTreeMap<(Cow<'_, str>, &str), Vec<&TestOutcomeObservation>> = BTreeMap::new();
    for obs in observations {
        let repo_lower = to_ascii_lowercase_cow(&obs.repository);
        if let Some(ref want_repo) = repo_norm {
            if repo_lower.as_ref() != want_repo.as_str() {
                continue;
            }
        }
        if let Some(pat) = query_norm {
            if !test_name_matches(pat, &obs.test_name) {
                continue;
            }
        }
        grouped
            .entry((repo_lower, obs.test_name.as_str()))
            .or_default()
            .push(obs);
    }

    // Ensure tests with an open flake proposal appear even if all raw outcome rows aged out.
    for (repo_lower, test_name) in open_flake_issues.keys() {
        if let Some(ref want_repo) = repo_norm {
            if repo_lower != want_repo {
                continue;
            }
        }
        if let Some(pat) = query_norm {
            if !test_name_matches(pat, test_name) {
                continue;
            }
        }
        grouped
            .entry((Cow::Borrowed(repo_lower.as_str()), test_name.as_str()))
            .or_default();
    }

    let open_flakes_by_ref: HashMap<(&str, &str), &str> = open_flake_issues
        .iter()
        .map(|((r, t), issue)| ((r.as_str(), t.as_str()), issue.as_str()))
        .collect();

    let mut entries: Vec<TestHealthEntry> = Vec::with_capacity(grouped.len());
    for ((repo_lower, test_name), mut rows) in grouped {
        rows.sort_by(|a, b| b.observed_at.cmp(&a.observed_at));

        let mut pass_count = 0usize;
        let mut fail_count = 0usize;
        let mut flake_count = 0usize;
        let mut hung_count = 0usize;
        let mut passed_heads: BTreeSet<Cow<'_, str>> = BTreeSet::new();
        let mut failed_heads: BTreeSet<Cow<'_, str>> = BTreeSet::new();

        for row in &rows {
            let key = row
                .head
                .as_deref()
                .filter(|s| !s.is_empty())
                .or_else(|| row.branch.as_deref().filter(|s| !s.is_empty()))
                .map(to_ascii_lowercase_cow);
            match row.outcome {
                TestOutcome::Pass => {
                    pass_count += 1;
                    if let Some(k) = key {
                        passed_heads.insert(k);
                    }
                }
                TestOutcome::Flaky => {
                    flake_count += 1;
                    if let Some(k) = key {
                        failed_heads.insert(k);
                    }
                }
                TestOutcome::Hung => {
                    hung_count += 1;
                    if let Some(k) = key {
                        failed_heads.insert(k);
                    }
                }
                TestOutcome::Fail => {
                    fail_count += 1;
                    if let Some(k) = key {
                        failed_heads.insert(k);
                    }
                }
            }
        }

        let open_flake_issue = open_flakes_by_ref
            .get(&(repo_lower.as_ref(), test_name))
            .map(|&issue| issue.to_owned());
        let same_head_pass_and_fail = !passed_heads.is_disjoint(&failed_heads);
        let distinct_heads_failed = failed_heads.len();
        let failures = fail_count + hung_count;

        // Detect oscillation (a pass observed strictly after or alongside a failure)
        // without misclassifying a clean regression (old passes followed only by new failures).
        let earliest_failure = rows
            .iter()
            .filter(|r| r.outcome.is_failure())
            .map(|r| r.observed_at.as_str())
            .min();
        let latest_pass = rows
            .iter()
            .filter(|r| r.outcome == TestOutcome::Pass)
            .map(|r| r.observed_at.as_str())
            .max();
        let has_pass_after_failure = match (earliest_failure, latest_pass) {
            (Some(fail_ts), Some(pass_ts)) => pass_ts >= fail_ts,
            _ => false,
        };

        let health_status = if flake_count > 0
            || open_flake_issue.is_some()
            || same_head_pass_and_fail
            || has_pass_after_failure
        {
            TestHealthStatus::Flaky
        } else if pass_count > 0 && failures == 0 {
            TestHealthStatus::Healthy
        } else if (failures >= 2 && distinct_heads_failed >= 2) || failures >= 3 {
            TestHealthStatus::Broken
        } else {
            TestHealthStatus::Unknown
        };

        if let Some(want_status) = status_filter {
            if health_status != want_status {
                continue;
            }
        }

        let latest = rows.first().copied();
        let display_repo = latest
            .map(|r| r.repository.clone())
            .unwrap_or_else(|| repo_lower.into_owned());
        let last_outcome = latest.map(|r| r.outcome).unwrap_or(TestOutcome::Flaky);
        let last_observed = latest.map(|r| r.observed_at.clone()).unwrap_or_default();
        let last_head = latest.and_then(|r| r.head.clone());
        let last_url = latest.and_then(|r| r.detail_url.clone());

        entries.push(TestHealthEntry {
            repository: display_repo,
            test_name: test_name.to_owned(),
            health_status,
            pass_count,
            fail_count,
            flake_count,
            hung_count,
            distinct_heads_failed,
            last_outcome,
            last_observed,
            last_head,
            last_url,
            open_flake_issue,
        });
    }

    // Order most actionable first: Flaky -> Broken -> Unknown -> Healthy, then most recent.
    entries.sort_by(|a, b| {
        a.health_status
            .cmp(&b.health_status)
            .then_with(|| b.last_observed.cmp(&a.last_observed))
            .then_with(|| a.repository.cmp(&b.repository))
            .then_with(|| a.test_name.cmp(&b.test_name))
    });

    let mut counts = TestHealthCounts::default();
    for entry in &entries {
        match entry.health_status {
            TestHealthStatus::Healthy => counts.healthy += 1,
            TestHealthStatus::Flaky => counts.flaky += 1,
            TestHealthStatus::Broken => counts.broken += 1,
            TestHealthStatus::Unknown => counts.unknown += 1,
        }
    }

    entries.truncate(limit);
    TestHealthReport {
        window_days,
        repository: repo_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        query: query_norm.map(ToOwned::to_owned),
        counts,
        tests: entries,
    }
}

fn to_ascii_lowercase_cow(s: &str) -> Cow<'_, str> {
    if s.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(s.to_ascii_lowercase())
    } else {
        Cow::Borrowed(s)
    }
}

fn strip_ansi_csi(raw: &str) -> Cow<'_, str> {
    if !raw.contains('\x1b') {
        return Cow::Borrowed(raw);
    }
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    Cow::Owned(out)
}

fn parse_libtest_fail(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("test ")?;
    let (name, tail) = rest.split_once(" ... ")?;
    let status = tail.split_whitespace().next()?;
    if status == "FAILED" && !name.is_empty() && !name.contains(char::is_whitespace) {
        Some(name)
    } else {
        None
    }
}

fn parse_libtest_quiet_fail(line: &str) -> Option<&str> {
    let (name, tail) = line.split_once(" --- ")?;
    if tail.trim() == "FAILED" && !name.is_empty() && !name.contains(char::is_whitespace) {
        Some(name)
    } else {
        None
    }
}

fn parse_nextest_fail(line: &str) -> Option<&str> {
    let prefixes = ["FAIL ", "TIMEOUT ", "ABORT ", "EXECFAIL "];
    let after_kw = prefixes
        .iter()
        .find_map(|p| line.strip_prefix(p))
        .map(str::trim_start)?;
    let after_bracket = after_kw.strip_prefix('[')?;
    let (dur, rest) = after_bracket.split_once(']')?;
    let dur_trim = dur.trim();
    if !dur_trim.ends_with('s') {
        return None;
    }
    let num = &dur_trim[..dur_trim.len() - 1];
    if num.is_empty() || !num.chars().all(|c| c.is_ascii_digit() || c == '.') {
        return None;
    }
    let name = normalize_nextest_name(rest);
    (!name.is_empty()).then_some(name)
}

fn parse_pytest_fail(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("FAILED ")?.trim_start();
    let token = rest.split_whitespace().next()?;
    if token.contains("::") {
        Some(token)
    } else {
        None
    }
}

fn normalize_nextest_name(raw: &str) -> &str {
    let mut trimmed = raw.trim();
    loop {
        if let Some(rest) = trimmed.strip_prefix("TRY ") {
            if let Some((num, tail)) = rest.split_once(char::is_whitespace) {
                if !num.is_empty() && num.chars().all(|c| c.is_ascii_digit()) {
                    trimmed = tail.trim_start();
                    continue;
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix("(try ") {
            if let Some((_, tail)) = rest.split_once(')') {
                trimmed = tail.trim_start();
                continue;
            }
        }
        if trimmed.starts_with('(') {
            if let Some((paren, rest)) = trimmed.split_once(')') {
                let inner = &paren[1..];
                if inner.split_once('/').is_some_and(|(a, b)| {
                    let a = a.trim();
                    let b = b.trim();
                    !a.is_empty()
                        && a.chars().all(|c| c.is_ascii_digit())
                        && !b.is_empty()
                        && b.chars().all(|c| c.is_ascii_digit())
                }) {
                    trimmed = rest.trim_start();
                    continue;
                }
            }
        }
        break;
    }
    trimmed
        .split_once(" (")
        .map(|(head, _)| head.trim())
        .unwrap_or(trimmed)
}

/// Extract bounded, deduplicated failing test names from Rust `libtest`,
/// `cargo-nextest`, or `pytest` log output.
pub fn extract_failing_tests_from_log(raw_log: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();

    for raw_line in raw_log.lines() {
        if out.len() >= MAX_EXTRACTED_TESTS {
            break;
        }
        let cleaned = strip_ansi_csi(raw_line);
        let line = cleaned.trim();
        if line.is_empty() {
            continue;
        }
        let candidate = parse_libtest_fail(line)
            .or_else(|| parse_libtest_quiet_fail(line))
            .or_else(|| parse_nextest_fail(line))
            .or_else(|| parse_pytest_fail(line));

        if let Some(name) = candidate {
            let trimmed = name.trim();
            if !trimmed.is_empty()
                && trimmed.len() <= MAX_TEST_NAME_BYTES
                && !seen.contains(trimmed)
            {
                let owned = trimmed.to_owned();
                seen.insert(owned.clone());
                out.push(owned);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obs(
        repo: &str,
        name: &str,
        outcome: TestOutcome,
        head: Option<&str>,
        at: &str,
    ) -> TestOutcomeObservation {
        TestOutcomeObservation {
            repository: repo.to_owned(),
            test_name: name.to_owned(),
            source: "verifier_fail".to_owned(),
            outcome,
            head: head.map(ToOwned::to_owned),
            branch: None,
            run_id: None,
            detail_url: None,
            observed_at: at.to_owned(),
        }
    }

    #[test]
    fn test_outcome_parses_formats_and_round_trips_json() {
        for (raw, expected) in [
            ("pass", TestOutcome::Pass),
            ("fail", TestOutcome::Fail),
            ("flaky", TestOutcome::Flaky),
            ("hung", TestOutcome::Hung),
        ] {
            assert_eq!(TestOutcome::parse(raw), Some(expected));
            assert_eq!(TestOutcome::parse(&raw.to_uppercase()), Some(expected));
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
            let encoded = serde_json::to_string(&expected).unwrap();
            assert_eq!(encoded, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<TestOutcome>(&encoded).unwrap(),
                expected
            );
        }
        assert!(!TestOutcome::Pass.is_failure());
        assert!(TestOutcome::Fail.is_failure());
        assert!(TestOutcome::Flaky.is_failure());
        assert!(TestOutcome::Hung.is_failure());
        assert_eq!(TestOutcome::parse(""), None);
        assert_eq!(TestOutcome::parse("timeout"), None);
        assert!(serde_json::from_str::<TestOutcome>("\"timeout\"").is_err());
    }

    #[test]
    fn classifies_flaky_broken_healthy_and_unknown() {
        let rows = vec![
            obs(
                "example/demo",
                "billing::flaky_rerun",
                TestOutcome::Flaky,
                Some("aaa"),
                "2026-12-11T10:00:00Z",
            ),
            obs(
                "example/demo",
                "billing::same_head",
                TestOutcome::Fail,
                Some("bbb"),
                "2026-12-11T09:00:00Z",
            ),
            obs(
                "example/demo",
                "billing::same_head",
                TestOutcome::Pass,
                Some("bbb"),
                "2026-12-11T10:00:00Z",
            ),
            obs(
                "example/demo",
                "billing::broken_main",
                TestOutcome::Fail,
                Some("ccc"),
                "2026-12-11T09:00:00Z",
            ),
            obs(
                "example/demo",
                "billing::broken_main",
                TestOutcome::Fail,
                Some("ddd"),
                "2026-12-11T10:00:00Z",
            ),
            obs(
                "example/demo",
                "billing::solid",
                TestOutcome::Pass,
                Some("eee"),
                "2026-12-11T10:00:00Z",
            ),
            obs(
                "example/demo",
                "billing::one_off",
                TestOutcome::Fail,
                Some("fff"),
                "2026-12-11T10:00:00Z",
            ),
        ];
        let report = summarize_test_health(
            &rows,
            &BTreeMap::new(),
            Some("example/demo"),
            None,
            None,
            14,
            50,
        );
        assert_eq!(report.counts.flaky, 2);
        assert_eq!(report.counts.broken, 1);
        assert_eq!(report.counts.healthy, 1);
        assert_eq!(report.counts.unknown, 1);

        let by_name: BTreeMap<&str, TestHealthStatus> = report
            .tests
            .iter()
            .map(|t| (t.test_name.as_str(), t.health_status))
            .collect();
        assert_eq!(by_name["billing::flaky_rerun"], TestHealthStatus::Flaky);
        assert_eq!(by_name["billing::same_head"], TestHealthStatus::Flaky);
        assert_eq!(by_name["billing::broken_main"], TestHealthStatus::Broken);
        assert_eq!(by_name["billing::solid"], TestHealthStatus::Healthy);
        assert_eq!(by_name["billing::one_off"], TestHealthStatus::Unknown);
    }

    #[test]
    fn glob_query_matches_exact_and_wildcards() {
        assert!(test_name_matches(
            "billing::test_round",
            "billing::test_round"
        ));
        assert!(!test_name_matches("test_round", "billing::test_round"));
        assert!(test_name_matches("*test_round*", "billing::test_round_up"));
        assert!(test_name_matches("billing::test_?", "billing::test_a"));
        assert!(!test_name_matches("billing::test_?", "billing::test_ab"));
    }

    #[test]
    fn extracts_failing_tests_across_libtest_nextest_and_pytest() {
        let log = "\
test alpha::one ... ok
test alpha::two ... FAILED
beta::quiet_fail --- FAILED
    FAIL [   1.234s] ( 2/10) my-crate::bin gamma::nextest_fail
    FAIL [   2.000s] ( 1/10) (try 2/3) my-crate::bin gamma::retried_fail
    FAIL [   0.500s] TRY 2 my-crate::bin gamma::try_prefix_fail
    TIMEOUT [  60.000s] (try 2/3) my-crate delta::hung_case (slow)
\x1b[1~test ansi::tilde_csi ... FAILED
FAILED tests/billing/test_invoice.py::test_rounding - AssertionError
";
        let got = extract_failing_tests_from_log(log);
        assert_eq!(
            got,
            vec![
                "alpha::two",
                "beta::quiet_fail",
                "my-crate::bin gamma::nextest_fail",
                "my-crate::bin gamma::retried_fail",
                "my-crate::bin gamma::try_prefix_fail",
                "my-crate delta::hung_case",
                "ansi::tilde_csi",
                "tests/billing/test_invoice.py::test_rounding",
            ]
        );
    }

    #[test]
    fn old_pass_followed_by_consecutive_failures_is_broken_not_flaky() {
        let rows = vec![
            obs(
                "example/demo",
                "core::regressed",
                TestOutcome::Pass,
                Some("old1"),
                "2026-12-01T10:00:00Z",
            ),
            obs(
                "example/demo",
                "core::regressed",
                TestOutcome::Fail,
                Some("new1"),
                "2026-12-10T10:00:00Z",
            ),
            obs(
                "example/demo",
                "core::regressed",
                TestOutcome::Fail,
                Some("new2"),
                "2026-12-11T10:00:00Z",
            ),
        ];
        let report = summarize_test_health(&rows, &BTreeMap::new(), None, None, None, 14, 50);
        assert_eq!(report.tests[0].health_status, TestHealthStatus::Broken);
    }

    #[test]
    fn flaky_retry_requires_all_flaky_nonempty_and_budget() {
        let flaky = |_: &str| TestHealthStatus::Flaky;
        let names = vec!["a".to_owned(), "b".to_owned()];
        assert_eq!(
            decide_flaky_retry(&names, flaky, 0, 1),
            FlakyRetryDecision::Retry
        );
        assert_eq!(
            decide_flaky_retry(&names, flaky, 1, 1),
            FlakyRetryDecision::GiveUp
        );
        assert_eq!(
            decide_flaky_retry(&names, flaky, 0, 0),
            FlakyRetryDecision::GiveUp
        );
        assert_eq!(
            decide_flaky_retry(&[], flaky, 0, 1),
            FlakyRetryDecision::GiveUp
        );
        let mixed = |t: &str| {
            if t == "a" {
                TestHealthStatus::Flaky
            } else {
                TestHealthStatus::Healthy
            }
        };
        assert_eq!(
            decide_flaky_retry(&names, mixed, 0, 1),
            FlakyRetryDecision::GiveUp
        );
        // Configured value above the hard ceiling is clamped.
        assert_eq!(
            decide_flaky_retry(&names, flaky, 2, 9),
            FlakyRetryDecision::GiveUp
        );
        assert_eq!(
            decide_flaky_retry(&names, flaky, 1, 9),
            FlakyRetryDecision::Retry
        );
    }
}
