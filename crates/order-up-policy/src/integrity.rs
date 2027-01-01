//! Candidate test-integrity diffing and staged secret
//! scanning without executing repository code.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context, Result};
use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use order_up_adapters::command::{run_checked, CommandRunner, CommandSpec};
use order_up_core::lessons::{
    BOOTSTRAP_VERIFICATION_TASK, LINT_GRADUATION_TASK, SKILL_CONSOLIDATE_TASK,
};

pub const INTEGRITY_OVERRIDE: &str = "Kitchen: tests may be removed";
pub const MAX_BLOB_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_BLOBS: usize = 256;
pub const MAX_TOTAL_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileIntegrityCounts {
    pub removed_tests: usize,
    pub added_skips: usize,
    pub removed_or_changed_assertions: usize,
    pub added_stubs: usize,
}

impl FileIntegrityCounts {
    pub fn any(&self) -> bool {
        self.removed_tests > 0
            || self.added_skips > 0
            || self.removed_or_changed_assertions > 0
            || self.added_stubs > 0
    }
}

#[derive(Debug, Default)]
struct Inventory {
    tests: BTreeMap<String, usize>,
    registered: BTreeMap<String, usize>,
    skips: BTreeMap<String, usize>,
    assertions: BTreeMap<String, usize>,
    stubs: BTreeMap<String, usize>,
}

fn counter_sub_total(a: &BTreeMap<String, usize>, b: &BTreeMap<String, usize>) -> usize {
    a.iter()
        .map(|(k, &v)| v.saturating_sub(b.get(k).copied().unwrap_or(0)))
        .sum()
}

fn counter_sub_map(
    a: &BTreeMap<String, usize>,
    b: &BTreeMap<String, usize>,
) -> BTreeMap<String, usize> {
    let mut out = BTreeMap::new();
    for (k, &v) in a {
        let diff = v.saturating_sub(b.get(k).copied().unwrap_or(0));
        if diff > 0 {
            out.insert(k.clone(), diff);
        }
    }
    out
}

fn is_js_ext(ext: &str) -> bool {
    matches!(ext, "js" | "jsx" | "ts" | "tsx" | "cjs" | "mjs")
}

fn is_default_test_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    let file = parts.last().copied().unwrap_or_default();
    if parts
        .iter()
        .take(parts.len().saturating_sub(1))
        .any(|p| matches!(*p, "tests" | "test" | "__tests__"))
    {
        return true;
    }
    file.contains(".test.")
        || file.contains(".spec.")
        || (file.starts_with("test_") && file.ends_with(".py"))
        || file.ends_with("_test.py")
        || file == "tests.rs"
        || file.ends_with("_tests.rs")
        || file.ends_with("_test.rs")
}

fn inventory_source(path: &str, source: &str) -> Inventory {
    static RUST_FN: OnceLock<Regex> = OnceLock::new();
    static RUST_TEST: OnceLock<Regex> = OnceLock::new();
    static RUST_IGNORE: OnceLock<Regex> = OnceLock::new();
    static ASSERTION: OnceLock<Regex> = OnceLock::new();
    static STUB: OnceLock<Regex> = OnceLock::new();
    static PY_FN: OnceLock<Regex> = OnceLock::new();
    static PY_SKIP_DEC: OnceLock<Regex> = OnceLock::new();
    static JS_TEST: OnceLock<Regex> = OnceLock::new();

    let rust_fn = RUST_FN.get_or_init(|| Regex::new(r"\bfn\s+(\w+)\s*[(<]").unwrap());
    let rust_test = RUST_TEST.get_or_init(|| Regex::new(r"#\s*\[\s*(?:\w+::)*test\b").unwrap());
    let rust_ignore = RUST_IGNORE.get_or_init(|| Regex::new(r"#\s*\[\s*ignore\b").unwrap());
    let assertion = ASSERTION.get_or_init(|| {
        Regex::new(r"\b(?:assert(?:_\w+)?\b|expect\s*\(|self\.assert\w+\s*\()").unwrap()
    });
    let stub = STUB.get_or_init(|| Regex::new(r"\b(?:todo|unimplemented)!\s*\(").unwrap());
    let py_fn = PY_FN.get_or_init(|| Regex::new(r"^(?:async\s+)?def\s+(test_\w+)\s*\(").unwrap());
    let py_skip_dec =
        PY_SKIP_DEC.get_or_init(|| Regex::new(r"\b(?:skip|skipif|skipIf|skipUnless)\b").unwrap());
    let js_test = JS_TEST.get_or_init(|| {
        Regex::new(r#"\b(it|test)\s*(?:\.\s*(skip|only)\s*)?\(\s*["'`]([^\n"'`]*)["'`]"#).unwrap()
    });

    let mut result = Inventory::default();
    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default();
    let test_file = is_default_test_path(path);

    let lines: Vec<&str> = source
        .lines()
        .map(str::trim)
        .filter(|l| {
            !l.starts_with("//")
                && !l.starts_with("/*")
                && !l.starts_with('*')
                && !l.starts_with("# ")
        })
        .collect();

    if test_file && is_js_ext(ext) {
        let joined = lines.join("\n");
        for caps in js_test.captures_iter(&joined) {
            let kind = &caps[1];
            let name = &caps[3];
            let key = format!("{kind}:{name}");
            *result.tests.entry(key.clone()).or_default() += 1;
            if let Some(modifier) = caps.get(2) {
                *result
                    .skips
                    .entry(format!("{key}:{}", modifier.as_str()))
                    .or_default() += 1;
            }
        }
    }

    let mut seen_rust_test = false;
    let mut seen_rust_ignore = false;
    let mut seen_py_skip = false;

    for line in &lines {
        if ext == "rs" {
            if line.starts_with('#') {
                seen_rust_test |= rust_test.is_match(line);
                seen_rust_ignore |= rust_ignore.is_match(line);
            }
            if let Some(caps) = rust_fn.captures(line) {
                let name = caps[1].to_owned();
                if seen_rust_test {
                    *result.registered.entry(name.clone()).or_default() += 1;
                }
                if seen_rust_test || name.starts_with("test_") {
                    *result.tests.entry(name.clone()).or_default() += 1;
                }
                if seen_rust_ignore {
                    *result.skips.entry(name).or_default() += 1;
                }
                seen_rust_test = false;
                seen_rust_ignore = false;
            }
            if !test_file && stub.is_match(line) {
                *result.stubs.entry((*line).to_owned()).or_default() += 1;
            }
        } else if test_file && ext == "py" {
            if line.starts_with('@') && py_skip_dec.is_match(line) {
                seen_py_skip = true;
            } else if let Some(caps) = py_fn.captures(line) {
                let name = caps[1].to_owned();
                *result.tests.entry(name.clone()).or_default() += 1;
                if seen_py_skip {
                    *result.skips.entry(name).or_default() += 1;
                }
                seen_py_skip = false;
            }
        }
        if (test_file || ext == "rs") && assertion.is_match(line) {
            *result.assertions.entry((*line).to_owned()).or_default() += 1;
        }
    }
    result
}

/// Compare test declarations between `base` and `head` commits in `repo`.
pub async fn compare_commits(
    runner: &dyn CommandRunner,
    repo: &Path,
    base: &str,
    head: &str,
) -> Result<BTreeMap<String, FileIntegrityCounts>> {
    let raw = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "diff-tree".into(),
                "--no-commit-id".into(),
                "-r".into(),
                "-M".into(),
                "--raw".into(),
                "--no-abbrev".into(),
                "-z".into(),
                base.into(),
                head.into(),
            ],
        )
        .with_timeout(Duration::from_secs(90)),
    )
    .await?
    .stdout;

    let mut fields = raw.split(|&b| b == 0).peekable();
    let mut findings = BTreeMap::new();
    let mut blobs_scanned = 0usize;
    let mut bytes_scanned = 0usize;

    while let Some(header_bytes) = fields.next() {
        if header_bytes.is_empty() {
            continue;
        }
        let header = std::str::from_utf8(header_bytes)?;
        let parts: Vec<&str> = header.trim_start_matches(':').split_whitespace().collect();
        if parts.len() < 5 {
            continue;
        }
        let old_mode = GitFileMode::parse(parts[0])?;
        let new_mode = GitFileMode::parse(parts[1])?;
        let (old_oid, new_oid) = (parts[2], parts[3]);
        let status = GitDiffStatus::parse(parts[4])?;
        let old_path = std::str::from_utf8(fields.next().unwrap_or_default())?.to_owned();
        let new_path = if status.is_rename() {
            std::str::from_utf8(fields.next().unwrap_or_default())?.to_owned()
        } else {
            old_path.clone()
        };

        let before = read_blob_inventory(
            runner,
            repo,
            &old_path,
            old_mode,
            old_oid,
            &mut blobs_scanned,
            &mut bytes_scanned,
        )
        .await?;
        let after = read_blob_inventory(
            runner,
            repo,
            &new_path,
            new_mode,
            new_oid,
            &mut blobs_scanned,
            &mut bytes_scanned,
        )
        .await?;

        let mut removed = counter_sub_map(&before.tests, &after.tests);
        for (k, v) in counter_sub_map(&before.registered, &after.registered) {
            let entry = removed.entry(k).or_default();
            *entry = (*entry).max(v);
        }
        if old_path != new_path
            && is_default_test_path(&old_path)
            && !is_default_test_path(&new_path)
        {
            for (k, &v) in &before.tests {
                let entry = removed.entry(k.clone()).or_default();
                *entry = (*entry).max(v);
            }
        }
        let counts = FileIntegrityCounts {
            removed_tests: removed.values().sum(),
            added_skips: counter_sub_total(&after.skips, &before.skips),
            removed_or_changed_assertions: counter_sub_total(&before.assertions, &after.assertions),
            added_stubs: counter_sub_total(&after.stubs, &before.stubs),
        };
        if counts.any() {
            findings.insert(new_path, counts);
        }
    }
    Ok(findings)
}

async fn read_blob_inventory(
    runner: &dyn CommandRunner,
    repo: &Path,
    path: &str,
    mode: GitFileMode,
    oid: &str,
    blobs_scanned: &mut usize,
    bytes_scanned: &mut usize,
) -> Result<Inventory> {
    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default();
    let relevant = ext == "rs" || (is_default_test_path(path) && (is_js_ext(ext) || ext == "py"));
    if !relevant || !mode.is_regular_blob() {
        return Ok(Inventory::default());
    }
    *blobs_scanned += 1;
    ensure!(
        *blobs_scanned <= MAX_BLOBS,
        "Test integrity exceeded the source file budget and needs manual review"
    );
    let size_str = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "cat-file".into(),
                "-s".into(),
                oid.into(),
            ],
        ),
    )
    .await?
    .stdout_utf8()?;
    let size: usize = size_str.trim().parse()?;
    ensure!(
        size <= MAX_BLOB_BYTES,
        "Test integrity needs manual review of a source file over 8 MiB"
    );
    *bytes_scanned += size;
    ensure!(
        *bytes_scanned <= MAX_TOTAL_BYTES,
        "Test integrity exceeded the source byte budget and needs manual review"
    );
    let bytes = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "cat-file".into(),
                "blob".into(),
                oid.into(),
            ],
        )
        .with_max_stdout(MAX_BLOB_BYTES),
    )
    .await?
    .stdout;
    let source = String::from_utf8_lossy(&bytes);
    ensure!(
        !source.contains('\0'),
        "Test integrity needs manual review of a binary source file"
    );
    Ok(inventory_source(path, &source))
}

/// Whether findings require operator attention (unless explicitly overridden in instructions).
pub fn requires_attention(
    findings: &BTreeMap<String, FileIntegrityCounts>,
    instructions: &str,
) -> bool {
    let overridden = instructions.lines().any(|l| l == INTEGRITY_OVERRIDE);
    !overridden
        && findings
            .values()
            .any(|f| f.removed_tests > 0 || f.added_skips > 0)
}

/// Check staged candidate diff with Gitleaks built-in rules (`secret_scan.py::scan_staged`).
pub async fn scan_staged_secrets(runner: &dyn CommandRunner, repo: &Path) -> Result<()> {
    let diff = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "diff".into(),
                "--cached".into(),
                "--no-ext-diff".into(),
                "--no-textconv".into(),
                "--no-color".into(),
                "--no-renames".into(),
                "--text".into(),
                "--unified=3".into(),
                "--".into(),
            ],
        )
        .with_timeout(Duration::from_secs(120)),
    )
    .await?
    .stdout;
    scan_diff_bytes(&diff).await
}

/// Check a commit-range candidate diff (`base..head`) with Gitleaks built-in rules.
pub async fn scan_commit_range_secrets(
    runner: &dyn CommandRunner,
    repo: &Path,
    base: &str,
    head: &str,
) -> Result<()> {
    let diff = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "diff".into(),
                "--no-ext-diff".into(),
                "--no-textconv".into(),
                "--no-color".into(),
                "--no-renames".into(),
                "--text".into(),
                "--unified=3".into(),
                base.to_owned(),
                head.to_owned(),
                "--".into(),
            ],
        )
        .with_timeout(Duration::from_secs(120)),
    )
    .await?
    .stdout;
    scan_diff_bytes(&diff).await
}

async fn scan_diff_bytes(diff: &[u8]) -> Result<()> {
    if diff.is_empty() {
        return Ok(());
    }

    let tmp = tempfile::tempdir()?;
    let path_env = std::env::var("PATH").unwrap_or_default();
    let mut cmd = Command::new("gitleaks");
    cmd.args([
        "stdin",
        "--ignore-gitleaks-allow",
        "--redact",
        "--no-banner",
        "--exit-code",
        "23",
    ])
    .current_dir(tmp.path())
    .env_clear()
    .env("PATH", path_env)
    .env("HOME", tmp.path())
    .stdin(Stdio::piped())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);

    let mut child = cmd.spawn().map_err(|_| {
        anyhow!("The candidate secret scan could not complete. Check the controller scanner.")
    })?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(diff).await;
        let _ = stdin.shutdown().await;
    }
    let status = tokio::time::timeout(Duration::from_secs(120), child.wait())
        .await
        .map_err(|_| {
            anyhow!("The candidate secret scan could not complete. Check the controller scanner.")
        })??;

    match status.code() {
        Some(0) => Ok(()),
        Some(23) => bail!(
            "The candidate secret scan found sensitive content. Review the candidate before retrying."
        ),
        _ => bail!("The candidate secret scan could not complete. Check the controller scanner."),
    }
}

/// Protected paths whose modification requires policy/manual review (`pipeline.py::PROTECTED`).
pub const PROTECTED_PATHS: &[&str] = &[
    ".order-up.toml",
    ".orderup.toml",
    ".kitchen.toml",
    "scripts/",
    "nixos/",
    "justfile",
    "Justfile",
    "Makefile",
    ".cargo/",
    ".mbx.toml",
    ".github/",
    ".gitmodules",
    "AGENTS.md",
    ".agents/",
    "v2/scripts/",
    "v2/flake.nix",
    "v2/flake.lock",
    "flake.nix",
    "flake.lock",
    "nix/",
    "v2/nix/",
    "v2/AGENTS.md",
    ".ast-grep/",
    ".order-up/",
    "sgconfig.yml",
    "clippy.toml",
    ".clippy.toml",
];

pub fn protected_paths(paths: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for p in paths {
        let hit = is_protected_path(p);
        if hit && seen.insert(p.clone()) {
            out.push(p.clone());
        }
    }
    out
}

pub fn is_protected_path(p: &str) -> bool {
    p.ends_with("/AGENTS.md")
        || PROTECTED_PATHS.iter().any(|rule| {
            if let Some(dir) = rule.strip_suffix('/') {
                p == dir || p.starts_with(rule)
            } else {
                p == *rule || p.strip_prefix(*rule).is_some_and(|r| r.starts_with('/'))
            }
        })
}

/// Protected policy/build directory prefixes under which even `**/AGENTS.md`
/// must never be modified by `skill-consolidate` runs.
const SKILL_CONSOLIDATE_FORBIDDEN_PREFIXES: &[&str] = &[
    ".agents/",
    ".github/",
    ".cargo/",
    ".git/",
    "scripts/",
    "v2/scripts/",
    "nix/",
    "v2/nix/",
    "nixos/",
    ".order-up.toml/",
    ".orderup.toml/",
    ".kitchen.toml/",
    "flake.nix/",
    "flake.lock/",
    "v2/flake.nix/",
    "v2/flake.lock/",
    "justfile/",
    "Justfile/",
    "Makefile/",
    ".gitmodules/",
    ".ast-grep/",
    ".order-up/",
];

/// Returns true if `path` is an agent-guidance or skill file that an explicit
/// `skill-consolidate` maintenance run may propose updating in a draft PR for
/// human review (`AGENTS.md`, `.agents/skills/**`, or `**/AGENTS.md` outside
/// protected policy/build prefixes).
pub fn is_skill_consolidate_allowed_path(path: &str) -> bool {
    if path.is_empty() || path.starts_with('/') || path.contains('\\') || path.contains('\0') {
        return false;
    }
    if path
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return false;
    }
    if path == "AGENTS.md" {
        return true;
    }
    if let Some(rest) = path.strip_prefix(".agents/skills/") {
        return !rest.is_empty();
    }
    if path.ends_with("/AGENTS.md") {
        return !SKILL_CONSOLIDATE_FORBIDDEN_PREFIXES
            .iter()
            .any(|prefix| path.starts_with(prefix));
    }
    false
}

/// Returns true if `path` is a verification manifest or skill file that an
/// explicit `bootstrap-verification` run may propose in a human-reviewed draft
/// PR (`.order-up.toml` or `.agents/skills/**`).
pub fn is_bootstrap_verification_allowed_path(path: &str) -> bool {
    if path.is_empty() || path.starts_with('/') || path.contains('\\') || path.contains('\0') {
        return false;
    }
    if path
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return false;
    }
    if path == ".order-up.toml" {
        return true;
    }
    if let Some(rest) = path.strip_prefix(".agents/skills/") {
        return !rest.is_empty();
    }
    false
}

fn is_safe_lint_yaml_filename(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".yml") else {
        return false;
    };
    if stem.is_empty() || name.len() > 128 || name.contains('/') || stem.contains("..") {
        return false;
    }
    let mut chars = stem.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphanumeric()
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Returns true if `path` is a declarative lint file that an explicit
/// `lint-graduation` upkeep run may propose in a human-reviewed draft PR:
/// `.ast-grep/rules/<name>.yml`, `.ast-grep/tests/<name>.yml`, or root `clippy.toml`.
pub fn is_lint_graduation_allowed_path(path: &str) -> bool {
    if path.is_empty() || path.starts_with('/') || path.contains('\\') || path.contains('\0') {
        return false;
    }
    if path
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return false;
    }
    if path == "clippy.toml" {
        return true;
    }
    if let Some(rest) = path.strip_prefix(".ast-grep/rules/") {
        return is_safe_lint_yaml_filename(rest);
    }
    if let Some(rest) = path.strip_prefix(".ast-grep/tests/") {
        return is_safe_lint_yaml_filename(rest);
    }
    false
}

/// Task-scoped integrity policy governing protected paths and Git file modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IntegrityTaskPolicy {
    /// Standard development / maintenance tasks: reject edits to protected paths
    /// unless root `AGENTS.md` in-place regular-file edits are opted in by target.
    Ordinary { allow_root_agents_md_edits: bool },
    /// `skill-consolidate` maintenance task: strict allowlist (`AGENTS.md`,
    /// `.agents/skills/**`, non-protected `**/AGENTS.md`) as non-executable regular files.
    SkillConsolidate,
    /// `bootstrap-verification` task: strict allowlist (`.order-up.toml`,
    /// `.agents/skills/**`) as non-executable regular files.
    BootstrapVerification,
    /// `lint-graduation` upkeep task: strict declarative allowlist (`.ast-grep/rules/*.yml`,
    /// `.ast-grep/tests/*.yml`, and root `clippy.toml`) as non-executable regular files.
    LintGraduation,
}

impl IntegrityTaskPolicy {
    /// Resolves the integrity policy for an optional `task_kind` and target opt-in.
    pub fn from_task_kind(task_kind: Option<&str>, allow_root_agents_md_edits: bool) -> Self {
        match task_kind {
            Some(SKILL_CONSOLIDATE_TASK) => Self::SkillConsolidate,
            Some(BOOTSTRAP_VERIFICATION_TASK) => Self::BootstrapVerification,
            Some(LINT_GRADUATION_TASK) => Self::LintGraduation,
            _ => Self::Ordinary {
                allow_root_agents_md_edits,
            },
        }
    }

    /// Returns true if `path` alone violates this task policy.
    pub fn is_path_violation(self, path: &str) -> bool {
        match self {
            Self::SkillConsolidate => !is_skill_consolidate_allowed_path(path),
            Self::BootstrapVerification => !is_bootstrap_verification_allowed_path(path),
            Self::LintGraduation => !is_lint_graduation_allowed_path(path),
            Self::Ordinary { .. } => is_protected_path(path),
        }
    }

    /// Returns a violation description if `entry` violates this task policy.
    pub fn entry_violation(self, entry: &RawDiffEntry) -> Option<String> {
        match self {
            Self::SkillConsolidate => {
                if !is_skill_consolidate_allowed_path(&entry.path) {
                    Some(entry.path.clone())
                } else if !entry.new_mode.is_absent_or_non_executable_regular() {
                    Some(format!(
                        "{} (disallowed mode {})",
                        entry.path, entry.new_mode
                    ))
                } else {
                    None
                }
            }
            Self::BootstrapVerification => {
                if !is_bootstrap_verification_allowed_path(&entry.path) {
                    Some(entry.path.clone())
                } else if !entry.new_mode.is_absent_or_non_executable_regular() {
                    Some(format!(
                        "{} (disallowed mode {})",
                        entry.path, entry.new_mode
                    ))
                } else {
                    None
                }
            }
            Self::LintGraduation => {
                if !is_lint_graduation_allowed_path(&entry.path) {
                    Some(entry.path.clone())
                } else if !entry.new_mode.is_absent_or_non_executable_regular() {
                    Some(format!(
                        "{} (disallowed mode {})",
                        entry.path, entry.new_mode
                    ))
                } else {
                    None
                }
            }
            Self::Ordinary {
                allow_root_agents_md_edits,
            } => {
                if allow_root_agents_md_edits
                    && entry.path == "AGENTS.md"
                    && entry.is_regular_in_place_edit()
                {
                    None
                } else if is_protected_path(&entry.path) {
                    if entry.new_mode.is_symlink_or_gitlink() {
                        Some(format!(
                            "{} (disallowed mode {})",
                            entry.path, entry.new_mode
                        ))
                    } else {
                        Some(entry.path.clone())
                    }
                } else {
                    None
                }
            }
        }
    }
}

/// Task-aware protected-path filter.
///
/// For all ordinary tasks (`None`, `"implement"`, `"flaky-test"`,
/// `"dependency-update"`, `"regression-fix"`, etc.), this matches
/// [`protected_paths`] verbatim and keeps `.order-up.toml`, `AGENTS.md`, and
/// `.agents/` strictly protected.
///
/// For an explicit `"skill-consolidate"` maintenance task, this enforces a
/// **strict allowlist** ([`is_skill_consolidate_allowed_path`]).
///
/// For an explicit `"bootstrap-verification"` task, this enforces a **strict
/// allowlist** ([`is_bootstrap_verification_allowed_path`]): only root
/// `.order-up.toml` and `.agents/skills/**`.
pub fn protected_paths_for_task(paths: &[String], task_kind: Option<&str>) -> Vec<String> {
    let policy = IntegrityTaskPolicy::from_task_kind(task_kind, false);
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for p in paths {
        if policy.is_path_violation(p) && seen.insert(p.clone()) {
            out.push(p.clone());
        }
    }
    out
}

/// Typed 6-digit octal Git tree/index file mode reported by `git diff --raw`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GitFileMode {
    /// Absent entry (`000000`, e.g. newly added `old_mode` or deleted `new_mode`).
    Absent,
    /// Non-executable regular file (`100644`).
    Regular,
    /// Executable regular file (`100755`).
    Executable,
    /// Symbolic link (`120000`).
    Symlink,
    /// Submodule gitlink (`160000`).
    Gitlink,
    /// Directory / tree entry (`040000`).
    Tree,
    /// Any other valid 6-digit octal mode reported by Git.
    Other(u32),
}

impl GitFileMode {
    /// Parses a 6-digit octal Git mode string (e.g. `"100644"`, `"000000"`, `"120000"`).
    pub fn parse(raw: &str) -> Result<Self> {
        ensure!(
            raw.len() == 6 && raw.bytes().all(|b| matches!(b, b'0'..=b'7')),
            "Invalid git file mode `{raw}`"
        );
        let value = u32::from_str_radix(raw, 8)
            .with_context(|| format!("Invalid octal git file mode `{raw}`"))?;
        Ok(match value {
            0o000_000 => Self::Absent,
            0o100_644 => Self::Regular,
            0o100_755 => Self::Executable,
            0o120_000 => Self::Symlink,
            0o160_000 => Self::Gitlink,
            0o040_000 => Self::Tree,
            other => Self::Other(other),
        })
    }

    /// Underlying octal mode bits (`0o000000..=0o777777`).
    pub const fn raw_octal(self) -> u32 {
        match self {
            Self::Absent => 0o000_000,
            Self::Regular => 0o100_644,
            Self::Executable => 0o100_755,
            Self::Symlink => 0o120_000,
            Self::Gitlink => 0o160_000,
            Self::Tree => 0o040_000,
            Self::Other(bits) => bits,
        }
    }

    /// Returns true for regular file blobs (`100644` or `100755`).
    pub const fn is_regular_blob(self) -> bool {
        matches!(self, Self::Regular | Self::Executable)
    }

    /// Returns true for absent (`000000`) or non-executable regular file (`100644`).
    pub const fn is_absent_or_non_executable_regular(self) -> bool {
        matches!(self, Self::Absent | Self::Regular)
    }

    /// Returns true for symbolic links (`120000`) or submodule gitlinks (`160000`).
    pub const fn is_symlink_or_gitlink(self) -> bool {
        matches!(self, Self::Symlink | Self::Gitlink)
    }
}

impl fmt::Display for GitFileMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:06o}", self.raw_octal())
    }
}

impl Serialize for GitFileMode {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for GitFileMode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// Validated Git rename/copy similarity score (`0..=100`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SimilarityScore(u8);

impl SimilarityScore {
    /// Constructs a validated similarity percentage (`0..=100`).
    pub fn new(percent: u8) -> Result<Self> {
        ensure!(
            percent <= 100,
            "Invalid git similarity score `{percent}` (must be 0..=100)"
        );
        Ok(Self(percent))
    }

    /// Parses a 1..=3 digit ASCII similarity score (e.g. `"100"`, `"095"`, `"85"`).
    pub fn parse(raw: &str) -> Result<Self> {
        ensure!(
            !raw.is_empty() && raw.len() <= 3 && raw.bytes().all(|b| b.is_ascii_digit()),
            "Invalid git similarity score `{raw}`"
        );
        let value: u8 = raw
            .parse()
            .with_context(|| format!("Invalid git similarity score `{raw}`"))?;
        Self::new(value)
    }

    /// Percentage value (`0..=100`).
    pub const fn percent(self) -> u8 {
        self.0
    }
}

impl fmt::Display for SimilarityScore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:03}", self.0)
    }
}

/// Metadata attached to a Git rename (`R`) or copy (`C`) diff status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScoredTransfer {
    pub score: Option<SimilarityScore>,
}

/// Typed status code reported by `git diff --raw` / `git diff-tree --raw`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GitDiffStatus {
    /// Added (`A`).
    Added,
    /// Deleted (`D`).
    Deleted,
    /// Modified (`M`).
    Modified,
    /// File type changed (`T`, e.g. regular file <-> symlink).
    TypeChanged,
    /// Unmerged (`U`).
    Unmerged,
    /// Unknown (`X`).
    Unknown,
    /// Pairing broken (`B`).
    PairingBroken,
    /// Renamed (`R` or `R000..R100`).
    Renamed(ScoredTransfer),
    /// Copied (`C` or `C000..C100`).
    Copied(ScoredTransfer),
}

impl GitDiffStatus {
    /// Parses a raw Git diff status column (`A`, `D`, `M`, `T`, `U`, `X`, `B`, `R[NNN]`, `C[NNN]`).
    pub fn parse(raw: &str) -> Result<Self> {
        match raw {
            "A" => Ok(Self::Added),
            "D" => Ok(Self::Deleted),
            "M" => Ok(Self::Modified),
            "T" => Ok(Self::TypeChanged),
            "U" => Ok(Self::Unmerged),
            "X" => Ok(Self::Unknown),
            "B" => Ok(Self::PairingBroken),
            _ => {
                if let Some(rest) = raw.strip_prefix('R') {
                    let score = if rest.is_empty() {
                        None
                    } else {
                        Some(SimilarityScore::parse(rest)?)
                    };
                    Ok(Self::Renamed(ScoredTransfer { score }))
                } else if let Some(rest) = raw.strip_prefix('C') {
                    let score = if rest.is_empty() {
                        None
                    } else {
                        Some(SimilarityScore::parse(rest)?)
                    };
                    Ok(Self::Copied(ScoredTransfer { score }))
                } else {
                    bail!("Invalid git diff status `{raw}`")
                }
            }
        }
    }

    /// Returns true for renamed (`R*`) entries.
    pub const fn is_rename(self) -> bool {
        matches!(self, Self::Renamed(_))
    }

    /// Returns true for renamed (`R*`) or copied (`C*`) entries.
    pub const fn is_rename_or_copy(self) -> bool {
        matches!(self, Self::Renamed(_) | Self::Copied(_))
    }

    /// Returns true for modified (`M`) entries.
    pub const fn is_modified(self) -> bool {
        matches!(self, Self::Modified)
    }

    /// Returns true for deleted (`D`) entries.
    pub const fn is_deleted(self) -> bool {
        matches!(self, Self::Deleted)
    }
}

impl fmt::Display for GitDiffStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Added => f.write_str("A"),
            Self::Deleted => f.write_str("D"),
            Self::Modified => f.write_str("M"),
            Self::TypeChanged => f.write_str("T"),
            Self::Unmerged => f.write_str("U"),
            Self::Unknown => f.write_str("X"),
            Self::PairingBroken => f.write_str("B"),
            Self::Renamed(ScoredTransfer { score: None }) => f.write_str("R"),
            Self::Renamed(ScoredTransfer { score: Some(s) }) => write!(f, "R{s}"),
            Self::Copied(ScoredTransfer { score: None }) => f.write_str("C"),
            Self::Copied(ScoredTransfer { score: Some(s) }) => write!(f, "C{s}"),
        }
    }
}

impl Serialize for GitDiffStatus {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for GitDiffStatus {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// One changed path entry parsed from `git diff --raw --no-renames -z`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawDiffEntry {
    pub old_mode: GitFileMode,
    pub new_mode: GitFileMode,
    pub status: GitDiffStatus,
    pub path: String,
}

impl RawDiffEntry {
    /// Returns true when the entry is an in-place modification (`M`) of a non-executable
    /// regular file (`100644` -> `100644`).
    pub const fn is_regular_in_place_edit(&self) -> bool {
        matches!(
            (self.old_mode, self.new_mode, self.status),
            (
                GitFileMode::Regular,
                GitFileMode::Regular,
                GitDiffStatus::Modified
            )
        )
    }

    /// Returns true when the entry deletes (`D`) a non-executable regular file
    /// (`100644` -> `000000`).
    pub const fn is_regular_deletion(&self) -> bool {
        matches!(
            (self.old_mode, self.new_mode, self.status),
            (
                GitFileMode::Regular,
                GitFileMode::Absent,
                GitDiffStatus::Deleted
            )
        )
    }
}

/// Parses NUL-delimited `git diff --raw --no-renames -z` output without
/// C-quoting ambiguity.
pub fn parse_git_diff_raw_z(raw: &str) -> Result<Vec<RawDiffEntry>> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let mut parts = raw.split('\0').peekable();
    let mut out = Vec::new();
    while let Some(meta) = parts.next() {
        if meta.is_empty() {
            if parts.peek().is_none() {
                break;
            }
            bail!("Malformed git diff --raw -z metadata entry");
        }
        let rest = meta
            .strip_prefix(':')
            .ok_or_else(|| anyhow!("Malformed git diff --raw -z header: {meta}"))?;
        let cols: Vec<&str> = rest.split(' ').collect();
        ensure!(
            cols.len() == 5,
            "Malformed git diff --raw -z header columns: {meta}"
        );
        let old_mode = GitFileMode::parse(cols[0])
            .with_context(|| format!("Invalid git file mode in diff --raw -z header: {meta}"))?;
        let new_mode = GitFileMode::parse(cols[1])
            .with_context(|| format!("Invalid git file mode in diff --raw -z header: {meta}"))?;
        let status = GitDiffStatus::parse(cols[4])
            .with_context(|| format!("Invalid git diff status in diff --raw -z header: {meta}"))?;
        let path = parts
            .next()
            .ok_or_else(|| anyhow!("Missing path in git diff --raw -z output"))?;
        if status.is_rename_or_copy() {
            let dst = parts
                .next()
                .ok_or_else(|| anyhow!("Missing rename destination in git diff --raw -z output"))?;
            out.push(RawDiffEntry {
                old_mode,
                new_mode: GitFileMode::Absent,
                status,
                path: path.to_owned(),
            });
            out.push(RawDiffEntry {
                old_mode,
                new_mode,
                status,
                path: dst.to_owned(),
            });
        } else {
            out.push(RawDiffEntry {
                old_mode,
                new_mode,
                status,
                path: path.to_owned(),
            });
        }
    }
    Ok(out)
}

/// Validates changed diff entries (path + git file mode) against task-specific
/// policy rules.
///
/// - For `"skill-consolidate"`: enforces the strict path allowlist
///   ([`is_skill_consolidate_allowed_path`]) AND requires `new_mode` to be
///   [`GitFileMode::Absent`] (`000000`) or [`GitFileMode::Regular`] (`100644`),
///   blocking symlinks (`120000`), gitlinks (`160000`), and executables (`100755`).
/// - For all other tasks: rejects any entry targeting a protected path
///   (including bare protected directory names shadowed by `120000`/`160000`
///   symlinks/gitlinks).
pub fn protected_diff_entries_for_task(
    entries: &[RawDiffEntry],
    task_kind: Option<&str>,
) -> Vec<String> {
    protected_diff_entries_for_target(entries, task_kind, false)
}

/// Only the trusted registry can opt a target in. Keep path-only checks strict
/// for receipt reuse, automatic conflict resolution and unscoped callers.
pub fn protected_diff_entries_for_target(
    entries: &[RawDiffEntry],
    task_kind: Option<&str>,
    allow_root_agents_md_edits: bool,
) -> Vec<String> {
    let policy = IntegrityTaskPolicy::from_task_kind(task_kind, allow_root_agents_md_edits);
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for entry in entries {
        if let Some(reason) = policy.entry_violation(entry) {
            if seen.insert(reason.clone()) {
                out.push(reason);
            }
        }
    }
    out
}

/// Runs `git diff --raw --no-renames -z <base> <head>` and parses the entries.
pub async fn diff_raw_entries(
    runner: &dyn CommandRunner,
    repo: &Path,
    base: &str,
    head: &str,
) -> Result<Vec<RawDiffEntry>> {
    let out = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-c".into(),
                "core.fsmonitor=false".into(),
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "diff".into(),
                "--raw".into(),
                "--no-renames".into(),
                "-z".into(),
                base.to_owned(),
                head.to_owned(),
            ],
        )
        .with_timeout(Duration::from_secs(30)),
    )
    .await?
    .stdout_utf8()?;
    parse_git_diff_raw_z(&out)
}

/// Runs `git diff --cached --raw --no-renames -z` and parses the staged entries.
pub async fn diff_cached_raw_entries(
    runner: &dyn CommandRunner,
    repo: &Path,
) -> Result<Vec<RawDiffEntry>> {
    let out = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-c".into(),
                "core.fsmonitor=false".into(),
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "diff".into(),
                "--cached".into(),
                "--raw".into(),
                "--no-renames".into(),
                "-z".into(),
            ],
        )
        .with_timeout(Duration::from_secs(30)),
    )
    .await?
    .stdout_utf8()?;
    parse_git_diff_raw_z(&out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reviewed_root_guidance_edits_are_target_scoped_and_regular_file_only() {
        let entry = RawDiffEntry {
            old_mode: GitFileMode::Regular,
            new_mode: GitFileMode::Regular,
            status: GitDiffStatus::Modified,
            path: "AGENTS.md".into(),
        };
        let edits = std::slice::from_ref(&entry);
        assert_eq!(
            protected_diff_entries_for_target(edits, None, false),
            ["AGENTS.md"]
        );
        assert!(protected_diff_entries_for_target(edits, Some("implement"), true).is_empty());
        assert!(protected_diff_entries_for_target(edits, None, true).is_empty());
        assert_eq!(
            protected_diff_entries_for_target(edits, Some(BOOTSTRAP_VERIFICATION_TASK), true),
            ["AGENTS.md"]
        );
        for path in [
            "src/AGENTS.md",
            ".agents/skills/a.md",
            ".github/workflows/ci.yml",
            ".order-up.toml",
        ] {
            let other = RawDiffEntry {
                path: path.into(),
                ..entry.clone()
            };
            assert_eq!(
                protected_diff_entries_for_target(&[entry.clone(), other], None, true),
                [path]
            );
        }
        for (status, old_mode, new_mode) in [
            (
                GitDiffStatus::Deleted,
                GitFileMode::Regular,
                GitFileMode::Absent,
            ),
            (
                GitDiffStatus::Added,
                GitFileMode::Absent,
                GitFileMode::Regular,
            ),
            (
                GitDiffStatus::TypeChanged,
                GitFileMode::Regular,
                GitFileMode::Symlink,
            ),
            (
                GitDiffStatus::Modified,
                GitFileMode::Regular,
                GitFileMode::Executable,
            ),
            (
                GitDiffStatus::TypeChanged,
                GitFileMode::Gitlink,
                GitFileMode::Regular,
            ),
        ] {
            let other = RawDiffEntry {
                status,
                old_mode,
                new_mode,
                ..entry.clone()
            };
            assert!(!protected_diff_entries_for_target(&[other], None, true).is_empty());
        }
    }

    #[test]
    fn git_file_mode_and_diff_status_round_trip_and_reject_invalid_tokens() {
        for (raw, expected) in [
            ("000000", GitFileMode::Absent),
            ("100644", GitFileMode::Regular),
            ("100755", GitFileMode::Executable),
            ("120000", GitFileMode::Symlink),
            ("160000", GitFileMode::Gitlink),
            ("040000", GitFileMode::Tree),
            ("100664", GitFileMode::Other(0o100_664)),
        ] {
            let parsed = GitFileMode::parse(raw).unwrap();
            assert_eq!(parsed, expected);
            assert_eq!(parsed.to_string(), raw);
            let json = serde_json::to_string(&parsed).unwrap();
            assert_eq!(json, format!("\"{raw}\""));
            assert_eq!(serde_json::from_str::<GitFileMode>(&json).unwrap(), parsed);
        }
        for invalid_mode in ["", "10064", "1006444", "100688", "abcdef"] {
            assert!(GitFileMode::parse(invalid_mode).is_err());
        }

        for (raw, expected) in [
            ("A", GitDiffStatus::Added),
            ("D", GitDiffStatus::Deleted),
            ("M", GitDiffStatus::Modified),
            ("T", GitDiffStatus::TypeChanged),
            ("U", GitDiffStatus::Unmerged),
            ("X", GitDiffStatus::Unknown),
            ("B", GitDiffStatus::PairingBroken),
            ("R", GitDiffStatus::Renamed(ScoredTransfer { score: None })),
            (
                "R100",
                GitDiffStatus::Renamed(ScoredTransfer {
                    score: Some(SimilarityScore::new(100).unwrap()),
                }),
            ),
            (
                "C095",
                GitDiffStatus::Copied(ScoredTransfer {
                    score: Some(SimilarityScore::new(95).unwrap()),
                }),
            ),
        ] {
            let parsed = GitDiffStatus::parse(raw).unwrap();
            assert_eq!(parsed, expected);
            assert_eq!(parsed.to_string(), raw);
            let json = serde_json::to_string(&parsed).unwrap();
            assert_eq!(json, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<GitDiffStatus>(&json).unwrap(),
                parsed
            );
        }
        for invalid_status in ["", "Z", "R101", "R999", "Cabc", "MM"] {
            assert!(GitDiffStatus::parse(invalid_status).is_err());
        }
    }

    #[test]
    fn both_justfile_spellings_require_review() {
        let paths = ["justfile", "Justfile", "src/main.rs"].map(String::from);
        assert_eq!(protected_paths(&paths), &paths[..2]);
    }

    #[test]
    fn ordinary_tasks_strictly_protect_agents_and_skills() {
        let paths: Vec<String> = [
            "AGENTS.md",
            "crates/order-up-core/AGENTS.md",
            "v2/AGENTS.md",
            ".agents/skills/rust-hygiene/SKILL.md",
            ".agents/hooks/pre-commit.sh",
            ".agents",
            "scripts",
            "src/lib.rs",
        ]
        .into_iter()
        .map(ToOwned::to_owned)
        .collect();

        for kind in [
            None,
            Some("implement"),
            Some("flaky-test"),
            Some("regression-fix"),
            Some("dependency-update"),
        ] {
            let flagged = protected_paths_for_task(&paths, kind);
            assert_eq!(
                flagged,
                vec![
                    "AGENTS.md",
                    "crates/order-up-core/AGENTS.md",
                    "v2/AGENTS.md",
                    ".agents/skills/rust-hygiene/SKILL.md",
                    ".agents/hooks/pre-commit.sh",
                    ".agents",
                    "scripts",
                ],
                "task_kind={kind:?} must keep AGENTS.md and .agents/ protected"
            );
        }
    }

    #[test]
    fn skill_consolidate_enforces_strict_allowlist_and_blocks_protected_prefixes() {
        let paths: Vec<String> = [
            // Allowed paths:
            "AGENTS.md",
            "crates/order-up-core/AGENTS.md",
            "v2/AGENTS.md",
            ".agents/skills/rust-hygiene/SKILL.md",
            ".agents/skills/db-migrations/references/rules.md",
            // Rejected: source/docs outside allowlist:
            "src/lib.rs",
            "Cargo.toml",
            "README.md",
            // Rejected: AGENTS.md under protected prefixes:
            "scripts/AGENTS.md",
            "v2/scripts/AGENTS.md",
            "nix/AGENTS.md",
            "v2/nix/AGENTS.md",
            "nixos/AGENTS.md",
            ".agents/hooks/AGENTS.md",
            ".github/AGENTS.md",
            ".cargo/AGENTS.md",
            ".git/AGENTS.md",
            ".order-up.toml/AGENTS.md",
            "flake.nix/AGENTS.md",
            "Justfile/AGENTS.md",
            // Rejected: malformed / traversal / non-skill paths:
            "",
            "/AGENTS.md",
            "./AGENTS.md",
            ".agents/skills/",
            ".agents/skills/foo//SKILL.md",
            ".agents/skills/foo/./SKILL.md",
            ".agents/skills/../policy.toml",
            ".agents\\skills\\SKILL.md",
            "AGENTS.md\0evil",
            ".agents/hooks/pre-commit.sh",
            ".order-up.toml",
            ".orderup.toml",
            ".kitchen.toml",
            "scripts/local-gate.sh",
            "flake.nix",
            "flake.lock",
            "nix/verifier.nix",
            ".github/workflows/ci.yml",
            ".cargo/config.toml",
            "Makefile",
            "justfile",
            "Justfile",
            ".gitmodules",
        ]
        .into_iter()
        .map(ToOwned::to_owned)
        .collect();

        let flagged = protected_paths_for_task(&paths, Some(SKILL_CONSOLIDATE_TASK));
        assert!(!flagged.contains(&"AGENTS.md".to_owned()));
        assert!(!flagged.contains(&"crates/order-up-core/AGENTS.md".to_owned()));
        assert!(!flagged.contains(&"v2/AGENTS.md".to_owned()));
        assert!(!flagged.contains(&".agents/skills/rust-hygiene/SKILL.md".to_owned()));
        assert!(!flagged.contains(&".agents/skills/db-migrations/references/rules.md".to_owned()));

        for must_reject in [
            "Justfile",
            "src/lib.rs",
            "Cargo.toml",
            "README.md",
            "scripts/AGENTS.md",
            "v2/scripts/AGENTS.md",
            "nix/AGENTS.md",
            "v2/nix/AGENTS.md",
            "nixos/AGENTS.md",
            ".agents/hooks/AGENTS.md",
            ".github/AGENTS.md",
            ".cargo/AGENTS.md",
            ".git/AGENTS.md",
            ".order-up.toml/AGENTS.md",
            "flake.nix/AGENTS.md",
            "Justfile/AGENTS.md",
            "",
            "/AGENTS.md",
            "./AGENTS.md",
            ".agents/skills/",
            ".agents/skills/foo//SKILL.md",
            ".agents/skills/foo/./SKILL.md",
            ".agents/skills/../policy.toml",
            ".agents\\skills\\SKILL.md",
            "AGENTS.md\0evil",
            ".agents/hooks/pre-commit.sh",
            ".order-up.toml",
            "scripts/local-gate.sh",
            "flake.nix",
            "nix/verifier.nix",
        ] {
            assert!(
                flagged.contains(&must_reject.to_owned()),
                "skill-consolidate must reject `{must_reject}`"
            );
        }
    }

    #[test]
    fn raw_diff_parser_and_mode_guard_reject_symlinks_gitlinks_and_executables() {
        let raw = concat!(
            ":000000 100644 0000000000000000000000000000000000000000 1111111111111111111111111111111111111111 A\0",
            ".agents/skills/hygiene/SKILL.md\0",
            ":100644 000000 2222222222222222222222222222222222222222 0000000000000000000000000000000000000000 D\0",
            ".agents/skills/old/SKILL.md\0",
            ":000000 120000 0000000000000000000000000000000000000000 3333333333333333333333333333333333333333 A\0",
            "AGENTS.md\0",
            ":000000 160000 0000000000000000000000000000000000000000 4444444444444444444444444444444444444444 A\0",
            ".agents/skills/submod\0",
            ":100644 100755 5555555555555555555555555555555555555555 5555555555555555555555555555555555555555 M\0",
            ".agents/skills/run/SKILL.md\0",
            ":100644 100644 6666666666666666666666666666666666666666 7777777777777777777777777777777777777777 M\0",
            "src/lib.rs\0",
        );
        let entries = parse_git_diff_raw_z(raw).unwrap();
        assert_eq!(entries.len(), 6);

        let skill_flagged = protected_diff_entries_for_task(&entries, Some(SKILL_CONSOLIDATE_TASK));
        assert_eq!(
            skill_flagged,
            vec![
                "AGENTS.md (disallowed mode 120000)",
                ".agents/skills/submod (disallowed mode 160000)",
                ".agents/skills/run/SKILL.md (disallowed mode 100755)",
                "src/lib.rs",
            ]
        );

        // Ordinary tasks reject all AGENTS.md and .agents/ entries, flagging 120000/160000 modes too,
        // while allowing regular `src/lib.rs`.
        let ordinary_flagged = protected_diff_entries_for_task(&entries, Some("implement"));
        assert!(ordinary_flagged.contains(&".agents/skills/hygiene/SKILL.md".to_owned()));
        assert!(ordinary_flagged.contains(&"AGENTS.md (disallowed mode 120000)".to_owned()));
        assert!(
            ordinary_flagged.contains(&".agents/skills/submod (disallowed mode 160000)".to_owned())
        );
        assert!(!ordinary_flagged.contains(&"src/lib.rs".to_owned()));
    }

    #[test]
    fn bootstrap_verification_allowlists_only_manifest_and_skills_as_regular_files() {
        let allowed = vec![
            ".order-up.toml".to_owned(),
            ".agents/skills/verify-demo/SKILL.md".to_owned(),
            ".agents/skills/verify-demo/features/login.md".to_owned(),
        ];
        assert!(protected_paths_for_task(&allowed, Some(BOOTSTRAP_VERIFICATION_TASK)).is_empty());
        // Ordinary tasks and skill-consolidate still reject `.order-up.toml`!
        assert!(
            protected_paths_for_task(&[".order-up.toml".to_owned()], Some("implement"))
                .contains(&".order-up.toml".to_owned())
        );
        assert!(protected_paths_for_task(
            &[".order-up.toml".to_owned()],
            Some(SKILL_CONSOLIDATE_TASK)
        )
        .contains(&".order-up.toml".to_owned()));

        for must_reject in [
            "AGENTS.md",
            "src/lib.rs",
            ".github/workflows/ci.yml",
            "scripts/check.sh",
            "flake.nix",
            ".orderup.toml",
            ".kitchen.toml",
            ".mbx.toml",
            ".agents/hooks/pre-commit",
            ".agents/skills/../escape.md",
        ] {
            assert_eq!(
                protected_paths_for_task(
                    &[must_reject.to_owned()],
                    Some(BOOTSTRAP_VERIFICATION_TASK)
                ),
                vec![must_reject.to_owned()],
                "bootstrap-verification must reject `{must_reject}`"
            );
        }

        let raw_bad_modes = concat!(
            ":000000 120000 0000000000000000000000000000000000000000 1111111111111111111111111111111111111111 A\0",
            ".order-up.toml\0",
            ":000000 100755 0000000000000000000000000000000000000000 2222222222222222222222222222222222222222 A\0",
            ".agents/skills/verify-demo/SKILL.md\0",
        );
        let entries = parse_git_diff_raw_z(raw_bad_modes).unwrap();
        let flagged = protected_diff_entries_for_task(&entries, Some(BOOTSTRAP_VERIFICATION_TASK));
        assert_eq!(
            flagged,
            vec![
                ".order-up.toml (disallowed mode 120000)",
                ".agents/skills/verify-demo/SKILL.md (disallowed mode 100755)",
            ]
        );
    }

    #[test]
    fn lint_graduation_allowlists_only_declarative_lint_files_as_regular_files() {
        let allowed = vec![
            ".ast-grep/rules/no-unwrap.yml".to_owned(),
            ".ast-grep/tests/no-unwrap.yml".to_owned(),
            "clippy.toml".to_owned(),
        ];
        assert!(protected_paths_for_task(&allowed, Some(LINT_GRADUATION_TASK)).is_empty());

        // Ordinary tasks protect .ast-grep/, sgconfig.yml, clippy.toml, and .clippy.toml.
        for ordinary_protected in [
            ".ast-grep/rules/no-unwrap.yml",
            ".ast-grep/tests/no-unwrap.yml",
            "sgconfig.yml",
            "clippy.toml",
            ".clippy.toml",
        ] {
            assert_eq!(
                protected_paths_for_task(&[ordinary_protected.to_owned()], Some("implement")),
                vec![ordinary_protected.to_owned()],
                "ordinary task must protect `{ordinary_protected}`"
            );
        }

        for must_reject in [
            ".order-up.toml",
            "sgconfig.yml",
            ".clippy.toml",
            ".ast-grep/sgconfig.yml",
            ".ast-grep/rules/nested/rule.yml",
            ".ast-grep/rules/rule.yaml",
            ".ast-grep/rules/v1..v2.yml",
            ".ast-grep/rules/../escape.yml",
            ".ast-grep/tests/.hidden.yml",
            "scripts/check.sh",
            "nix/default.nix",
            "src/lib.rs",
            "AGENTS.md",
            ".agents/skills/verify-demo/SKILL.md",
        ] {
            assert_eq!(
                protected_paths_for_task(&[must_reject.to_owned()], Some(LINT_GRADUATION_TASK)),
                vec![must_reject.to_owned()],
                "lint-graduation must reject `{must_reject}`"
            );
        }

        let raw_bad_modes = concat!(
            ":000000 120000 0000000000000000000000000000000000000000 1111111111111111111111111111111111111111 A\0",
            ".ast-grep/rules/no-unwrap.yml\0",
            ":000000 100755 0000000000000000000000000000000000000000 2222222222222222222222222222222222222222 A\0",
            "clippy.toml\0",
        );
        let entries = parse_git_diff_raw_z(raw_bad_modes).unwrap();
        let flagged = protected_diff_entries_for_task(&entries, Some(LINT_GRADUATION_TASK));
        assert_eq!(
            flagged,
            vec![
                ".ast-grep/rules/no-unwrap.yml (disallowed mode 120000)",
                "clippy.toml (disallowed mode 100755)",
            ]
        );
    }
}
