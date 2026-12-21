//! Cheap static dead-dependency-item scanner (`LAB-172`).
//!
//! When a scoped PR deletes or modifies non-test Rust lines in crate `C`, the
//! scoped PR gate (changed crates + transitive `rdeps`) does not re-measure the
//! crates that `C` *depends on*. If `C` removes the last non-test caller of a
//! `pub` fn, method, or type in one of `C`'s workspace dependencies, that code
//! becomes dead and uncovered until a nightly full sweep catches it.
//!
//! This module provides a pure-Rust, zero-external-dependency lexical/structural
//! scanner that:
//! 1. Extracts identifiers (including non-doc attribute string paths and `use ... as`
//!    aliases) removed from non-test Rust lines in changed crate(s) `C`.
//! 2. Finds matching `pub` items (functions, inherent methods, structs, enums,
//!    traits, type aliases, consts, statics) in the `[lib]` target of `C`'s
//!    transitive normal workspace dependencies (excluding `pub(crate)`/`pub(super)`,
//!    trait impls, `#[cfg(test)]`, `#[cfg(feature = "test-support")]`,
//!    `#[cfg(fuzzing)]`, `#[allow(dead_code)]`, and FFI/proc-macro entry points).
//! 3. Searches the workspace's non-test Rust code via an inverted index
//!    (excluding `tests/`, `benches/`, dev-only test-fixture crates, `#[cfg(test)]`
//!    modules/items/fields, `test-support` items, pure `use` imports, and each
//!    item's own definition/body) for any remaining references, following
//!    `use ... as Alias`, `use ... as _`, and `#[serde(...)]`-style attribute paths.
//! 4. Reports any candidate left with zero remaining non-test callers, with
//!    `file:line`, owning crate, qualified item name, and deletion suggestion.
//!
//! Also supports a `scheduled` full-workspace sweep across internal library crates.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use anyhow::{anyhow, ensure, Result};
use serde::{Deserialize, Serialize};

use crate::scope::{resolve_cargo_workspace, CargoWorkspaceGraph, WorkspacePackage};
use crate::stages::DeadDependencyItemsMode;

/// Maximum single `.rs` source file read during dead-dependency scanning (4 MiB).
const MAX_RUST_FILE_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum number of `.rs` files scanned in one workspace (DoS guard).
const MAX_WORKSPACE_RUST_FILES: usize = 20_000;
/// Cargo features treated as test-support (matching workspace conventions).
const TEST_SUPPORT_FEATURES: &[&str] = &["test-support", "test_support"];

/// Kind of public item discovered in a workspace dependency crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PubItemKind {
    Fn,
    Method,
    Struct,
    Enum,
    Trait,
    TypeAlias,
    Const,
    Static,
}

impl PubItemKind {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Fn => "fn",
            Self::Method => "method",
            Self::Struct => "struct",
            Self::Enum => "enum",
            Self::Trait => "trait",
            Self::TypeAlias => "type",
            Self::Const => "const",
            Self::Static => "static",
        }
    }
}

/// One workspace dependency `pub` item with no remaining non-test callers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadDependencyItem {
    /// Owning workspace dependency crate name.
    pub crate_name: String,
    /// Item kind (`fn`, `method`, `struct`, `enum`, `trait`, `type`, `const`, `static`).
    pub kind: PubItemKind,
    /// Bare identifier name (e.g. `plan_costs`).
    pub name: String,
    /// Optional inherent impl receiver type name (e.g. `Store`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_type: Option<String>,
    /// Qualified display name (e.g. `Store::plan_costs` or `plan_costs`).
    pub item: String,
    /// Repository-relative file path.
    pub file: String,
    /// 1-based line number of the declaration.
    pub line: usize,
    /// Changed crates whose diff removed references to this identifier (empty in full-sweep mode).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_from_crates: Vec<String>,
    /// Actionable remediation hint.
    pub suggestion: String,
}

impl DeadDependencyItem {
    /// Formats one deterministic log line for verifier output and failure cards.
    pub fn format_diagnostic(&self) -> String {
        let origin = if self.removed_from_crates.is_empty() {
            String::new()
        } else {
            format!(
                " (callers removed in {})",
                self.removed_from_crates.join(", ")
            )
        };
        format!(
            "DEAD_DEPENDENCY_ITEM {} pub {} {} at {}:{}{} — no remaining non-test references; {}",
            self.crate_name,
            self.kind.label(),
            self.item,
            self.file,
            self.line,
            origin,
            self.suggestion,
        )
    }
}

/// Structured output of a diff-scoped or full-sweep dead-dependency scan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadDepScanReport {
    /// True when this report came from a `scheduled` / `--full-sweep` scan rather than a PR diff.
    pub full_sweep: bool,
    /// Changed workspace crates whose non-test diff lines removed identifiers (empty on full sweep).
    pub changed_crates: Vec<String>,
    /// Workspace dependency crates scanned for candidate `pub` items.
    pub scanned_dep_crates: Vec<String>,
    /// Candidate `pub` items checked for remaining non-test callers.
    pub candidates_checked: usize,
    /// Dead dependency items with zero remaining non-test callers.
    pub findings: Vec<DeadDependencyItem>,
}

impl DeadDepScanReport {
    pub fn empty(full_sweep: bool) -> Self {
        Self {
            full_sweep,
            changed_crates: Vec::new(),
            scanned_dep_crates: Vec::new(),
            candidates_checked: 0,
            findings: Vec::new(),
        }
    }

    /// Whether the scan passes under the requested enforcement mode.
    pub fn passes(&self, mode: DeadDependencyItemsMode) -> bool {
        match mode {
            DeadDependencyItemsMode::Off | DeadDependencyItemsMode::Warn => true,
            DeadDependencyItemsMode::Fail => self.findings.is_empty(),
        }
    }
}

/// Runs the diff-scoped dead-dependency check between two Git commits in `repo_root`.
pub fn scan_dead_dependency_items_git(
    repo_root: &Path,
    base_sha: &str,
    head_sha: &str,
) -> Result<DeadDepScanReport> {
    ensure!(
        !base_sha.is_empty() && !base_sha.starts_with('-'),
        "invalid base_sha `{base_sha}`"
    );
    ensure!(
        !head_sha.is_empty() && !head_sha.starts_with('-'),
        "invalid head_sha `{head_sha}`"
    );
    if base_sha == head_sha {
        return Ok(DeadDepScanReport::empty(false));
    }
    let graph = resolve_cargo_workspace(repo_root)?;
    let diff = git_diff_rust(repo_root, base_sha, Some(head_sha))?;
    let base_owned = base_sha.to_owned();
    let root_owned = repo_root.to_path_buf();
    scan_dead_dependency_items_diff(repo_root, &graph, &diff, |rel_path| {
        git_show_file(&root_owned, &base_owned, rel_path)
    })
}

/// Runs the diff-scoped dead-dependency check comparing `base_sha` against the working tree.
pub fn scan_dead_dependency_items_working_tree(
    repo_root: &Path,
    base_sha: &str,
) -> Result<DeadDepScanReport> {
    ensure!(
        !base_sha.is_empty() && !base_sha.starts_with('-'),
        "invalid base_sha `{base_sha}`"
    );
    let graph = resolve_cargo_workspace(repo_root)?;
    let diff = git_diff_rust(repo_root, base_sha, None)?;
    let base_owned = base_sha.to_owned();
    let root_owned = repo_root.to_path_buf();
    scan_dead_dependency_items_diff(repo_root, &graph, &diff, |rel_path| {
        git_show_file(&root_owned, &base_owned, rel_path)
    })
}

/// Runs a `scheduled` full-workspace sweep across all internal workspace library crates.
pub fn scan_dead_dependency_items_full_sweep(
    repo_root: &Path,
    graph: &CargoWorkspaceGraph,
) -> Result<DeadDepScanReport> {
    let dep_crates = graph.internal_library_packages();
    if dep_crates.is_empty() {
        return Ok(DeadDepScanReport::empty(true));
    }
    let canon_root = std::fs::canonicalize(repo_root)
        .map_err(|err| anyhow!("canonicalize repo root {}: {err}", repo_root.display()))?;
    let ws = WorkspaceIndex::build(&canon_root, graph)?;
    let candidates = ws.collect_candidates(&dep_crates, None);
    let findings = ws.find_dead_candidates(&candidates, &BTreeMap::new());
    Ok(DeadDepScanReport {
        full_sweep: true,
        changed_crates: Vec::new(),
        scanned_dep_crates: dep_crates.into_iter().collect(),
        candidates_checked: candidates.len(),
        findings,
    })
}

/// Core diff-scoped dead-dependency scanner operating on an explicit unified diff
/// and optional base-file reader (used directly by unit tests and Git wrappers).
pub fn scan_dead_dependency_items_diff<F>(
    repo_root: &Path,
    graph: &CargoWorkspaceGraph,
    unified_diff: &str,
    mut read_base_file: F,
) -> Result<DeadDepScanReport>
where
    F: FnMut(&str) -> Option<String>,
{
    let diff_removed = parse_unified_diff_removed_lines(unified_diff);
    if diff_removed.is_empty() {
        return Ok(DeadDepScanReport::empty(false));
    }

    let canon_root = std::fs::canonicalize(repo_root)
        .map_err(|err| anyhow!("canonicalize repo root {}: {err}", repo_root.display()))?;
    let dev_only = graph.dev_only_packages();

    let ws = WorkspaceIndex::build(&canon_root, graph)?;

    // Reverse alias graph (`alias -> orig`) from workspace non-test files plus base changed files,
    // so removing an aliased call (`bar()`) still resolves back to `orig` (`foo`).
    let mut reverse_aliases: HashMap<String, HashSet<String>> = HashMap::new();
    for (_, parsed) in ws.non_test_files.values() {
        for (orig, aliases) in &parsed.use_aliases {
            for alias in aliases {
                reverse_aliases
                    .entry(alias.clone())
                    .or_default()
                    .insert(orig.clone());
            }
        }
    }

    let mut removed_by_crate: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut ident_removed_from: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for (rel_path, removed_lines) in &diff_removed {
        if !rel_path.ends_with(".rs") || removed_lines.is_empty() {
            continue;
        }
        let Some(pkg) = graph.package_for_path(rel_path) else {
            continue;
        };
        if dev_only.contains(&pkg.name) || is_test_path_for_package(pkg, rel_path) {
            continue;
        }
        if ws.test_only_files.contains(rel_path)
            || (!ws.non_test_files.contains_key(rel_path) && is_named_like_test_file(rel_path))
        {
            continue;
        }

        let removed_idents = if let Some(base_src) = read_base_file(rel_path) {
            let (idents, base_aliases) =
                extract_removed_non_test_idents_from_base(&base_src, removed_lines);
            for (orig, aliases) in base_aliases {
                for alias in aliases {
                    reverse_aliases
                        .entry(alias)
                        .or_default()
                        .insert(orig.clone());
                }
            }
            idents
        } else {
            extract_idents_from_removed_lines_fallback(removed_lines)
        };

        if !removed_idents.is_empty() {
            removed_by_crate
                .entry(pkg.name.clone())
                .or_default()
                .extend(removed_idents);
        }
    }

    if removed_by_crate.is_empty() {
        return Ok(DeadDepScanReport::empty(false));
    }

    // Expand removed identifiers backward through `alias -> orig` edges (transitively).
    for (crate_name, idents) in &mut removed_by_crate {
        let mut expanded = BTreeSet::new();
        let mut queue: VecDeque<String> = idents.iter().cloned().collect();
        while let Some(curr) = queue.pop_front() {
            if !expanded.insert(curr.clone()) {
                continue;
            }
            if let Some(origs) = reverse_aliases.get(&curr) {
                for orig in origs {
                    if !expanded.contains(orig) {
                        queue.push_back(orig.clone());
                    }
                }
            }
        }
        for ident in &expanded {
            ident_removed_from
                .entry(ident.clone())
                .or_default()
                .insert(crate_name.clone());
        }
        *idents = expanded;
    }

    let changed_crates: BTreeSet<String> = removed_by_crate.keys().cloned().collect();
    let mut dep_crates: BTreeSet<String> = BTreeSet::new();
    let mut dep_crate_removed_idents: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (changed_crate, idents) in &removed_by_crate {
        let mut seed = BTreeSet::new();
        seed.insert(changed_crate.clone());
        let deps = graph.transitive_normal_deps(&seed);
        for dep in deps {
            if dep == *changed_crate || dev_only.contains(&dep) {
                continue;
            }
            if graph.packages.get(&dep).is_some_and(|p| p.is_proc_macro) {
                continue;
            }
            dep_crates.insert(dep.clone());
            dep_crate_removed_idents
                .entry(dep)
                .or_default()
                .extend(idents.iter().cloned());
        }
    }

    if dep_crates.is_empty() {
        return Ok(DeadDepScanReport {
            full_sweep: false,
            changed_crates: changed_crates.into_iter().collect(),
            scanned_dep_crates: Vec::new(),
            candidates_checked: 0,
            findings: Vec::new(),
        });
    }

    let candidates = ws.collect_candidates(&dep_crates, Some(&dep_crate_removed_idents));
    if candidates.is_empty() {
        return Ok(DeadDepScanReport {
            full_sweep: false,
            changed_crates: changed_crates.into_iter().collect(),
            scanned_dep_crates: dep_crates.into_iter().collect(),
            candidates_checked: 0,
            findings: Vec::new(),
        });
    }

    let findings = ws.find_dead_candidates(&candidates, &ident_removed_from);
    Ok(DeadDepScanReport {
        full_sweep: false,
        changed_crates: changed_crates.into_iter().collect(),
        scanned_dep_crates: dep_crates.into_iter().collect(),
        candidates_checked: candidates.len(),
        findings,
    })
}

fn git_diff_rust(repo_root: &Path, base_sha: &str, head_sha: Option<&str>) -> Result<String> {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(repo_root).args([
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "color.ui=false",
        "-c",
        "diff.mnemonicPrefix=false",
        "-c",
        "diff.noprefix=false",
        "-c",
        "core.quotePath=false",
        "diff",
        "--no-color",
        "--no-renames",
        "--no-ext-diff",
        "--no-textconv",
        "--src-prefix=a/",
        "--dst-prefix=b/",
        "-U0",
        base_sha,
    ]);
    if let Some(head) = head_sha {
        cmd.arg(head);
    }
    cmd.args(["--", "*.rs"]);
    let out = cmd.output()?;
    ensure!(
        out.status.success(),
        "git diff failed: {}",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn git_show_file(repo_root: &Path, rev: &str, rel_path: &str) -> Option<String> {
    if rel_path.is_empty() || rel_path.starts_with('-') || rel_path.contains('\0') {
        return None;
    }
    let spec = format!("{rev}:{rel_path}");
    let out = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "show",
            "--end-of-options",
            &spec,
        ])
        .output()
        .ok()?;
    if !out.status.success() || out.stdout.len() as u64 > MAX_RUST_FILE_BYTES {
        return None;
    }
    String::from_utf8(out.stdout).ok()
}

// ============================================================================
// Unified diff parser
// ============================================================================

/// Parses a unified diff and returns `repo_rel_path -> [(old_1based_line, removed_text)]`.
pub(crate) fn parse_unified_diff_removed_lines(
    diff: &str,
) -> BTreeMap<String, Vec<(usize, String)>> {
    let mut out: BTreeMap<String, Vec<(usize, String)>> = BTreeMap::new();
    let mut current_old_path: Option<String> = None;
    let mut old_line: usize = 0;
    let mut old_rem: usize = 0;
    let mut new_rem: usize = 0;

    for raw_line in diff.lines() {
        // While remaining hunk body lines are expected, consume hunk lines strictly before
        // checking file/hunk headers so deleted lines starting with `-- ` (`--- ...`) or added
        // lines starting with `++ ` (`+++ ...`) can never corrupt `current_old_path` or exit early.
        if old_rem > 0 || new_rem > 0 {
            if raw_line.starts_with("\\ ") {
                continue;
            }
            if let Some(removed) = raw_line.strip_prefix('-') {
                if old_rem > 0 {
                    if let Some(ref path) = current_old_path {
                        out.entry(path.clone())
                            .or_default()
                            .push((old_line, removed.to_owned()));
                    }
                    old_line = old_line.saturating_add(1);
                    old_rem -= 1;
                    continue;
                }
            } else if raw_line.starts_with('+') {
                if new_rem > 0 {
                    new_rem -= 1;
                    continue;
                }
            } else if (raw_line.starts_with(' ') || raw_line.is_empty())
                && old_rem > 0
                && new_rem > 0
            {
                old_line = old_line.saturating_add(1);
                old_rem -= 1;
                new_rem -= 1;
                continue;
            }
            // Defensive recovery on malformed/truncated hunks: leave hunk mode and try headers.
            old_rem = 0;
            new_rem = 0;
        }

        if raw_line.starts_with("diff --git ") {
            current_old_path = None;
            continue;
        }
        if let Some(rest) = raw_line.strip_prefix("--- ") {
            let path_part = rest.split('\t').next().unwrap_or(rest).trim();
            if path_part == "/dev/null" {
                current_old_path = None;
            } else {
                current_old_path = Some(strip_diff_prefix(path_part, "a/"));
            }
            continue;
        }
        if raw_line.starts_with("+++ ") {
            continue;
        }
        if raw_line.starts_with("@@ ") {
            if let Some((start, old_count, new_count)) = parse_hunk_header(raw_line) {
                old_line = start;
                old_rem = old_count;
                new_rem = new_count;
            }
        }
    }

    out
}

fn strip_diff_prefix(raw: &str, prefix: &str) -> String {
    let unquoted = raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(raw);
    let stripped = unquoted.strip_prefix(prefix).unwrap_or(unquoted);
    stripped.trim_start_matches("./").to_owned()
}

/// Parses `@@ -<old_start>[,<old_count>] +<new_start>[,<new_count>] @@` into
/// `(old_start, old_count, new_count)`. Omitted counts default to `1` per unified diff spec.
fn parse_hunk_header(header: &str) -> Option<(usize, usize, usize)> {
    let rest = header.strip_prefix("@@ -")?;
    let (old_spec, rest) = rest.split_once(" +")?;
    let (new_spec, _) = rest.split_once(" @@")?;
    let (old_start, old_count) = parse_hunk_range(old_spec)?;
    let (_, new_count) = parse_hunk_range(new_spec)?;
    Some((old_start, old_count, new_count))
}

fn parse_hunk_range(spec: &str) -> Option<(usize, usize)> {
    if let Some((start_s, count_s)) = spec.split_once(',') {
        Some((start_s.parse().ok()?, count_s.parse().ok()?))
    } else {
        Some((spec.parse().ok()?, 1))
    }
}

// ============================================================================
// Rust Lexer (spec-accurate for comments, raw/byte/c strings, lifetimes, raw idents)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokKind {
    Ident,
    Str,
    ByteOrCStr,
    Punct,
}

#[derive(Debug, Clone, Copy)]
struct Token<'a> {
    kind: TokKind,
    text: &'a str,
    line: usize,
    /// Last 1-based line spanned by this token (differs from `line` for multi-line string literals).
    end_line: usize,
    /// True for raw identifiers (`r#use`, `r#match`) and raw string literals (`r"..."`, `r#"..."#`).
    is_raw: bool,
}

impl Token<'_> {
    fn is_kw(&self, kw: &str) -> bool {
        self.kind == TokKind::Ident && !self.is_raw && self.text == kw
    }

    fn is_punct(&self, p: &str) -> bool {
        self.kind == TokKind::Punct && self.text == p
    }

    fn is_trackable_ident(&self) -> bool {
        self.kind == TokKind::Ident && (self.is_raw || !is_rust_keyword(self.text))
    }
}

fn lex_rust(src: &str) -> Vec<Token<'_>> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut tokens = Vec::with_capacity(src.len() / 6);

    while i < n {
        let b = bytes[i];
        if b == b'\n' {
            line += 1;
            i += 1;
            continue;
        }
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'/' {
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Nested block comment
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < n && depth > 0 {
                if bytes[i] == b'\n' {
                    line += 1;
                    i += 1;
                } else if bytes[i] == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < n && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Raw string: r"...", r#"..."#, br"...", br#"..."#, cr"...", cr#"..."#
        if let Some((content, next_i, newlines)) = try_lex_raw_string(src, bytes, i) {
            let start_line = line;
            let end_line = start_line + newlines;
            let is_byte_or_c = b == b'b' || b == b'c';
            tokens.push(Token {
                kind: if is_byte_or_c {
                    TokKind::ByteOrCStr
                } else {
                    TokKind::Str
                },
                text: content,
                line: start_line,
                end_line,
                is_raw: true,
            });
            line = end_line;
            i = next_i;
            continue;
        }
        // Raw identifier: r#ident
        if b == b'r' && i + 2 < n && bytes[i + 1] == b'#' && is_ident_start_at(src, i + 2) {
            let start = i + 2;
            let end = scan_ident_end(src, start);
            tokens.push(Token {
                kind: TokKind::Ident,
                text: &src[start..end],
                line,
                end_line: line,
                is_raw: true,
            });
            i = end;
            continue;
        }
        // Regular, byte, or c-string literal: "...", b"...", c"..."
        if b == b'"' || ((b == b'b' || b == b'c') && i + 1 < n && bytes[i + 1] == b'"') {
            let start_line = line;
            let is_byte_or_c = b != b'"';
            let mut j = if is_byte_or_c { i + 2 } else { i + 1 };
            let content_start = j;
            while j < n && bytes[j] != b'"' {
                if bytes[j] == b'\\' && j + 1 < n {
                    if bytes[j + 1] == b'\n' {
                        line += 1;
                    }
                    j += 2;
                } else {
                    if bytes[j] == b'\n' {
                        line += 1;
                    }
                    j += 1;
                }
            }
            let content_end = j;
            tokens.push(Token {
                kind: if is_byte_or_c {
                    TokKind::ByteOrCStr
                } else {
                    TokKind::Str
                },
                text: &src[content_start..content_end],
                line: start_line,
                end_line: line,
                is_raw: false,
            });
            i = if j < n { j + 1 } else { n };
            continue;
        }
        // Byte char literal b'x' / b'\''
        if b == b'b' && i + 1 < n && bytes[i + 1] == b'\'' {
            i = skip_char_literal(bytes, i + 1, &mut line);
            continue;
        }
        // Char literal vs lifetime ('a, 'static, '_)
        if b == b'\'' {
            if is_char_literal_start(src, bytes, i) {
                i = skip_char_literal(bytes, i, &mut line);
            } else {
                i += 1;
                if i < n && is_ident_start_at(src, i) {
                    i = scan_ident_end(src, i);
                }
            }
            continue;
        }
        // Identifiers
        if is_ident_start_at(src, i) {
            let end = scan_ident_end(src, i);
            tokens.push(Token {
                kind: TokKind::Ident,
                text: &src[i..end],
                line,
                end_line: line,
                is_raw: false,
            });
            i = end;
            continue;
        }
        // Numeric literals (skip whole literal including suffixes like 10u64, 0xff_usize)
        if b.is_ascii_digit() {
            i += 1;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            continue;
        }
        // Two-char punctuation needed by parser: `->`, `=>`, and `::`
        if b == b'-' && i + 1 < n && bytes[i + 1] == b'>' {
            tokens.push(Token {
                kind: TokKind::Punct,
                text: "->",
                line,
                end_line: line,
                is_raw: false,
            });
            i += 2;
            continue;
        }
        if b == b'=' && i + 1 < n && bytes[i + 1] == b'>' {
            tokens.push(Token {
                kind: TokKind::Punct,
                text: "=>",
                line,
                end_line: line,
                is_raw: false,
            });
            i += 2;
            continue;
        }
        if b == b':' && i + 1 < n && bytes[i + 1] == b':' {
            tokens.push(Token {
                kind: TokKind::Punct,
                text: "::",
                line,
                end_line: line,
                is_raw: false,
            });
            i += 2;
            continue;
        }
        let Some(ch) = src[i..].chars().next() else {
            break;
        };
        let len = ch.len_utf8();
        tokens.push(Token {
            kind: TokKind::Punct,
            text: &src[i..i + len],
            line,
            end_line: line,
            is_raw: false,
        });
        i += len;
    }

    tokens
}

fn try_lex_raw_string<'a>(src: &'a str, bytes: &[u8], i: usize) -> Option<(&'a str, usize, usize)> {
    let n = bytes.len();
    let r_pos = if bytes[i] == b'r' {
        i
    } else if (bytes[i] == b'b' || bytes[i] == b'c') && i + 1 < n && bytes[i + 1] == b'r' {
        i + 1
    } else {
        return None;
    };
    let mut j = r_pos + 1;
    let mut hashes = 0usize;
    while j < n && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= n || bytes[j] != b'"' {
        return None;
    }
    j += 1;
    let content_start = j;
    let mut newlines = 0usize;
    while j < n {
        if bytes[j] == b'\n' {
            newlines += 1;
            j += 1;
            continue;
        }
        if bytes[j] == b'"' {
            let mut matched = 0usize;
            while matched < hashes && j + 1 + matched < n && bytes[j + 1 + matched] == b'#' {
                matched += 1;
            }
            if matched == hashes {
                return Some((&src[content_start..j], j + 1 + hashes, newlines));
            }
        }
        j += 1;
    }
    Some((&src[content_start..n], n, newlines))
}

fn is_char_literal_start(src: &str, bytes: &[u8], i: usize) -> bool {
    let n = bytes.len();
    if i + 2 >= n {
        return false;
    }
    if bytes[i + 1] == b'\\' {
        return true;
    }
    if let Some(ch) = src[i + 1..].chars().next() {
        let after = i + 1 + ch.len_utf8();
        if after < n && bytes[after] == b'\'' {
            return true;
        }
    }
    false
}

fn skip_char_literal(bytes: &[u8], i: usize, line: &mut usize) -> usize {
    let n = bytes.len();
    let mut j = i + 1;
    if j < n && bytes[j] == b'\\' {
        j += 2;
        while j < n && bytes[j] != b'\'' && bytes[j] != b'\n' {
            j += 1;
        }
        return if j < n && bytes[j] == b'\'' {
            j + 1
        } else {
            j.min(n)
        };
    }
    while j < n && bytes[j] != b'\'' {
        if bytes[j] == b'\n' {
            *line += 1;
            return j + 1;
        }
        j += 1;
    }
    if j < n {
        j + 1
    } else {
        n
    }
}

fn is_ident_start_at(src: &str, byte_idx: usize) -> bool {
    src[byte_idx..]
        .chars()
        .next()
        .is_some_and(|c| c == '_' || c.is_alphabetic())
}

fn scan_ident_end(src: &str, start: usize) -> usize {
    let mut end = start;
    for (off, ch) in src[start..].char_indices() {
        if ch == '_' || ch.is_alphanumeric() {
            end = start + off + ch.len_utf8();
        } else {
            break;
        }
    }
    end
}

struct BracketPairs(Vec<u32>);

impl BracketPairs {
    fn build(tokens: &[Token<'_>]) -> Self {
        let mut pairs = vec![u32::MAX; tokens.len()];
        let mut stack = Vec::new();
        for (idx, tok) in tokens.iter().enumerate() {
            if tok.kind != TokKind::Punct {
                continue;
            }
            match tok.text {
                "(" | "[" | "{" => stack.push(idx),
                ")" | "]" | "}" => {
                    if let Some(open) = stack.pop() {
                        if let Some(close) = u32::try_from(idx).ok().filter(|&v| v != u32::MAX) {
                            pairs[open] = close;
                        }
                    }
                }
                _ => {}
            }
        }
        Self(pairs)
    }

    #[inline]
    fn get(&self, idx: usize) -> Option<usize> {
        let v = *self.0.get(idx)?;
        (v != u32::MAX).then_some(v as usize)
    }
}

// ============================================================================
// Attribute classification & Rust item/scope analysis
// ============================================================================

#[derive(Debug, Clone, Default)]
struct AttrFlags {
    test_only: bool,
    skip_candidate: bool,
    path_override: Option<String>,
}

#[derive(Debug, Clone, Copy)]
struct PendingAttr {
    hash_idx: usize,
    close_idx: usize,
    is_derive: bool,
}

fn parse_attr_flags(attr_tokens: &[Token<'_>]) -> AttrFlags {
    let mut flags = AttrFlags::default();
    if attr_tokens.is_empty() {
        return flags;
    }
    let first = attr_tokens[0].text;

    // `#[test]`, `#[tokio::test]`, `#[sqlx::test]`, `#[rstest]`
    if attr_tokens
        .iter()
        .all(|t| t.kind == TokKind::Ident || t.is_punct("::"))
    {
        let last = attr_tokens.last().map(|t| t.text).unwrap_or("");
        if last == "test" || last == "rstest" {
            flags.test_only = true;
            return flags;
        }
    }
    // `#[tokio::test(...)]` or `#[sqlx::test(...)]`
    if let Some(paren_pos) = attr_tokens.iter().position(|t| t.is_punct("(")) {
        if paren_pos > 0
            && attr_tokens[..paren_pos]
                .iter()
                .all(|t| t.kind == TokKind::Ident || t.is_punct("::"))
        {
            let last = attr_tokens[paren_pos - 1].text;
            if last == "test" || last == "rstest" {
                flags.test_only = true;
            }
        }
    }

    // `#[path = "..."]`
    if first == "path"
        && attr_tokens.len() >= 3
        && attr_tokens[1].is_punct("=")
        && attr_tokens[2].kind == TokKind::Str
    {
        flags.path_override = Some(attr_tokens[2].text.to_owned());
    }

    // `#[cfg(...)]`
    if first == "cfg" && attr_tokens.len() >= 3 && attr_tokens[1].is_punct("(") {
        let inner = &attr_tokens[2..attr_tokens.len().saturating_sub(1)];
        if cfg_predicate_is_test_only(inner) {
            flags.test_only = true;
        }
        if cfg_predicate_is_test_or_fuzzing(inner) {
            flags.skip_candidate = true;
        }
    }

    // `#[allow(...)]` / `#[expect(...)]`
    if matches!(first, "allow" | "expect")
        && attr_tokens
            .iter()
            .any(|t| t.kind == TokKind::Ident && matches!(t.text, "dead_code" | "unused"))
    {
        flags.skip_candidate = true;
    }

    // External/FFI/WASM/proc-macro entry points
    if matches!(
        first,
        "no_mangle"
            | "export_name"
            | "wasm_bindgen"
            | "proc_macro"
            | "proc_macro_derive"
            | "proc_macro_attribute"
    ) {
        flags.skip_candidate = true;
    }
    // Rust 2024 `#[unsafe(no_mangle)]` / `#[unsafe(export_name = "...")]`
    if first == "unsafe"
        && attr_tokens
            .iter()
            .any(|t| t.kind == TokKind::Ident && matches!(t.text, "no_mangle" | "export_name"))
    {
        flags.skip_candidate = true;
    }

    flags
}

fn split_top_level_commas<'a, 'src>(tokens: &'a [Token<'src>]) -> Vec<&'a [Token<'src>]> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    for (i, tok) in tokens.iter().enumerate() {
        if tok.kind == TokKind::Punct {
            match tok.text {
                "(" | "[" | "{" => depth += 1,
                ")" | "]" | "}" => depth = depth.saturating_sub(1),
                "," if depth == 0 => {
                    parts.push(&tokens[start..i]);
                    start = i + 1;
                }
                _ => {}
            }
        }
    }
    if start < tokens.len() {
        parts.push(&tokens[start..]);
    }
    parts
}

fn cfg_predicate_is_test_only(pred: &[Token<'_>]) -> bool {
    if pred.len() == 1 && pred[0].kind == TokKind::Ident && pred[0].text == "test" {
        return true;
    }
    if pred.len() == 3
        && pred[0].kind == TokKind::Ident
        && pred[0].text == "feature"
        && pred[1].is_punct("=")
        && pred[2].kind == TokKind::Str
        && TEST_SUPPORT_FEATURES.contains(&pred[2].text)
    {
        return true;
    }
    if pred.len() >= 3 && pred[0].kind == TokKind::Ident && pred[1].is_punct("(") {
        let inner = &pred[2..pred.len().saturating_sub(1)];
        let parts = split_top_level_commas(inner);
        match pred[0].text {
            "all" => return parts.iter().any(|p| cfg_predicate_is_test_only(p)),
            "any" => {
                return !parts.is_empty() && parts.iter().all(|p| cfg_predicate_is_test_only(p));
            }
            _ => {}
        }
    }
    false
}

/// Returns true when every branch of a `#[cfg(...)]` predicate is either test-only or `fuzzing`
/// (e.g. `#[cfg(fuzzing)]`, `#[cfg(any(fuzzing, test))]`, `#[cfg(all(unix, fuzzing))]`).
fn cfg_predicate_is_test_or_fuzzing(pred: &[Token<'_>]) -> bool {
    if cfg_predicate_is_test_only(pred) {
        return true;
    }
    if pred.len() == 1 && pred[0].kind == TokKind::Ident && pred[0].text == "fuzzing" {
        return true;
    }
    if pred.len() >= 3 && pred[0].kind == TokKind::Ident && pred[1].is_punct("(") {
        let inner = &pred[2..pred.len().saturating_sub(1)];
        let parts = split_top_level_commas(inner);
        match pred[0].text {
            "all" => return parts.iter().any(|p| cfg_predicate_is_test_or_fuzzing(p)),
            "any" => {
                return !parts.is_empty()
                    && parts.iter().all(|p| cfg_predicate_is_test_or_fuzzing(p));
            }
            _ => {}
        }
    }
    false
}

/// Extracts Rust identifier segments from string literals inside non-doc/non-path/non-cfg
/// attributes (e.g. `#[serde(default = "dep::default_timeout")]`), returning `(ident, line)`.
fn collect_attr_string_refs_with_lines(attr_tokens: &[Token<'_>], out: &mut Vec<(String, usize)>) {
    let Some(first) = attr_tokens.first() else {
        return;
    };
    if matches!(
        first.text,
        "doc" | "path" | "cfg" | "allow" | "expect" | "warn" | "deny" | "forbid"
    ) {
        return;
    }
    for tok in attr_tokens {
        if tok.kind == TokKind::Str {
            let trimmed = tok.text.trim();
            if trimmed.is_empty() || trimmed.len() > 256 {
                continue;
            }
            if trimmed
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | ':'))
            {
                for seg in trimmed.split("::") {
                    if !seg.is_empty() && is_valid_rust_ident(seg) && !is_rust_keyword(seg) {
                        out.push((seg.to_owned(), tok.line));
                    }
                }
            }
        }
    }
}

fn is_valid_rust_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first == '_' || first.is_alphabetic()) && chars.all(|c| c == '_' || c.is_alphanumeric())
}

/// Strictly pure Rust keywords (NEVER prelude types like `Result`, `Option`, `Vec`, `String`,
/// because crates frequently define `pub type Result<T> = ...`).
fn is_rust_keyword(s: &str) -> bool {
    matches!(
        s,
        "_" | "as"
            | "async"
            | "await"
            | "break"
            | "const"
            | "continue"
            | "crate"
            | "dyn"
            | "else"
            | "enum"
            | "extern"
            | "false"
            | "fn"
            | "for"
            | "if"
            | "impl"
            | "in"
            | "let"
            | "loop"
            | "match"
            | "mod"
            | "move"
            | "mut"
            | "pub"
            | "ref"
            | "return"
            | "self"
            | "Self"
            | "static"
            | "struct"
            | "super"
            | "trait"
            | "true"
            | "type"
            | "unsafe"
            | "use"
            | "where"
            | "while"
    )
}

#[derive(Debug, Clone)]
struct ModDecl {
    name: String,
    inline_stack: Vec<String>,
    path_override: Option<String>,
    test_only: bool,
    skip_candidate: bool,
}

#[derive(Debug, Clone)]
struct CollectedPubItem {
    crate_name: String,
    file: String,
    line: usize,
    kind: PubItemKind,
    name: String,
    owner_type: Option<String>,
    /// Token index range `[start_tok, end_tok]` of the item's own declaration/body in `file`.
    own_tok_range: (usize, usize),
}

impl CollectedPubItem {
    fn display_name(&self) -> String {
        match self.owner_type.as_deref() {
            Some(owner) => format!("{owner}::{}", self.name),
            None => self.name.clone(),
        }
    }
}

#[derive(Debug, Default)]
struct ParsedRustFile {
    whole_file_test_only: bool,
    test_line_spans: Vec<(usize, usize)>,
    mod_decls: Vec<ModDecl>,
    pub_items: Vec<CollectedPubItem>,
    /// Non-test identifier references (`ident -> token indices`), excluding `use` statements
    /// (except `use ...::Trait as _;`) and test-only spans.
    ident_occ_positions: HashMap<String, Vec<usize>>,
    /// Identifiers referenced inside non-doc attribute strings (e.g. `#[serde(default = "foo")]`),
    /// along with their source line numbers.
    attr_string_refs: HashSet<String>,
    attr_string_ref_lines: Vec<(String, usize)>,
    /// Identifiers interpolated inside non-test, non-doc Rust format strings
    /// (`{IDENT}`, `{val:WIDTH$}`, `{val:.PREC$}`), with 1-based source line numbers.
    format_string_ref_lines: Vec<(String, usize)>,
    /// Non-test `use ...::orig as alias;` edges (`orig -> aliases`).
    use_aliases: HashMap<String, Vec<String>>,
    /// Token spans of `impl ... Target { ... }` keyed by `Target` name (excluded only when
    /// checking callers of `Target` itself so `impl DeadStruct` does not keep `DeadStruct` alive).
    self_impl_spans: HashMap<String, Vec<(usize, usize)>>,
}

/// Finds the last token index of a semicolon-terminated item (`use`, `type`, `const`, `static`, `let`),
/// skipping balanced `(...)`, `[...]`, and `{...}` blocks so `const X = { 1 } + call();` reaches `;`,
/// while never crossing an unmatched closing delimiter (`)`, `]`, `}`).
fn find_semicolon_item_end(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    start: usize,
    limit: usize,
) -> usize {
    let mut j = start;
    while j < limit {
        if tokens[j].kind == TokKind::Punct {
            match tokens[j].text {
                "(" | "[" | "{" => {
                    if let Some(close) = pairs.get(j) {
                        j = close + 1;
                        continue;
                    }
                    return limit.saturating_sub(1).max(start);
                }
                ";" => return j,
                ")" | "]" | "}" => return j.saturating_sub(1).max(start),
                _ => {}
            }
        }
        j += 1;
    }
    limit.saturating_sub(1).max(start)
}

/// Finds the last token index of a braced/semicolon item (`fn`, `struct`, `enum`, `trait`, `impl`, `mod`, macro),
/// skipping balanced `(...)`, `[...]`, and const-generic `<...>` groups in the item header,
/// while never crossing an unmatched closing delimiter (`)`, `]`, `}`).
fn find_item_end(tokens: &[Token<'_>], pairs: &BracketPairs, start: usize, limit: usize) -> usize {
    let mut j = start;
    while j < limit {
        if tokens[j].kind == TokKind::Punct {
            match tokens[j].text {
                "(" | "[" => {
                    if let Some(close) = pairs.get(j) {
                        j = close + 1;
                        continue;
                    }
                    return limit.saturating_sub(1).max(start);
                }
                "<" => {
                    if let Some(after) = try_skip_header_angle_group(tokens, pairs, j, limit) {
                        j = after;
                        continue;
                    }
                }
                "{" => {
                    return pairs.get(j).unwrap_or(j).min(limit - 1);
                }
                ";" => {
                    return j;
                }
                ")" | "]" | "}" => return j.saturating_sub(1).max(start),
                _ => {}
            }
        }
        j += 1;
    }
    limit.saturating_sub(1).max(start)
}

/// Finds the end of a `#[cfg(test)]`-annotated construct inside a function, trait, impl, struct,
/// or enum body while guaranteeing that unmatched closing delimiters (`)`, `]`, `}`) are never
/// crossed so the caller's delimiter stack stays synchronized.
fn find_body_cfg_end(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    start: usize,
    limit: usize,
    in_type_decl: bool,
    in_paren_or_bracket: bool,
) -> usize {
    let is_match_arm =
        !in_type_decl && !in_paren_or_bracket && looks_like_match_arm(tokens, pairs, start, limit);
    if in_type_decl || in_paren_or_bracket || is_match_arm {
        return find_field_or_expr_end(
            tokens,
            pairs,
            start,
            limit,
            in_type_decl,
            in_paren_or_bracket,
            is_match_arm,
        );
    }

    // Check for nested item or `let` statement keywords (after optional `pub [(...)]`).
    let mut kw = start;
    if kw < limit && tokens[kw].is_kw("pub") {
        kw += 1;
        if kw < limit && tokens[kw].is_punct("(") {
            if let Some(close) = pairs.get(kw) {
                kw = close + 1;
            }
        }
    }
    if kw < limit && tokens[kw].kind == TokKind::Ident && !tokens[kw].is_raw {
        match tokens[kw].text {
            "fn" | "struct" | "enum" | "trait" | "impl" | "mod" | "extern" | "default" | "auto" => {
                return find_item_end(tokens, pairs, start, limit);
            }
            "async" => {
                // `async fn` / `async unsafe fn` is a declaration; `async { ... }.await` is an expr.
                let next_is_fn = kw + 1 < limit
                    && !tokens[kw + 1].is_raw
                    && matches!(tokens[kw + 1].text, "fn" | "unsafe" | "extern");
                if next_is_fn {
                    return find_item_end(tokens, pairs, start, limit);
                }
            }
            "unsafe" => {
                // `unsafe fn|trait|impl|extern` is a declaration; `unsafe { ... }.foo()` is an expr.
                let next_is_decl = kw + 1 < limit
                    && !tokens[kw + 1].is_raw
                    && matches!(tokens[kw + 1].text, "fn" | "trait" | "impl" | "extern");
                if next_is_decl {
                    return find_item_end(tokens, pairs, start, limit);
                }
            }
            "const" => {
                // `const fn` / `const unsafe fn` is an item; `const { ... }` is an expr block;
                // `const NAME: T = ...;` ends at `;`.
                let next_is_fn = kw + 1 < limit
                    && !tokens[kw + 1].is_raw
                    && matches!(tokens[kw + 1].text, "fn" | "unsafe" | "extern" | "async");
                if next_is_fn {
                    return find_item_end(tokens, pairs, start, limit);
                }
                if !(kw + 1 < limit && tokens[kw + 1].is_punct("{")) {
                    return find_semicolon_item_end(tokens, pairs, start, limit);
                }
            }
            "static" | "type" | "use" | "let" => {
                return find_semicolon_item_end(tokens, pairs, start, limit);
            }
            _ => {}
        }
    }

    find_field_or_expr_end(tokens, pairs, start, limit, false, false, false)
}

/// Finds the end of a struct/enum field, fn parameter, call argument, struct-literal field,
/// match arm, or expression statement starting at `start` (stopping at top-level `,`, `;`,
/// unmatched `)`/`]`/`}`, or balanced `{...}` unless inside a match-arm pattern before `=>`,
/// destructuring / `if let` / `while let` `=`, or chained with `else`/`.`/`?`).
///
/// Bare `<...>` angle groups are only skipped in type contexts (`in_type_decl`, or after a bare
/// `:` inside `(...)` such as a function parameter) or after turbofish `::`, and always via a
/// strict balanced matcher so comparison operators (`a < b`) can never swallow subsequent live code.
fn find_field_or_expr_end(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    start: usize,
    limit: usize,
    in_type_decl: bool,
    in_paren_or_bracket: bool,
    in_match_arm: bool,
) -> usize {
    let mut j = start;
    let mut seen_bare_colon = false;
    let mut seen_fat_arrow = false;
    while j < limit {
        if tokens[j].kind == TokKind::Punct {
            match tokens[j].text {
                "(" | "[" => {
                    if let Some(close) = pairs.get(j) {
                        j = close + 1;
                        continue;
                    }
                    return limit.saturating_sub(1).max(start);
                }
                ":" => {
                    seen_bare_colon = true;
                }
                "=>" => {
                    seen_fat_arrow = true;
                }
                "<" => {
                    let is_turbofish = j > start && tokens[j - 1].is_punct("::");
                    let allow_angle =
                        in_type_decl || is_turbofish || (in_paren_or_bracket && seen_bare_colon);
                    if allow_angle {
                        if let Some(after) = try_skip_type_angle_group(tokens, pairs, j, limit) {
                            j = after;
                            continue;
                        }
                    }
                }
                "{" => {
                    let close = pairs.get(j).unwrap_or(j).min(limit.saturating_sub(1));
                    let next = close + 1;
                    // Inside a match-arm pattern/guard before `=>`, struct patterns like
                    // `Pat { a } if a > 0 => ...` or `Pat { a: 1 } | Pat { a: 2 } => ...`
                    // must continue until the arm body after `=>`.
                    if in_match_arm && !seen_fat_arrow && next < limit {
                        j = next;
                        continue;
                    }
                    let is_ctrl_block_scrutinee = !in_type_decl
                        && !in_match_arm
                        && next < limit
                        && tokens[next].is_punct("{")
                        && (tokens[start].is_kw("if")
                            || tokens[start].is_kw("while")
                            || tokens[start].is_kw("match"))
                        && (j == start + 1 || (j > start && tokens[j - 1].is_punct("=")));
                    if is_ctrl_block_scrutinee
                        || (!in_type_decl
                            && next < limit
                            && (tokens[next].is_kw("else")
                                || tokens[next].is_punct(".")
                                || tokens[next].is_punct("?")
                                || tokens[next].is_punct("=")))
                    {
                        j = next;
                        continue;
                    }
                    return close;
                }
                "," | ";" => return j,
                ")" | "]" | "}" => return j.saturating_sub(1).max(start),
                _ => {}
            }
        }
        j += 1;
    }
    limit.saturating_sub(1).max(start)
}

/// Skips a balanced `<...>` generic/const-generic group in a declaration header only when a matching
/// `>` is found before any `;` or unmatched closing delimiter.
fn try_skip_header_angle_group(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    open_idx: usize,
    limit: usize,
) -> Option<usize> {
    let mut i = open_idx + 1;
    let mut depth = 1usize;
    while i < limit && depth > 0 {
        if tokens[i].kind == TokKind::Punct {
            match tokens[i].text {
                "(" | "[" | "{" => {
                    if let Some(close) = pairs.get(i) {
                        i = close + 1;
                        continue;
                    }
                    return None;
                }
                "<" => depth += 1,
                ">" => depth -= 1,
                ";" | ")" | "]" | "}" => return None,
                _ => {}
            }
        }
        i += 1;
    }
    (depth == 0).then_some(i)
}

/// Skips a balanced `<...>` generic type/turbofish argument list, aborting on any delimiter or
/// statement/field token that cannot appear top-level inside generic arguments.
fn try_skip_type_angle_group(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    open_idx: usize,
    limit: usize,
) -> Option<usize> {
    let mut i = open_idx + 1;
    let mut depth = 1usize;
    while i < limit && depth > 0 {
        if tokens[i].kind == TokKind::Punct {
            match tokens[i].text {
                "(" | "[" | "{" => {
                    if let Some(close) = pairs.get(i) {
                        i = close + 1;
                        continue;
                    }
                    return None;
                }
                "<" => depth += 1,
                ">" => depth -= 1,
                ";" | ")" | "]" | "}" | ":" => return None,
                _ => {}
            }
        } else if tokens[i].kind == TokKind::Ident
            && !tokens[i].is_raw
            && matches!(
                tokens[i].text,
                "let"
                    | "if"
                    | "else"
                    | "match"
                    | "return"
                    | "while"
                    | "loop"
                    | "break"
                    | "continue"
                    | "struct"
                    | "enum"
                    | "impl"
                    | "mod"
                    | "use"
            )
        {
            return None;
        }
        i += 1;
    }
    (depth == 0).then_some(i)
}

fn parse_rust_file(
    crate_name: &str,
    rel_path: &str,
    src: &str,
    collect_items: bool,
) -> ParsedRustFile {
    let tokens = lex_rust(src);
    parse_rust_tokens(crate_name, rel_path, &tokens, collect_items, true)
}

fn parse_rust_tokens(
    crate_name: &str,
    rel_path: &str,
    tokens: &[Token<'_>],
    collect_items: bool,
    collect_ident_positions: bool,
) -> ParsedRustFile {
    let pairs = BracketPairs::build(tokens);
    let mut parsed = ParsedRustFile::default();

    let mut whole_file_skip_candidates = false;
    let mut i = 0usize;
    let mut inner_attr_slices: Vec<(usize, usize)> = Vec::new();
    while i < tokens.len() {
        if tokens[i].is_punct("#")
            && i + 2 < tokens.len()
            && tokens[i + 1].is_punct("!")
            && tokens[i + 2].is_punct("[")
        {
            if let Some(close) = pairs.get(i + 2) {
                let inner = &tokens[i + 3..close];
                let flags = parse_attr_flags(inner);
                if flags.test_only {
                    parsed.whole_file_test_only = true;
                }
                if flags.skip_candidate {
                    whole_file_skip_candidates = true;
                }
                inner_attr_slices.push((i + 3, close));
                i = close + 1;
                continue;
            }
        }
        break;
    }

    if parsed.whole_file_test_only {
        if let (Some(first), Some(last)) = (tokens.first(), tokens.last()) {
            parsed.test_line_spans.push((first.line, last.end_line));
        }
    } else {
        for (s, e) in inner_attr_slices {
            let mut refs = Vec::new();
            collect_attr_string_refs_with_lines(&tokens[s..e], &mut refs);
            for (ident, line) in refs {
                parsed.attr_string_refs.insert(ident.clone());
                parsed.attr_string_ref_lines.push((ident, line));
            }
        }
    }

    let whole_file_test_only = parsed.whole_file_test_only;
    let mut excluded_non_ref_tokens = vec![whole_file_test_only; tokens.len()];
    // Exclude inner attributes at top of file (their string refs were collected above).
    for slot in excluded_non_ref_tokens.iter_mut().take(i) {
        *slot = true;
    }

    let mut ctx = ParseCtx {
        crate_name,
        rel_path,
        tokens,
        pairs: &pairs,
        collect_items,
        parsed: &mut parsed,
        excluded_non_ref_tokens: &mut excluded_non_ref_tokens,
    };

    let mut inline_stack = Vec::new();
    ctx.parse_block(
        i,
        tokens.len(),
        &mut inline_stack,
        whole_file_test_only,
        whole_file_skip_candidates || whole_file_test_only,
        None,
    );

    for (idx, tok) in tokens.iter().enumerate() {
        if excluded_non_ref_tokens[idx] {
            continue;
        }
        if collect_ident_positions && tok.is_trackable_ident() {
            if let Some(positions) = parsed.ident_occ_positions.get_mut(tok.text) {
                positions.push(idx);
            } else {
                parsed
                    .ident_occ_positions
                    .insert(tok.text.to_owned(), vec![idx]);
            }
        } else if tok.kind == TokKind::Str {
            for (ident, line) in
                extract_format_interpolated_idents_with_lines(tok.text, tok.line, tok.is_raw)
            {
                if collect_ident_positions {
                    parsed.format_string_ref_lines.push((ident.clone(), line));
                    if let Some(positions) = parsed.ident_occ_positions.get_mut(ident.as_str()) {
                        positions.push(idx);
                    } else {
                        parsed.ident_occ_positions.insert(ident, vec![idx]);
                    }
                } else {
                    parsed.format_string_ref_lines.push((ident, line));
                }
            }
        }
    }

    parsed
}

struct ParseCtx<'a, 'src> {
    crate_name: &'a str,
    rel_path: &'a str,
    tokens: &'a [Token<'src>],
    pairs: &'a BracketPairs,
    collect_items: bool,
    parsed: &'a mut ParsedRustFile,
    excluded_non_ref_tokens: &'a mut [bool],
}

impl ParseCtx<'_, '_> {
    fn mark_excluded(&mut self, start: usize, end_inclusive: usize) {
        if self.excluded_non_ref_tokens.is_empty() || start > end_inclusive {
            return;
        }
        let max_idx = self.excluded_non_ref_tokens.len() - 1;
        if start > max_idx {
            return;
        }
        let hi = end_inclusive.min(max_idx);
        for slot in &mut self.excluded_non_ref_tokens[start..=hi] {
            *slot = true;
        }
    }

    /// Applies buffered outer attributes once we know whether the target item/field is test-only.
    fn flush_pending_attrs(&mut self, attrs: &[PendingAttr], item_test: bool) {
        for attr in attrs {
            if item_test {
                self.mark_excluded(attr.hash_idx, attr.close_idx);
            } else {
                let inner = &self.tokens[attr.hash_idx + 2..attr.close_idx];
                let mut refs = Vec::new();
                collect_attr_string_refs_with_lines(inner, &mut refs);
                for (ident, line) in refs {
                    self.parsed.attr_string_refs.insert(ident.clone());
                    self.parsed.attr_string_ref_lines.push((ident, line));
                }
                if attr.is_derive {
                    // Keep trait identifiers inside `#[derive(MyTrait)]` unexcluded.
                    self.mark_excluded(attr.hash_idx, (attr.hash_idx + 2).min(attr.close_idx));
                } else {
                    self.mark_excluded(attr.hash_idx, attr.close_idx);
                }
            }
        }
    }

    fn parse_block(
        &mut self,
        start: usize,
        end: usize,
        inline_stack: &mut Vec<String>,
        mut in_test: bool,
        mut skip_candidates: bool,
        inherent_impl_owner: Option<&str>,
    ) {
        let mut i = start;
        let mut pending = AttrFlags::default();
        let mut pending_attrs: Vec<PendingAttr> = Vec::new();
        let mut pending_start_line: Option<usize> = None;

        while i < end {
            if self.tokens[i].is_punct(";") {
                self.flush_pending_attrs(&pending_attrs, in_test || pending.test_only);
                pending = AttrFlags::default();
                pending_attrs.clear();
                pending_start_line = None;
                i += 1;
                continue;
            }

            // Inner attribute `#![...]` inside module or impl body
            if self.tokens[i].is_punct("#")
                && i + 2 < end
                && self.tokens[i + 1].is_punct("!")
                && self.tokens[i + 2].is_punct("[")
            {
                if let Some(close) = self.pairs.get(i + 2) {
                    let inner = &self.tokens[i + 3..close];
                    let flags = parse_attr_flags(inner);
                    if flags.skip_candidate {
                        skip_candidates = true;
                    }
                    if flags.test_only && !in_test {
                        in_test = true;
                        skip_candidates = true;
                        if end > i {
                            self.parsed
                                .test_line_spans
                                .push((self.tokens[i].line, self.tokens[end - 1].end_line));
                            self.mark_excluded(i, end - 1);
                        }
                    }
                    if !in_test {
                        let mut refs = Vec::new();
                        collect_attr_string_refs_with_lines(inner, &mut refs);
                        for (ident, line) in refs {
                            self.parsed.attr_string_refs.insert(ident.clone());
                            self.parsed.attr_string_ref_lines.push((ident, line));
                        }
                    }
                    self.mark_excluded(i, close);
                    i = close + 1;
                    continue;
                }
            }

            // Outer attribute `#[...]` — buffered until item starts so attribute order never leaks refs.
            if self.tokens[i].is_punct("#") && i + 1 < end && self.tokens[i + 1].is_punct("[") {
                if let Some(close) = self.pairs.get(i + 1) {
                    if pending_start_line.is_none() {
                        pending_start_line = Some(self.tokens[i].line);
                    }
                    let inner = &self.tokens[i + 2..close];
                    let flags = parse_attr_flags(inner);
                    pending.test_only |= flags.test_only;
                    pending.skip_candidate |= flags.skip_candidate;
                    if let Some(p) = flags.path_override {
                        pending.path_override = Some(p);
                    }
                    let is_derive = inner.first().is_some_and(|t| {
                        t.is_kw("derive")
                            || (t.kind == TokKind::Ident && !t.is_raw && t.text == "derive")
                    });
                    pending_attrs.push(PendingAttr {
                        hash_idx: i,
                        close_idx: close,
                        is_derive,
                    });
                    i = close + 1;
                    continue;
                }
            }

            let item_flags = std::mem::take(&mut pending);
            let item_attrs = std::mem::take(&mut pending_attrs);
            let attr_first_line = pending_start_line.take().unwrap_or(self.tokens[i].line);
            let item_test = in_test || item_flags.test_only;
            let item_skip_cand = skip_candidates || item_flags.skip_candidate || item_test;
            self.flush_pending_attrs(&item_attrs, item_test);

            // Parse optional visibility: `pub` vs `pub(...)`
            let item_start = i;
            let mut cursor = i;
            let mut is_bare_pub = false;
            if cursor < end && self.tokens[cursor].is_kw("pub") {
                cursor += 1;
                if cursor < end && self.tokens[cursor].is_punct("(") {
                    if let Some(close) = self.pairs.get(cursor) {
                        cursor = close + 1;
                    }
                } else {
                    is_bare_pub = true;
                }
            }

            if cursor >= end {
                break;
            }

            // `use ...;` statement
            if self.tokens[cursor].is_kw("use") {
                let stmt_end = find_semicolon_item_end(self.tokens, self.pairs, cursor, end);
                if item_test {
                    self.parsed
                        .test_line_spans
                        .push((attr_first_line, self.tokens[stmt_end].end_line));
                    self.mark_excluded(item_start, stmt_end);
                } else {
                    self.process_use_statement(cursor, stmt_end);
                }
                i = stmt_end + 1;
                continue;
            }

            // `mod name;` or `mod name { ... }`
            if self.tokens[cursor].is_kw("mod")
                && cursor + 2 < end
                && self.tokens[cursor + 1].kind == TokKind::Ident
            {
                let mod_name = self.tokens[cursor + 1].text.to_owned();
                if self.tokens[cursor + 2].is_punct(";") {
                    let stmt_end = cursor + 2;
                    if item_test {
                        self.parsed
                            .test_line_spans
                            .push((attr_first_line, self.tokens[stmt_end].end_line));
                    }
                    self.parsed.mod_decls.push(ModDecl {
                        name: mod_name,
                        inline_stack: inline_stack.clone(),
                        path_override: item_flags.path_override,
                        test_only: item_test,
                        skip_candidate: item_skip_cand,
                    });
                    self.mark_excluded(item_start, stmt_end);
                    i = stmt_end + 1;
                    continue;
                } else if self.tokens[cursor + 2].is_punct("{") {
                    if let Some(close) = self.pairs.get(cursor + 2) {
                        if item_test {
                            if !in_test {
                                self.parsed
                                    .test_line_spans
                                    .push((attr_first_line, self.tokens[close].end_line));
                            }
                            self.mark_excluded(item_start, close);
                            inline_stack.push(mod_name);
                            self.parse_block(cursor + 3, close, inline_stack, true, true, None);
                            inline_stack.pop();
                        } else {
                            self.mark_excluded(item_start, cursor + 2);
                            inline_stack.push(mod_name);
                            self.parse_block(
                                cursor + 3,
                                close,
                                inline_stack,
                                false,
                                item_skip_cand,
                                None,
                            );
                            inline_stack.pop();
                        }
                        i = close + 1;
                        continue;
                    }
                }
            }

            // `[unsafe] impl ... { ... }`
            let impl_pos = if self.tokens[cursor].is_kw("unsafe")
                && cursor + 1 < end
                && self.tokens[cursor + 1].is_kw("impl")
            {
                Some(cursor + 1)
            } else if self.tokens[cursor].is_kw("impl") {
                Some(cursor)
            } else {
                None
            };

            if let Some(impl_idx) = impl_pos {
                if let Some(brace_idx) = find_block_brace(self.tokens, self.pairs, impl_idx, end) {
                    let close = self.pairs.get(brace_idx).unwrap_or(brace_idx);
                    if item_test {
                        self.parsed
                            .test_line_spans
                            .push((attr_first_line, self.tokens[close].end_line));
                        self.mark_excluded(item_start, close);
                    } else {
                        let (is_trait_impl, target_type) =
                            analyze_impl_header(self.tokens, self.pairs, impl_idx + 1, brace_idx);
                        if let Some(ref target) = target_type {
                            self.parsed
                                .self_impl_spans
                                .entry(target.clone())
                                .or_default()
                                .push((item_start, close));
                        }
                        if is_trait_impl {
                            self.scan_body_for_test_spans(brace_idx + 1, close, false);
                        } else {
                            self.parse_block(
                                brace_idx + 1,
                                close,
                                inline_stack,
                                false,
                                item_skip_cand,
                                target_type.as_deref(),
                            );
                        }
                    }
                    i = close + 1;
                    continue;
                }
            }

            // `[unsafe] extern ["..."] { ... }` FFI block
            let extern_block_start = if self.tokens[cursor].is_kw("unsafe")
                && cursor + 1 < end
                && self.tokens[cursor + 1].is_kw("extern")
            {
                Some(cursor + 1)
            } else if self.tokens[cursor].is_kw("extern") {
                Some(cursor)
            } else {
                None
            };
            if let Some(ext_idx) = extern_block_start {
                let mut k = ext_idx + 1;
                if k < end && self.tokens[k].kind == TokKind::Str {
                    k += 1;
                }
                if k < end && self.tokens[k].is_punct("{") {
                    let close = self.pairs.get(k).unwrap_or(k);
                    if item_test {
                        self.parsed
                            .test_line_spans
                            .push((attr_first_line, self.tokens[close].end_line));
                        self.mark_excluded(item_start, close);
                    }
                    i = close + 1;
                    continue;
                }
            }

            // Function / method: `[default] [const] [async] [unsafe] [extern ["..."]] fn <name>`
            let mut fn_cursor = cursor;
            while fn_cursor < end
                && self.tokens[fn_cursor].kind == TokKind::Ident
                && !self.tokens[fn_cursor].is_raw
            {
                match self.tokens[fn_cursor].text {
                    "default" | "async" | "unsafe" => {
                        fn_cursor += 1;
                    }
                    "const" => {
                        if fn_cursor + 1 < end
                            && !self.tokens[fn_cursor + 1].is_raw
                            && matches!(
                                self.tokens[fn_cursor + 1].text,
                                "fn" | "unsafe" | "extern" | "async"
                            )
                        {
                            fn_cursor += 1;
                        } else {
                            break;
                        }
                    }
                    "extern" => {
                        fn_cursor += 1;
                        if fn_cursor < end && self.tokens[fn_cursor].kind == TokKind::Str {
                            fn_cursor += 1;
                        }
                    }
                    _ => break,
                }
            }

            if fn_cursor + 1 < end
                && self.tokens[fn_cursor].is_kw("fn")
                && self.tokens[fn_cursor + 1].kind == TokKind::Ident
            {
                let name_tok = &self.tokens[fn_cursor + 1];
                let item_end = find_item_end(self.tokens, self.pairs, fn_cursor, end);
                if item_test {
                    self.parsed
                        .test_line_spans
                        .push((attr_first_line, self.tokens[item_end].end_line));
                    self.mark_excluded(item_start, item_end);
                } else {
                    self.mark_excluded(fn_cursor + 1, fn_cursor + 1);
                    if self.collect_items
                        && is_bare_pub
                        && !item_skip_cand
                        && name_tok.text != "main"
                        && name_tok.text != "_"
                    {
                        let kind = if inherent_impl_owner.is_some() {
                            PubItemKind::Method
                        } else {
                            PubItemKind::Fn
                        };
                        self.parsed.pub_items.push(CollectedPubItem {
                            crate_name: self.crate_name.to_owned(),
                            file: self.rel_path.to_owned(),
                            line: name_tok.line,
                            kind,
                            name: name_tok.text.to_owned(),
                            owner_type: inherent_impl_owner.map(str::to_owned),
                            own_tok_range: (item_start, item_end),
                        });
                    }
                    if let Some(body_brace) =
                        find_block_brace(self.tokens, self.pairs, fn_cursor + 2, item_end + 1)
                    {
                        self.scan_body_for_test_spans(fn_cursor + 2, body_brace, true);
                        self.scan_body_for_test_spans(body_brace + 1, item_end, false);
                    } else {
                        self.scan_body_for_test_spans(fn_cursor + 2, item_end, true);
                    }
                }
                i = item_end + 1;
                continue;
            }

            // `struct`, `enum`, `[unsafe|auto] trait`, `type`, `const`, `static [mut]`
            let decl_info = parse_non_fn_decl(self.tokens, cursor, end);
            if let Some((kind, name_idx)) = decl_info {
                let item_end = match kind {
                    PubItemKind::Const | PubItemKind::Static | PubItemKind::TypeAlias => {
                        find_semicolon_item_end(self.tokens, self.pairs, cursor, end)
                    }
                    _ => find_item_end(self.tokens, self.pairs, cursor, end),
                };
                if item_test {
                    self.parsed
                        .test_line_spans
                        .push((attr_first_line, self.tokens[item_end].end_line));
                    self.mark_excluded(item_start, item_end);
                } else {
                    let name_tok = &self.tokens[name_idx];
                    self.mark_excluded(name_idx, name_idx);
                    if self.collect_items && is_bare_pub && !item_skip_cand && name_tok.text != "_"
                    {
                        let owner = match kind {
                            PubItemKind::Const | PubItemKind::TypeAlias => {
                                inherent_impl_owner.map(str::to_owned)
                            }
                            _ => None,
                        };
                        self.parsed.pub_items.push(CollectedPubItem {
                            crate_name: self.crate_name.to_owned(),
                            file: self.rel_path.to_owned(),
                            line: name_tok.line,
                            kind,
                            name: name_tok.text.to_owned(),
                            owner_type: owner,
                            own_tok_range: (item_start, item_end),
                        });
                    }
                    match kind {
                        PubItemKind::Struct | PubItemKind::Enum => {
                            self.scan_body_for_test_spans(name_idx + 1, item_end, true);
                        }
                        PubItemKind::Trait | PubItemKind::Const | PubItemKind::Static => {
                            self.scan_body_for_test_spans(name_idx + 1, item_end, false);
                        }
                        _ => {}
                    }
                }
                i = item_end + 1;
                continue;
            }

            if item_test {
                let item_end = find_item_end(self.tokens, self.pairs, cursor, end);
                self.parsed
                    .test_line_spans
                    .push((attr_first_line, self.tokens[item_end].end_line));
                self.mark_excluded(item_start, item_end);
                i = item_end + 1;
                continue;
            }

            if self.tokens[i].kind == TokKind::Punct
                && matches!(self.tokens[i].text, "(" | "[" | "{")
            {
                if let Some(close) = self.pairs.get(i) {
                    i = close + 1;
                    continue;
                }
            }
            i += 1;
        }

        if !pending_attrs.is_empty() {
            self.flush_pending_attrs(&pending_attrs, in_test || pending.test_only);
        }
    }

    /// Handles `use ...;` statements: excludes plain imports/re-exports from counting as callers,
    /// records `orig as alias` mappings, and keeps `use ...::Trait as _;` as a real reference.
    fn process_use_statement(&mut self, use_kw: usize, stmt_end: usize) {
        self.mark_excluded(use_kw, stmt_end);
        let mut idx = use_kw + 1;
        while idx < stmt_end {
            if self.tokens[idx].is_kw("as")
                && idx > use_kw + 1
                && self.tokens[idx - 1].kind == TokKind::Ident
                && self.tokens[idx + 1].kind == TokKind::Ident
            {
                let orig = self.tokens[idx - 1].text;
                let alias = self.tokens[idx + 1].text;
                if alias == "_" {
                    self.excluded_non_ref_tokens[idx - 1] = false;
                } else if orig != "self" && orig != "super" && orig != "crate" {
                    if let Some(aliases) = self.parsed.use_aliases.get_mut(orig) {
                        aliases.push(alias.to_owned());
                    } else {
                        self.parsed
                            .use_aliases
                            .insert(orig.to_owned(), vec![alias.to_owned()]);
                    }
                }
            }
            idx += 1;
        }
    }

    /// Scans inside a function, struct, enum, or trait/impl body for nested `#[cfg(test)]` /
    /// `#[cfg(feature = "test-support")]` items, params, args, match arms, or fields, `use`
    /// statements, and non-doc attribute string references.
    fn scan_body_for_test_spans(&mut self, start: usize, end: usize, stop_at_comma: bool) {
        let mut i = start;
        let mut pending_test = false;
        let mut pending_attrs: Vec<PendingAttr> = Vec::new();
        let mut pending_line: Option<usize> = None;
        let mut delim_stack: Vec<&str> = Vec::new();

        while i < end {
            // Inner attribute `#![...]` inside a fn/trait/impl/block body.
            if self.tokens[i].is_punct("#")
                && i + 2 < end
                && self.tokens[i + 1].is_punct("!")
                && self.tokens[i + 2].is_punct("[")
            {
                if let Some(close) = self.pairs.get(i + 2) {
                    let inner = &self.tokens[i + 3..close];
                    let flags = parse_attr_flags(inner);
                    if flags.test_only {
                        // Exclude the remainder of the enclosing block without crossing its
                        // unmatched closing delimiter (so `delim_stack` stays synchronized).
                        let block_end = if delim_stack.is_empty() {
                            end.saturating_sub(1)
                        } else {
                            let mut j = close + 1;
                            let mut found = end.saturating_sub(1);
                            while j < end {
                                if self.tokens[j].kind == TokKind::Punct {
                                    match self.tokens[j].text {
                                        "(" | "[" | "{" => {
                                            if let Some(c) = self.pairs.get(j) {
                                                j = c + 1;
                                                continue;
                                            }
                                            break;
                                        }
                                        ")" | "]" | "}" => {
                                            found = j.saturating_sub(1);
                                            break;
                                        }
                                        _ => {}
                                    }
                                }
                                j += 1;
                            }
                            found.max(close)
                        };
                        self.parsed
                            .test_line_spans
                            .push((self.tokens[i].line, self.tokens[block_end].end_line));
                        self.mark_excluded(i, block_end);
                        i = block_end + 1;
                        continue;
                    }
                    let mut refs = Vec::new();
                    collect_attr_string_refs_with_lines(inner, &mut refs);
                    for (ident, line) in refs {
                        self.parsed.attr_string_refs.insert(ident.clone());
                        self.parsed.attr_string_ref_lines.push((ident, line));
                    }
                    self.mark_excluded(i, close);
                    i = close + 1;
                    continue;
                }
            }

            if self.tokens[i].is_punct("#") && i + 1 < end && self.tokens[i + 1].is_punct("[") {
                if let Some(close) = self.pairs.get(i + 1) {
                    let inner = &self.tokens[i + 2..close];
                    let flags = parse_attr_flags(inner);
                    if pending_line.is_none() {
                        pending_line = Some(self.tokens[i].line);
                    }
                    if flags.test_only {
                        pending_test = true;
                    }
                    let is_derive = inner.first().is_some_and(|t| {
                        t.kind == TokKind::Ident && !t.is_raw && t.text == "derive"
                    });
                    pending_attrs.push(PendingAttr {
                        hash_idx: i,
                        close_idx: close,
                        is_derive,
                    });
                    i = close + 1;
                    continue;
                }
            }

            if !pending_attrs.is_empty() {
                let attrs = std::mem::take(&mut pending_attrs);
                let is_test = std::mem::take(&mut pending_test);
                let first_line = pending_line.take().unwrap_or(self.tokens[i].line);
                self.flush_pending_attrs(&attrs, is_test);
                if is_test
                    && !(self.tokens[i].kind == TokKind::Punct
                        && matches!(self.tokens[i].text, ")" | "]" | "}"))
                {
                    let in_paren_or_bracket =
                        matches!(delim_stack.last().copied(), Some("(" | "["));
                    let item_end = find_body_cfg_end(
                        self.tokens,
                        self.pairs,
                        i,
                        end,
                        stop_at_comma,
                        in_paren_or_bracket,
                    );
                    self.parsed
                        .test_line_spans
                        .push((first_line, self.tokens[item_end].end_line));
                    self.mark_excluded(i, item_end);
                    i = item_end + 1;
                    continue;
                }
            }

            if !stop_at_comma && self.tokens[i].is_kw("use") {
                let stmt_end = find_semicolon_item_end(self.tokens, self.pairs, i, end);
                self.process_use_statement(i, stmt_end);
                i = stmt_end + 1;
                continue;
            }

            if self.tokens[i].kind == TokKind::Punct {
                match self.tokens[i].text {
                    "(" => delim_stack.push("("),
                    "[" => delim_stack.push("["),
                    "{" => delim_stack.push("{"),
                    ")" | "]" | "}" => {
                        delim_stack.pop();
                    }
                    _ => {}
                }
            }
            i += 1;
        }

        if !pending_attrs.is_empty() {
            self.flush_pending_attrs(&pending_attrs, pending_test);
        }
    }
}

/// Returns true when the tokens beginning at `start` look like a `match` arm pattern + optional
/// guard ending with top-level `=>` before `;`, `,`, or an unmatched closing delimiter (skipping
/// balanced `(...)`, `[...]`, and struct-pattern `{...}` groups such as
/// `#[cfg(test)] Pat { a } if a > 0 => baz(),` or `#[cfg(test)] Pat { a: 1 } | Pat { a: 2 } => ...`).
fn looks_like_match_arm(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    start: usize,
    limit: usize,
) -> bool {
    if start >= limit {
        return false;
    }
    if tokens[start].kind == TokKind::Ident
        && !tokens[start].is_raw
        && matches!(
            tokens[start].text,
            "pub"
                | "fn"
                | "struct"
                | "enum"
                | "trait"
                | "impl"
                | "mod"
                | "static"
                | "type"
                | "use"
                | "let"
                | "if"
                | "while"
                | "for"
                | "loop"
                | "match"
                | "return"
                | "async"
                | "unsafe"
                | "extern"
        )
    {
        return false;
    }
    let mut j = start;
    while j < limit {
        if tokens[j].kind == TokKind::Punct {
            match tokens[j].text {
                "(" | "[" | "{" => {
                    if let Some(close) = pairs.get(j) {
                        j = close + 1;
                        continue;
                    }
                    return false;
                }
                "=>" => return true,
                ";" | "," | ")" | "]" | "}" => return false,
                _ => {}
            }
        }
        j += 1;
    }
    false
}

fn parse_non_fn_decl(
    tokens: &[Token<'_>],
    cursor: usize,
    end: usize,
) -> Option<(PubItemKind, usize)> {
    if cursor >= end || tokens[cursor].kind != TokKind::Ident || tokens[cursor].is_raw {
        return None;
    }
    match tokens[cursor].text {
        "struct" if cursor + 1 < end && tokens[cursor + 1].kind == TokKind::Ident => {
            Some((PubItemKind::Struct, cursor + 1))
        }
        "enum" if cursor + 1 < end && tokens[cursor + 1].kind == TokKind::Ident => {
            Some((PubItemKind::Enum, cursor + 1))
        }
        "trait" if cursor + 1 < end && tokens[cursor + 1].kind == TokKind::Ident => {
            Some((PubItemKind::Trait, cursor + 1))
        }
        "unsafe" | "auto"
            if cursor + 2 < end
                && tokens[cursor + 1].is_kw("trait")
                && tokens[cursor + 2].kind == TokKind::Ident =>
        {
            Some((PubItemKind::Trait, cursor + 2))
        }
        "type" if cursor + 1 < end && tokens[cursor + 1].kind == TokKind::Ident => {
            Some((PubItemKind::TypeAlias, cursor + 1))
        }
        "const" if cursor + 1 < end && tokens[cursor + 1].kind == TokKind::Ident => {
            Some((PubItemKind::Const, cursor + 1))
        }
        "static" => {
            let mut next = cursor + 1;
            if next < end && tokens[next].is_kw("mut") {
                next += 1;
            }
            if next < end && tokens[next].kind == TokKind::Ident {
                Some((PubItemKind::Static, next))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn find_block_brace(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    start: usize,
    end: usize,
) -> Option<usize> {
    let mut i = start;
    while i < end {
        if tokens[i].kind == TokKind::Punct {
            match tokens[i].text {
                "(" | "[" => {
                    if let Some(close) = pairs.get(i) {
                        i = close + 1;
                        continue;
                    }
                }
                "<" => {
                    if let Some(after) = try_skip_header_angle_group(tokens, pairs, i, end) {
                        i = after;
                        continue;
                    }
                }
                "{" => return Some(i),
                ";" => return None,
                _ => {}
            }
        }
        i += 1;
    }
    None
}

/// Analyzes the header tokens of `impl ... {`, returning `(is_trait_impl, target_type_name)`.
fn analyze_impl_header(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    header_start: usize,
    brace_idx: usize,
) -> (bool, Option<String>) {
    let mut i = header_start;
    if i < brace_idx && tokens[i].is_punct("<") {
        i = skip_angle_group(tokens, pairs, i, brace_idx);
    }

    let mut for_idx: Option<usize> = None;
    let mut where_idx = brace_idx;
    let mut j = i;
    while j < brace_idx {
        if tokens[j].kind == TokKind::Punct {
            match tokens[j].text {
                "(" | "[" => {
                    if let Some(close) = pairs.get(j) {
                        j = close + 1;
                        continue;
                    }
                }
                "<" => {
                    j = skip_angle_group(tokens, pairs, j, brace_idx);
                    continue;
                }
                _ => {}
            }
        } else if tokens[j].is_kw("where") {
            where_idx = j;
            break;
        } else if tokens[j].is_kw("for") && for_idx.is_none() {
            for_idx = Some(j);
        }
        j += 1;
    }

    let (is_trait_impl, type_start) = match for_idx {
        Some(f) => (true, f + 1),
        None => (false, i),
    };

    let mut target_type: Option<String> = None;
    let mut k = type_start;
    while k < where_idx {
        if tokens[k].kind == TokKind::Punct {
            match tokens[k].text {
                "<" => {
                    k = skip_angle_group(tokens, pairs, k, where_idx);
                    continue;
                }
                "(" | "[" => {
                    if let Some(close) = pairs.get(k) {
                        k = close + 1;
                        continue;
                    }
                }
                _ => {}
            }
        } else if tokens[k].kind == TokKind::Ident
            && !tokens[k].is_kw("dyn")
            && !tokens[k].is_kw("mut")
            && !tokens[k].is_kw("const")
        {
            target_type = Some(tokens[k].text.to_owned());
        }
        k += 1;
    }

    (is_trait_impl, target_type)
}

fn skip_angle_group(
    tokens: &[Token<'_>],
    pairs: &BracketPairs,
    open_idx: usize,
    limit: usize,
) -> usize {
    let mut i = open_idx + 1;
    let mut depth = 1usize;
    while i < limit && depth > 0 {
        if tokens[i].kind == TokKind::Punct {
            match tokens[i].text {
                "(" | "[" | "{" => {
                    if let Some(close) = pairs.get(i) {
                        i = close + 1;
                        continue;
                    }
                }
                "<" => depth += 1,
                ">" => depth -= 1,
                _ => {}
            }
        }
        i += 1;
    }
    i
}

// ============================================================================
// Removed-identifier extraction from base source / diff fallback
// ============================================================================

fn extract_removed_non_test_idents_from_base(
    base_src: &str,
    removed_lines: &[(usize, String)],
) -> (BTreeSet<String>, HashMap<String, Vec<String>>) {
    let removed_line_set: HashSet<usize> = removed_lines.iter().map(|(l, _)| *l).collect();
    let tokens = lex_rust(base_src);
    let parsed = parse_rust_tokens("", "", &tokens, false, false);
    if parsed.whole_file_test_only {
        return (BTreeSet::new(), HashMap::new());
    }
    let mut idents = BTreeSet::new();
    for tok in &tokens {
        if tok.is_trackable_ident()
            && removed_line_set.contains(&tok.line)
            && !line_in_spans(tok.line, &parsed.test_line_spans)
            && !idents.contains(tok.text)
        {
            idents.insert(tok.text.to_owned());
        }
    }
    // Also capture non-doc attribute string references (e.g. `#[serde(default = "dep::fn")]`)
    // and non-test, non-doc Rust format-string references (`{IDENT}`, `{val:WIDTH$}`, `{val:.PREC$}`)
    // located on removed non-test lines. Both lists were collected after `excluded_non_ref_tokens`
    // filtering so `#[doc = "..."]`, `#[cfg(test)]`, and `b"..."`/`c"..."` strings never leak.
    for (ident, line) in &parsed.attr_string_ref_lines {
        if removed_line_set.contains(line) && !line_in_spans(*line, &parsed.test_line_spans) {
            idents.insert(ident.clone());
        }
    }
    for (ident, line) in &parsed.format_string_ref_lines {
        if removed_line_set.contains(line) && !line_in_spans(*line, &parsed.test_line_spans) {
            idents.insert(ident.clone());
        }
    }
    (idents, parsed.use_aliases)
}

fn extract_idents_from_removed_lines_fallback(
    removed_lines: &[(usize, String)],
) -> BTreeSet<String> {
    let mut combined = String::new();
    let mut idents = BTreeSet::new();
    for (line_no, line) in removed_lines {
        combined.push_str(line);
        combined.push('\n');
        // Capture `{IDENT}` / `{val:WIDTH$}` format interpolations even when the diff only
        // removed middle lines of a multi-line string literal without enclosing quotes.
        for (ident, _) in extract_format_interpolated_idents_with_lines(line, *line_no, false) {
            idents.insert(ident);
        }
    }
    for tok in lex_rust(&combined) {
        if tok.is_trackable_ident() {
            if !idents.contains(tok.text) {
                idents.insert(tok.text.to_owned());
            }
        } else if tok.kind == TokKind::Str {
            for (ident, _) in
                extract_format_interpolated_idents_with_lines(tok.text, tok.line, tok.is_raw)
            {
                idents.insert(ident);
            }
        }
    }
    idents
}

/// Parses an optional `[r#]IDENT` starting at `pos` inside `text`, returning
/// `Some((ident, is_raw_ident, end_byte))`.
fn scan_format_ident_at(text: &str, pos: usize) -> Option<(&str, bool, usize)> {
    let bytes = text.as_bytes();
    let n = bytes.len();
    let (ident_start, is_raw) = if pos + 2 < n
        && bytes[pos] == b'r'
        && bytes[pos + 1] == b'#'
        && is_ident_start_at(text, pos + 2)
    {
        (pos + 2, true)
    } else if pos < n && is_ident_start_at(text, pos) {
        (pos, false)
    } else {
        return None;
    };
    let ident_end = scan_ident_end(text, ident_start);
    Some((&text[ident_start..ident_end], is_raw, ident_end))
}

fn is_valid_format_ident(ident: &str, is_raw: bool) -> bool {
    !ident.is_empty() && ident != "_" && (is_raw || !is_rust_keyword(ident))
}

/// Parses `std::fmt` width/precision parameter captures (`{val:WIDTH$}`, `{:WIDTH$}`,
/// `{val:.PREC$}`, `{val:0>WIDTH$.PREC$}`, `{n:0WIDTH$}`, `{n:r#kw$}`) inside `text[spec_start..close]`.
fn extract_format_spec_param_idents(
    text: &str,
    spec_start: usize,
    close: usize,
    cur_line: usize,
    out: &mut Vec<(String, usize)>,
) {
    let bytes = text.as_bytes();
    let mut s = spec_start;
    if s >= close {
        return;
    }

    // 1. Optional `[fill]align` where `align` is `<` | `^` | `>` (UTF-8-safe fill char peek).
    if let Some(c1) = text[s..close].chars().next() {
        let after_c1 = s + c1.len_utf8();
        if after_c1 < close && matches!(bytes[after_c1], b'<' | b'^' | b'>') {
            s = after_c1 + 1;
        } else if matches!(c1, '<' | '^' | '>') {
            s = after_c1;
        }
    }

    // 2. Optional sign (`+` | `-`), alternate (`#`), and zero-pad (`0`).
    if s < close && matches!(bytes[s], b'+' | b'-') {
        s += 1;
    }
    if s < close && bytes[s] == b'#' {
        s += 1;
    }
    if s < close && bytes[s] == b'0' && !(s + 1 < close && bytes[s + 1] == b'$') {
        s += 1;
    }

    // 3. Optional width (`[r#]IDENT$` or digits[$]).
    if s < close {
        if let Some((ident, is_raw, end)) = scan_format_ident_at(text, s) {
            if end < close && bytes[end] == b'$' {
                if is_valid_format_ident(ident, is_raw) {
                    out.push((ident.to_owned(), cur_line));
                }
                s = end + 1;
            }
        } else if bytes[s].is_ascii_digit() {
            while s < close && bytes[s].is_ascii_digit() {
                s += 1;
            }
            if s < close && bytes[s] == b'$' {
                s += 1;
            }
        }
    }

    // 4. Optional `.precision` (`.[r#]IDENT$`, `.*`, or `.digits[$]`).
    if s < close && bytes[s] == b'.' {
        s += 1;
        if s < close {
            if let Some((ident, is_raw, end)) = scan_format_ident_at(text, s) {
                if end < close && bytes[end] == b'$' && is_valid_format_ident(ident, is_raw) {
                    out.push((ident.to_owned(), cur_line));
                }
            }
        }
    }
}

/// Extracts Rust format-string interpolated identifiers (`{IDENT}`, `{IDENT:...}`, `{val:WIDTH$}`,
/// `{:WIDTH$}`, `{val:.PREC$}`, `{val:0>WIDTH$.PREC$}`, `{n:0WIDTH$}`, `{n:r#kw$}`) from string
/// literal contents along with their 1-based source line numbers, skipping escaped `{{` / `}}`,
/// non-raw `\u{...}` / `\\` / `\\\n` escapes, positional `{0}`, JSON `{"key": ...}`, and keywords.
fn extract_format_interpolated_idents_with_lines(
    text: &str,
    start_line: usize,
    is_raw: bool,
) -> Vec<(String, usize)> {
    let bytes = text.as_bytes();
    let n = bytes.len();
    let mut out = Vec::new();
    let mut i = 0usize;
    let mut cur_line = start_line;

    while i < n {
        if !is_raw && bytes[i] == b'\\' {
            if i + 1 >= n {
                i += 1;
                continue;
            }
            match bytes[i + 1] {
                b'\n' => {
                    cur_line += 1;
                    i += 2;
                }
                b'u' if i + 2 < n && bytes[i + 2] == b'{' => {
                    // Skip Unicode escape `\u{HEX}` so e.g. `"\u{dead}"` / `"\u{feff}"` is never
                    // misparsed as a format placeholder.
                    let mut j = i + 3;
                    while j < n && bytes[j] != b'}' && bytes[j] != b'\n' {
                        j += 1;
                    }
                    if j < n && bytes[j] == b'}' {
                        i = j + 1;
                    } else {
                        i = j;
                    }
                }
                b if b < 0x80 => {
                    i += 2;
                }
                _ => {
                    i += 1 + text[i + 1..].chars().next().map_or(1, char::len_utf8);
                }
            }
            continue;
        }

        match bytes[i] {
            b'\n' => {
                cur_line += 1;
                i += 1;
            }
            b'{' => {
                if i + 1 < n && bytes[i + 1] == b'{' {
                    i += 2;
                    continue;
                }
                let p = i + 1;
                let (arg_ident, arg_end) =
                    if let Some((ident, is_raw_ident, end)) = scan_format_ident_at(text, p) {
                        (Some((ident, is_raw_ident)), end)
                    } else {
                        let mut d = p;
                        while d < n && bytes[d].is_ascii_digit() {
                            d += 1;
                        }
                        (None, d)
                    };

                if arg_end < n && bytes[arg_end] == b'}' {
                    if let Some((ident, is_raw_ident)) = arg_ident {
                        if is_valid_format_ident(ident, is_raw_ident) {
                            out.push((ident.to_owned(), cur_line));
                        }
                    }
                    i = arg_end + 1;
                    continue;
                }

                if arg_end < n && bytes[arg_end] == b':' {
                    // Find matching `}` for the format specifier on the same line without crossing `{`.
                    let spec_start = arg_end + 1;
                    let mut close = spec_start;
                    while close < n && !matches!(bytes[close], b'}' | b'{' | b'\n') {
                        if !is_raw && bytes[close] == b'\\' && close + 1 < n {
                            if bytes[close + 1] == b'\n' {
                                break;
                            }
                            close += if bytes[close + 1] < 0x80 {
                                2
                            } else {
                                1 + text[close + 1..].chars().next().map_or(1, char::len_utf8)
                            };
                        } else if bytes[close] < 0x80 {
                            close += 1;
                        } else {
                            close += text[close..].chars().next().map_or(1, char::len_utf8);
                        }
                    }
                    if close < n && bytes[close] == b'}' {
                        if let Some((ident, is_raw_ident)) = arg_ident {
                            if is_valid_format_ident(ident, is_raw_ident) {
                                out.push((ident.to_owned(), cur_line));
                            }
                        }
                        extract_format_spec_param_idents(
                            text, spec_start, close, cur_line, &mut out,
                        );
                        i = close + 1;
                        continue;
                    }
                }
                i += 1;
            }
            b'}' => {
                if i + 1 < n && bytes[i + 1] == b'}' {
                    i += 2;
                    continue;
                }
                i += 1;
            }
            b if b < 0x80 => {
                i += 1;
            }
            _ => {
                i += text[i..].chars().next().map_or(1, char::len_utf8);
            }
        }
    }

    out
}

fn line_in_spans(line: usize, spans: &[(usize, usize)]) -> bool {
    spans.iter().any(|&(lo, hi)| line >= lo && line <= hi)
}

// ============================================================================
// Workspace file discovery, test-module classification, and inverted caller index
// ============================================================================

fn is_test_path_for_package(pkg: &WorkspacePackage, rel_path: &str) -> bool {
    let crate_rel = strip_pkg_prefix(pkg, rel_path);
    let parts: Vec<&str> = crate_rel.split('/').collect();
    if matches!(parts.first().copied(), Some("tests" | "benches")) {
        return true;
    }
    if parts.len() >= 2 && parts[..parts.len() - 1].contains(&"tests") {
        return true;
    }
    false
}

fn is_named_like_test_file(rel_path: &str) -> bool {
    let file_name = rel_path.rsplit('/').next().unwrap_or(rel_path);
    file_name == "tests.rs" || file_name.ends_with("_tests.rs")
}

fn is_bin_crate_root(crate_rel: &str) -> bool {
    if crate_rel == "src/main.rs" {
        return true;
    }
    if let Some(after_bin) = crate_rel.strip_prefix("src/bin/") {
        if !after_bin.contains('/') && after_bin.ends_with(".rs") {
            return true;
        }
        let mut parts = after_bin.split('/');
        if let (Some(dir), Some("main.rs"), None) = (parts.next(), parts.next(), parts.next()) {
            return !dir.is_empty();
        }
    }
    false
}

type IdentIndex<'a> = HashMap<&'a str, Vec<(&'a str, &'a ParsedRustFile, &'a [usize])>>;

struct WorkspaceIndex {
    /// Files definitively classified as test-only (excluded from references & candidates).
    test_only_files: HashSet<String>,
    /// Files reached via non-test library module tree whose candidates are eligible
    /// (excludes `src/main.rs`, `src/bin/`, `build.rs`, and files reached only via
    /// `#[cfg(fuzzing)]` / `#[allow(dead_code)]` out-of-line `mod` declarations).
    candidate_eligible_files: HashSet<String>,
    /// Parsed non-test `.rs` files keyed by repo-relative path.
    non_test_files: BTreeMap<String, (String, ParsedRustFile)>,
}

impl WorkspaceIndex {
    fn build(canon_root: &Path, graph: &CargoWorkspaceGraph) -> Result<Self> {
        let dev_only = graph.dev_only_packages();
        let mut all_crate_files: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut total_files = 0usize;

        for pkg in graph.packages.values() {
            let pkg_dir = if pkg.rel_dir.is_empty() {
                canon_root.to_path_buf()
            } else {
                canon_root.join(&pkg.rel_dir)
            };
            if !pkg_dir.is_dir() {
                continue;
            }
            let mut found = Vec::new();
            collect_rs_files_under(
                canon_root,
                &pkg_dir,
                graph,
                &pkg.name,
                &mut found,
                &mut total_files,
            )?;
            all_crate_files.insert(pkg.name.clone(), found);
        }

        let mut test_only_files: HashSet<String> = HashSet::new();
        let mut candidate_eligible_files: HashSet<String> = HashSet::new();
        let mut non_test_files: BTreeMap<String, (String, ParsedRustFile)> = BTreeMap::new();

        for (pkg_name, files) in &all_crate_files {
            let Some(pkg) = graph.packages.get(pkg_name) else {
                continue;
            };
            if dev_only.contains(pkg_name) {
                for f in files {
                    test_only_files.insert(f.clone());
                }
                continue;
            }

            let file_set: HashSet<&str> = files.iter().map(String::as_str).collect();
            let mut parsed_map: BTreeMap<String, ParsedRustFile> = BTreeMap::new();

            for rel in files {
                if is_test_path_for_package(pkg, rel) {
                    test_only_files.insert(rel.clone());
                    continue;
                }
                let Some(src) = read_contained_rs(canon_root, rel) else {
                    continue;
                };
                let parsed = parse_rust_file(pkg_name, rel, &src, true);
                parsed_map.insert(rel.clone(), parsed);
            }

            let lib_root_rel = pkg.lib_target_path.as_deref().unwrap_or("src/lib.rs");

            // Track reachability state `(file, is_test, from_lib, skip_cand)` from crate roots.
            let mut reached_non_test: HashSet<&str> = HashSet::new();
            let mut reached_test_only: HashSet<&str> = HashSet::new();
            let mut reached_lib_candidates: HashSet<&str> = HashSet::new();
            let mut visited_states: HashSet<(&str, bool, bool, bool)> = HashSet::new();
            let mut queue: VecDeque<(&str, bool, bool, bool, bool)> = VecDeque::new();

            for (rel, parsed) in &parsed_map {
                let Some(&rel_ref) = file_set.get(rel.as_str()) else {
                    continue;
                };
                let crate_rel = strip_pkg_prefix(pkg, rel_ref);
                let root_test = parsed.whole_file_test_only;
                if crate_rel == lib_root_rel {
                    queue.push_back((rel_ref, root_test, !root_test, root_test, true));
                } else if is_bin_crate_root(crate_rel) || crate_rel == "build.rs" {
                    queue.push_back((rel_ref, root_test, false, true, true));
                }
            }

            while let Some((rel, parent_test, from_lib, skip_cand, is_mod_rs)) = queue.pop_front() {
                let Some(parsed) = parsed_map.get(rel) else {
                    continue;
                };
                let effective_test = parent_test || parsed.whole_file_test_only;
                let effective_from_lib = from_lib && !effective_test;
                let effective_skip = skip_cand || effective_test;
                if !visited_states.insert((rel, effective_test, effective_from_lib, effective_skip))
                {
                    continue;
                }
                if effective_test {
                    reached_test_only.insert(rel);
                } else {
                    reached_non_test.insert(rel);
                    if effective_from_lib && !effective_skip {
                        reached_lib_candidates.insert(rel);
                    }
                }
                for decl in &parsed.mod_decls {
                    let child_test = effective_test || decl.test_only;
                    let child_skip = effective_skip || decl.skip_candidate || child_test;
                    if let Some((child_rel, child_is_mod_rs)) =
                        resolve_mod_decl(canon_root, rel, is_mod_rs, decl)
                    {
                        if let Some(&child_ref) = file_set.get(child_rel.as_str()) {
                            queue.push_back((
                                child_ref,
                                child_test,
                                effective_from_lib && !child_test,
                                child_skip,
                                child_is_mod_rs,
                            ));
                        }
                    }
                }
            }

            for (rel, parsed) in parsed_map {
                let rel_str = rel.as_str();
                let test_only = parsed.whole_file_test_only
                    || (reached_test_only.contains(rel_str) && !reached_non_test.contains(rel_str))
                    || (!reached_non_test.contains(rel_str) && is_named_like_test_file(rel_str));
                if test_only {
                    test_only_files.insert(rel);
                } else {
                    if reached_lib_candidates.contains(rel_str) {
                        candidate_eligible_files.insert(rel.clone());
                    }
                    non_test_files.insert(rel, (pkg_name.clone(), parsed));
                }
            }
        }

        Ok(Self {
            test_only_files,
            candidate_eligible_files,
            non_test_files,
        })
    }

    fn collect_candidates(
        &self,
        dep_crates: &BTreeSet<String>,
        filter_by_crate: Option<&BTreeMap<String, BTreeSet<String>>>,
    ) -> Vec<&CollectedPubItem> {
        let mut out = Vec::new();
        for (rel, (pkg_name, parsed)) in &self.non_test_files {
            if !dep_crates.contains(pkg_name) || !self.candidate_eligible_files.contains(rel) {
                continue;
            }
            let allowed = filter_by_crate.and_then(|m| m.get(pkg_name));
            for item in &parsed.pub_items {
                if let Some(allowed_idents) = allowed {
                    if !allowed_idents.contains(&item.name) {
                        continue;
                    }
                }
                out.push(item);
            }
        }
        out.sort_by(|a, b| {
            a.crate_name
                .cmp(&b.crate_name)
                .then(a.file.cmp(&b.file))
                .then(a.line.cmp(&b.line))
                .then(a.name.cmp(&b.name))
        });
        out
    }

    fn find_dead_candidates(
        &self,
        candidates: &[&CollectedPubItem],
        ident_removed_from: &BTreeMap<String, BTreeSet<String>>,
    ) -> Vec<DeadDependencyItem> {
        if candidates.is_empty() {
            return Vec::new();
        }

        // Deduplicated global alias graph (`orig -> aliases`).
        let mut alias_edges: HashMap<&str, HashSet<&str>> = HashMap::new();
        // Inverted indices built once in O(total tokens) so each candidate check is O(matching files).
        let mut ident_index: IdentIndex<'_> = HashMap::new();
        let mut attr_ref_index: HashSet<&str> = HashSet::new();

        for (file_path, (_pkg, parsed)) in &self.non_test_files {
            for (orig, aliases) in &parsed.use_aliases {
                let entry = alias_edges.entry(orig.as_str()).or_default();
                for a in aliases {
                    entry.insert(a.as_str());
                }
            }
            for attr_ref in &parsed.attr_string_refs {
                attr_ref_index.insert(attr_ref.as_str());
            }
            for (ident, positions) in &parsed.ident_occ_positions {
                ident_index.entry(ident.as_str()).or_default().push((
                    file_path.as_str(),
                    parsed,
                    positions.as_slice(),
                ));
            }
        }

        // Precompute each candidate's transitive alias name set once.
        let candidate_names: Vec<Vec<&str>> = candidates
            .iter()
            .map(|cand| expand_aliases(cand.name.as_str(), &alias_edges))
            .collect();

        // Fixed-point check: once a candidate (e.g. `Store::plan_costs`) is proven dead,
        // references strictly inside its own body/signature no longer keep other candidates
        // (e.g. its return type `PlanCostSummary`) artificially alive.
        let mut is_dead = vec![false; candidates.len()];
        let mut dead_spans_by_file: HashMap<&str, Vec<(usize, usize)>> = HashMap::new();
        loop {
            let mut progressed = false;
            for (idx, &cand) in candidates.iter().enumerate() {
                if is_dead[idx] {
                    continue;
                }
                if !has_remaining_non_test_reference(
                    cand,
                    &candidate_names[idx],
                    &ident_index,
                    &attr_ref_index,
                    &dead_spans_by_file,
                ) {
                    is_dead[idx] = true;
                    dead_spans_by_file
                        .entry(cand.file.as_str())
                        .or_default()
                        .push(cand.own_tok_range);
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }

        let mut findings = Vec::new();
        for (idx, &cand) in candidates.iter().enumerate() {
            if !is_dead[idx] {
                continue;
            }
            let removed_from_crates: Vec<String> = ident_removed_from
                .get(&cand.name)
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default();
            let item_display = cand.display_name();
            findings.push(DeadDependencyItem {
                crate_name: cand.crate_name.clone(),
                kind: cand.kind,
                name: cand.name.clone(),
                owner_type: cand.owner_type.clone(),
                suggestion: format!(
                    "consider deleting unused `pub {} {}` from `{}`",
                    cand.kind.label(),
                    item_display,
                    cand.file
                ),
                item: item_display,
                file: cand.file.clone(),
                line: cand.line,
                removed_from_crates,
            });
        }
        findings
    }
}

fn expand_aliases<'a>(
    root: &'a str,
    alias_edges: &HashMap<&'a str, HashSet<&'a str>>,
) -> Vec<&'a str> {
    let mut names = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    let mut queue: VecDeque<&str> = VecDeque::new();
    seen.insert(root);
    queue.push_back(root);
    while let Some(curr) = queue.pop_front() {
        names.push(curr);
        if let Some(nexts) = alias_edges.get(curr) {
            for &alias in nexts {
                if seen.insert(alias) {
                    queue.push_back(alias);
                }
            }
        }
    }
    names
}

fn has_remaining_non_test_reference(
    cand: &CollectedPubItem,
    names_to_check: &[&str],
    ident_index: &IdentIndex<'_>,
    attr_ref_index: &HashSet<&str>,
    dead_spans_by_file: &HashMap<&str, Vec<(usize, usize)>>,
) -> bool {
    let is_type_like = matches!(
        cand.kind,
        PubItemKind::Struct | PubItemKind::Enum | PubItemKind::Trait | PubItemKind::TypeAlias
    );

    for &name in names_to_check {
        if attr_ref_index.contains(name) {
            return true;
        }
        let Some(entries) = ident_index.get(name) else {
            continue;
        };
        for &(file_path, parsed, positions) in entries {
            let is_decl_file = file_path == cand.file && name == cand.name;
            let self_impls = if is_type_like && name == cand.name {
                parsed.self_impl_spans.get(name).map(Vec::as_slice)
            } else {
                None
            };
            let dead_spans = dead_spans_by_file.get(file_path).map(Vec::as_slice);

            for &pos in positions {
                if is_decl_file && pos >= cand.own_tok_range.0 && pos <= cand.own_tok_range.1 {
                    continue;
                }
                if let Some(spans) = self_impls {
                    if spans.iter().any(|&(lo, hi)| pos >= lo && pos <= hi) {
                        continue;
                    }
                }
                if let Some(spans) = dead_spans {
                    if spans.iter().any(|&(lo, hi)| pos >= lo && pos <= hi) {
                        continue;
                    }
                }
                return true;
            }
        }
    }
    false
}

fn strip_pkg_prefix<'a>(pkg: &WorkspacePackage, rel_path: &'a str) -> &'a str {
    if pkg.rel_dir.is_empty() {
        rel_path
    } else {
        rel_path
            .strip_prefix(&pkg.rel_dir)
            .and_then(|r| r.strip_prefix('/'))
            .unwrap_or(rel_path)
    }
}

fn resolve_mod_decl(
    canon_root: &Path,
    parent_rel: &str,
    parent_is_mod_rs: bool,
    decl: &ModDecl,
) -> Option<(String, bool)> {
    let parent_path = Path::new(parent_rel);
    let parent_dir = parent_path.parent().unwrap_or_else(|| Path::new(""));
    let mut base_dir = if parent_is_mod_rs {
        parent_dir.to_path_buf()
    } else {
        let stem = parent_path.file_stem()?.to_str()?;
        parent_dir.join(stem)
    };
    for inline in &decl.inline_stack {
        base_dir = base_dir.join(inline);
    }

    if let Some(ref override_path) = decl.path_override {
        // Per Rust Reference: `#[path]` outside inline `mod { ... }` resolves relative to
        // the source file's directory (`parent_dir`); inside an inline `mod`, relative to `base_dir`.
        let dir = if decl.inline_stack.is_empty() {
            parent_dir.to_path_buf()
        } else {
            base_dir
        };
        let joined = normalize_rel_path_buf(&dir.join(override_path))?;
        let abs = canon_root.join(&joined);
        let canon = std::fs::canonicalize(&abs).ok()?;
        if !canon.starts_with(canon_root) || !canon.is_file() {
            return None;
        }
        let rel = canon
            .strip_prefix(canon_root)
            .ok()?
            .to_string_lossy()
            .replace('\\', "/");
        return Some((rel, true));
    }

    for (cand, is_mod_rs) in [
        (base_dir.join(format!("{}.rs", decl.name)), false),
        (base_dir.join(&decl.name).join("mod.rs"), true),
    ] {
        let Some(norm) = normalize_rel_path_buf(&cand) else {
            continue;
        };
        let abs = canon_root.join(&norm);
        if let Ok(canon) = std::fs::canonicalize(&abs) {
            if canon.starts_with(canon_root) && canon.is_file() {
                if let Ok(rel) = canon.strip_prefix(canon_root) {
                    return Some((rel.to_string_lossy().replace('\\', "/"), is_mod_rs));
                }
            }
        }
    }
    None
}

fn normalize_rel_path_buf(path: &Path) -> Option<PathBuf> {
    let mut stack = Vec::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::Normal(s) => stack.push(s),
            Component::ParentDir => {
                stack.pop()?;
            }
            Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    let mut out = PathBuf::new();
    for s in stack {
        out.push(s);
    }
    Some(out)
}

fn collect_rs_files_under(
    canon_root: &Path,
    dir: &Path,
    graph: &CargoWorkspaceGraph,
    owner_pkg: &str,
    out: &mut Vec<String>,
    total_files: &mut usize,
) -> Result<()> {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(curr) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&curr) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            let file_name = entry.file_name();
            let name_str = file_name.to_string_lossy();
            if meta.is_dir() {
                if matches!(name_str.as_ref(), "target" | ".git" | "node_modules") {
                    continue;
                }
                stack.push(path);
                continue;
            }
            if !meta.is_file() || !name_str.ends_with(".rs") {
                continue;
            }
            let Ok(rel) = path.strip_prefix(canon_root) else {
                continue;
            };
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            if graph
                .package_for_path(&rel_str)
                .is_none_or(|p| p.name != owner_pkg)
            {
                continue;
            }
            *total_files += 1;
            ensure!(
                *total_files <= MAX_WORKSPACE_RUST_FILES,
                "Workspace exceeds maximum {MAX_WORKSPACE_RUST_FILES} Rust files for dead-dependency scan"
            );
            out.push(rel_str);
        }
    }
    out.sort();
    Ok(())
}

fn read_contained_rs(canon_root: &Path, rel_path: &str) -> Option<String> {
    let abs = canon_root.join(rel_path);
    let canon = std::fs::canonicalize(&abs).ok()?;
    if !canon.starts_with(canon_root) {
        return None;
    }
    let meta = std::fs::metadata(&canon).ok()?;
    if !meta.is_file() || meta.len() > MAX_RUST_FILE_BYTES {
        return None;
    }
    std::fs::read_to_string(&canon).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn write_file(root: &Path, rel: &str, content: &str) {
        let p = root.join(rel);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(p, content).unwrap();
    }

    fn git(repo: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(args)
            .output()
            .expect("run git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn git_commit(repo: &Path, msg: &str) -> String {
        git(repo, &["add", "-A"]);
        git(
            repo,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-qm",
                msg,
            ],
        );
        git(repo, &["rev-parse", "HEAD"])
    }

    fn build_workspace_fixture() -> (TempDir, String) {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        git(root, &["init", "-q", "-b", "main"]);

        write_file(
            root,
            "Cargo.toml",
            r#"[workspace]
resolver = "2"
members = [
    "crates/orch-core",
    "crates/orch-domain",
    "crates/orch-test-fixtures",
    "crates/orchestrator",
]
"#,
        );
        write_file(
            root,
            "crates/orch-core/Cargo.toml",
            r#"[package]
name = "orch-core"
version = "0.1.0"
edition = "2021"
"#,
        );
        write_file(
            root,
            "crates/orch-core/src/lib.rs",
            r#"pub type Result<T> = std::result::Result<T, String>;

pub fn legacy_core_price(cents: u64) -> u64 {
    cents * 2
}

pub fn live_core_id() -> Result<u64> {
    Ok(42)
}
"#,
        );
        write_file(
            root,
            "crates/orch-domain/Cargo.toml",
            r#"[package]
name = "orch-domain"
version = "0.1.0"
edition = "2021"

[dependencies]
orch-core = { path = "../orch-core" }
"#,
        );
        write_file(
            root,
            "crates/orch-domain/src/lib.rs",
            r#"pub mod store;
pub use store::{PlanCostSummary, Store};

#[cfg(fuzzing)]
pub mod fuzz_out_of_line;

#[cfg(feature = "test-support")]
pub fn test_support_seed() -> u64 {
    1
}

#[cfg(any(fuzzing, test))]
pub fn fuzz_or_test_entry(data: &[u8]) -> usize {
    data.len()
}
"#,
        );
        write_file(
            root,
            "crates/orch-domain/src/fuzz_out_of_line.rs",
            "pub fn fuzz_only_out_of_line() -> usize { 0 }\n",
        );
        write_file(
            root,
            "crates/orch-domain/src/store.rs",
            r#"use std::fmt;

pub struct Store;

pub struct PlanCostSummary {
    pub total_cents: u64,
}

impl PlanCostSummary {
    pub fn total(&self) -> u64 {
        self.total_cents
    }
}

impl fmt::Display for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Store")
    }
}

impl Store {
    pub async fn plan_costs(&self) -> PlanCostSummary {
        let _ = "plan_costs";
        PlanCostSummary { total_cents: orch_core::live_core_id().unwrap_or(0) }
    }

    pub fn active_budget(&self) -> u64 {
        orch_core::live_core_id().unwrap_or(0)
    }

    pub fn default_retries() -> u32 {
        3
    }

    pub fn aliased_helper() -> u32 {
        7
    }

    pub fn r#match(&self) -> u32 {
        1
    }

    #[allow(dead_code)]
    pub fn intentionally_kept(&self) -> u64 {
        0
    }

    pub(crate) fn crate_private_helper(&self) -> u64 {
        1
    }
}

pub trait MetricsExt {
    fn emit_metric(&self);
}

impl MetricsExt for Store {
    fn emit_metric(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_plan_costs_still_calls_it() {
        let s = Store;
        let _ = s.plan_costs();
    }
}
"#,
        );
        write_file(
            root,
            "crates/orch-test-fixtures/Cargo.toml",
            r#"[package]
name = "orch-test-fixtures"
version = "0.1.0"
edition = "2021"

[dependencies]
orch-domain = { path = "../orch-domain" }
"#,
        );
        write_file(
            root,
            "crates/orch-test-fixtures/src/lib.rs",
            r#"use orch_domain::Store;

pub async fn fixture_plan_costs(s: &Store) -> u64 {
    s.plan_costs().await.total_cents
}
"#,
        );
        write_file(
            root,
            "crates/orchestrator/Cargo.toml",
            r#"[package]
name = "orchestrator"
version = "0.1.0"
edition = "2021"

[dependencies]
orch-core = { path = "../orch-core" }
orch-domain = { path = "../orch-domain" }

[dev-dependencies]
orch-test-fixtures = { path = "../orch-test-fixtures" }
"#,
        );
        write_file(
            root,
            "crates/orchestrator/src/main.rs",
            r#"use orch_domain::{PlanCostSummary, Store};
use orch_domain::store::MetricsExt as _;

#[allow(dead_code)]
struct Config {
    #[serde(default = "orch_domain::Store::default_retries")]
    retries: u32,
}

fn use_alias(#[cfg(feature = "test-support")] _flag: bool, store: &Store) -> u32 {
    let _ = store.r#match();
    Store::aliased_helper()
}

pub async fn render_dashboard(store: &Store) -> orch_core::Result<u64> {
    let summary: PlanCostSummary = store.plan_costs().await;
    let _ = orch_core::legacy_core_price(summary.total_cents);
    let _ = store.active_budget();
    let _ = use_alias(store);
    store.emit_metric();
    Ok(summary.total_cents)
}

fn main() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_test_calls_plan_costs() {
        let s = Store;
        let _ = s.plan_costs();
    }
}
"#,
        );
        write_file(
            root,
            "crates/orchestrator/tests/integration.rs",
            r#"use orch_domain::Store;

#[test]
fn integration_calls_plan_costs() {
    let s = Store;
    let _ = s.plan_costs();
}
"#,
        );

        let base = git_commit(root, "base");
        (tmp, base)
    }

    #[test]
    fn workspace_fixture_flags_orphaned_pub_method_and_type_even_when_tests_call_it() {
        let (tmp, base) = build_workspace_fixture();
        let root = tmp.path();

        // Also enable diff.mnemonicPrefix=true in local git config to verify HIGH #3 hardening!
        git(root, &["config", "diff.mnemonicPrefix", "true"]);

        write_file(
            root,
            "crates/orchestrator/src/main.rs",
            r#"use orch_domain::Store;
use orch_domain::store::MetricsExt as _;

#[allow(dead_code)]
struct Config {
    #[serde(default = "orch_domain::Store::default_retries")]
    retries: u32,
}

fn use_alias(#[cfg(feature = "test-support")] _flag: bool, store: &Store) -> u32 {
    let _ = store.r#match();
    Store::aliased_helper()
}

pub async fn render_dashboard(store: &Store) -> orch_core::Result<u64> {
    let _ = store.active_budget();
    let _ = use_alias(store);
    store.emit_metric();
    Ok(0)
}

fn main() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_test_calls_plan_costs() {
        let s = Store;
        let _ = s.plan_costs();
    }
}
"#,
        );
        let head = git_commit(root, "remove last non-test callers");

        let report = scan_dead_dependency_items_git(root, &base, &head).unwrap();
        assert!(!report.full_sweep);
        assert_eq!(report.changed_crates, vec!["orchestrator".to_owned()]);
        assert!(!report.passes(DeadDependencyItemsMode::Fail));
        assert!(report.passes(DeadDependencyItemsMode::Warn));

        let items: BTreeSet<String> = report.findings.iter().map(|f| f.item.clone()).collect();
        assert!(items.contains("Store::plan_costs"), "got: {items:?}");
        assert!(items.contains("PlanCostSummary"), "got: {items:?}");
        assert!(items.contains("legacy_core_price"), "got: {items:?}");

        assert!(!items.contains("Store::active_budget"));
        assert!(!items.contains("Store::default_retries"));
        assert!(!items.contains("Store::aliased_helper"));
        assert!(!items.contains("Store::match"));
        assert!(!items.contains("Result"));
        assert!(!items.contains("MetricsExt"));
        assert!(!items.contains("Store::fmt"));
        assert!(!items.contains("Store::intentionally_kept"));
    }

    #[test]
    fn unchanged_calls_modified_calls_test_deletions_and_trait_impls_have_no_false_positives() {
        let (tmp, base) = build_workspace_fixture();
        let root = tmp.path();

        write_file(
            root,
            "crates/orchestrator/src/main.rs",
            r#"use orch_domain::{PlanCostSummary, Store};
use orch_domain::store::MetricsExt as _;

#[allow(dead_code)]
struct Config {
    #[serde(default = "orch_domain::Store::default_retries")]
    retries: u32,
}

fn use_alias(#[cfg(feature = "test-support")] _flag: bool, store: &Store) -> u32 {
    let _ = store.r#match();
    Store::aliased_helper()
}

pub async fn render_dashboard(store: &Store) -> orch_core::Result<u64> {
    let summary: PlanCostSummary = store.plan_costs().await;
    let total = orch_core::legacy_core_price(summary.total_cents);
    let budget = store.active_budget() + total;
    let _ = use_alias(store);
    store.emit_metric();
    Ok(budget)
}

fn main() {}

#[cfg(test)]
mod tests {
    #[test]
    fn inline_test_removed_call() {
        assert_eq!(1, 1);
    }
}
"#,
        );
        write_file(
            root,
            "crates/orchestrator/tests/integration.rs",
            "#[test]\nfn integration_empty() {}\n",
        );

        let head = git_commit(root, "modify calls and edit tests only");
        let report = scan_dead_dependency_items_git(root, &base, &head).unwrap();
        assert!(
            report.findings.is_empty(),
            "expected zero false positives, got: {:?}",
            report.findings
        );
        assert!(report.passes(DeadDependencyItemsMode::Fail));
    }

    #[test]
    fn deleting_call_only_inside_inline_cfg_test_does_not_flag_preexisting_unused_dep() {
        let (tmp, _base) = build_workspace_fixture();
        let root = tmp.path();

        write_file(
            root,
            "crates/orch-domain/src/extra.rs",
            "pub fn already_test_only_helper() -> u32 { 9 }\n",
        );
        let lib_src = std::fs::read_to_string(root.join("crates/orch-domain/src/lib.rs")).unwrap();
        write_file(
            root,
            "crates/orch-domain/src/lib.rs",
            &format!("pub mod extra;\n{lib_src}"),
        );
        let base_main =
            std::fs::read_to_string(root.join("crates/orchestrator/src/main.rs")).unwrap();
        let with_test_call = base_main.replace(
            "let _ = s.plan_costs();",
            "let _ = s.plan_costs();\n        let _ = orch_domain::extra::already_test_only_helper();",
        );
        write_file(root, "crates/orchestrator/src/main.rs", &with_test_call);
        let base2 = git_commit(root, "add test-only caller");

        write_file(root, "crates/orchestrator/src/main.rs", &base_main);
        let head2 = git_commit(root, "remove inline cfg(test) call");

        let report = scan_dead_dependency_items_git(root, &base2, &head2).unwrap();
        assert!(
            report.findings.is_empty(),
            "deleting an inline #[cfg(test)] line should not trigger diff-scoped findings: {:?}",
            report.findings
        );
    }

    #[test]
    fn use_alias_keeps_live_and_removing_aliased_call_or_serde_attr_flags_dead_item() {
        let (tmp, _base) = build_workspace_fixture();
        let root = tmp.path();

        // Switch orchestrator to call `legacy_core_price` via alias `compute_legacy_price`
        write_file(
            root,
            "crates/orchestrator/src/other.rs",
            r#"use orch_core::legacy_core_price as compute_legacy_price;

pub fn keep_alive() -> u64 {
    compute_legacy_price(5)
}
"#,
        );
        let main_src =
            std::fs::read_to_string(root.join("crates/orchestrator/src/main.rs")).unwrap();
        let updated = format!(
            "mod other;\n{}",
            main_src.replace(
                "let _ = orch_core::legacy_core_price(summary.total_cents);",
                "let _ = other::keep_alive();"
            )
        );
        write_file(root, "crates/orchestrator/src/main.rs", &updated);
        let base_aliased = git_commit(root, "switch to aliased call");

        // Now remove ONLY the aliased call `compute_legacy_price(5)` (leaving the `use ... as` line)
        // AND remove `#[serde(default = "orch_domain::Store::default_retries")]`!
        write_file(
            root,
            "crates/orchestrator/src/other.rs",
            r#"use orch_core::legacy_core_price as compute_legacy_price;

pub fn keep_alive() -> u64 {
    0
}
"#,
        );
        write_file(
            root,
            "crates/orchestrator/src/main.rs",
            &updated.replace(
                "#[serde(default = \"orch_domain::Store::default_retries\")]",
                "",
            ),
        );
        let head_removed = git_commit(root, "remove aliased call and serde attr ref");

        let report = scan_dead_dependency_items_git(root, &base_aliased, &head_removed).unwrap();
        let items: BTreeSet<String> = report.findings.iter().map(|f| f.item.clone()).collect();
        assert!(
            items.contains("legacy_core_price"),
            "removing aliased call should resolve back to legacy_core_price: {items:?}"
        );
        assert!(
            items.contains("Store::default_retries"),
            "removing serde attr string ref should catch Store::default_retries: {items:?}"
        );
    }

    #[test]
    fn scheduled_full_sweep_preserves_prelude_raw_idents_and_skips_fuzz_and_bin_targets() {
        let (tmp, _base) = build_workspace_fixture();
        let root = tmp.path();

        // Add an uncalled helper in orch-domain lib AND a `pub fn` in orch-domain `src/main.rs`
        // (hybrid lib+bin crate: bin `pub fn` must NOT be flagged as a dead library export).
        write_file(
            root,
            "crates/orch-domain/src/extra.rs",
            "pub fn never_called_anywhere() -> u32 { 1 }\n",
        );
        write_file(
            root,
            "crates/orch-domain/src/main.rs",
            "pub fn bin_only_helper() {}\nfn main() {}\n",
        );
        let lib_src = std::fs::read_to_string(root.join("crates/orch-domain/src/lib.rs")).unwrap();
        write_file(
            root,
            "crates/orch-domain/src/lib.rs",
            &format!("pub mod extra;\n{lib_src}"),
        );

        // Add an item with `#[derive(MetricsExt)]` BEFORE `#[cfg(test)]` to verify attr buffering!
        // Also add `x.r#use` inside a fn body to verify raw keyword ident does not eat live calls!
        write_file(
            root,
            "crates/orch-domain/src/attr_order.rs",
            r#"pub trait DeadTrait {}
pub fn kept_after_raw_use() -> u32 { 1 }
"#,
        );
        let lib_src2 = std::fs::read_to_string(root.join("crates/orch-domain/src/lib.rs")).unwrap();
        write_file(
            root,
            "crates/orch-domain/src/lib.rs",
            &format!("pub mod attr_order;\n{lib_src2}"),
        );
        let main_src =
            std::fs::read_to_string(root.join("crates/orchestrator/src/main.rs")).unwrap();
        write_file(
            root,
            "crates/orchestrator/src/main.rs",
            &format!(
                "{main_src}\n#[derive(orch_domain::attr_order::DeadTrait)]\n#[cfg(test)]\nstruct TestOnlyDerived;\nfn raw_use_caller(r#use: u32) -> u32 {{ let _ = r#use; orch_domain::attr_order::kept_after_raw_use() }}\n"
            ),
        );

        let graph = resolve_cargo_workspace(root).unwrap();
        let report = scan_dead_dependency_items_full_sweep(root, &graph).unwrap();
        assert!(report.full_sweep);
        assert!(report
            .scanned_dep_crates
            .contains(&"orch-domain".to_owned()));
        assert!(report.scanned_dep_crates.contains(&"orch-core".to_owned()));
        assert!(!report
            .scanned_dep_crates
            .contains(&"orchestrator".to_owned()));
        assert!(!report
            .scanned_dep_crates
            .contains(&"orch-test-fixtures".to_owned()));

        let items: BTreeSet<String> = report.findings.iter().map(|f| f.item.clone()).collect();
        assert!(items.contains("never_called_anywhere"), "got: {items:?}");
        assert!(items.contains("PlanCostSummary::total"), "got: {items:?}");
        // `#[derive(DeadTrait)]` placed BEFORE `#[cfg(test)]` must NOT keep DeadTrait alive!
        assert!(items.contains("DeadTrait"), "got: {items:?}");

        // Must NOT false-positive on:
        assert!(
            !items.contains("Result"),
            "prelude type Result must not false-positive: {items:?}"
        );
        assert!(
            !items.contains("Store::match"),
            "raw ident r#match must not false-positive: {items:?}"
        );
        assert!(
            !items.contains("kept_after_raw_use"),
            "r#use must not swallow subsequent calls: {items:?}"
        );
        assert!(
            !items.contains("bin_only_helper"),
            "bin target pub fn must not be scanned: {items:?}"
        );
        assert!(
            !items.contains("fuzz_only_out_of_line"),
            "out-of-line #[cfg(fuzzing)] mod must be skipped: {items:?}"
        );
        assert!(
            !items.contains("fuzz_or_test_entry"),
            "#[cfg(any(fuzzing, test))] must be skipped: {items:?}"
        );
        assert!(!items.contains("Store::plan_costs"));
        assert!(!items.contains("Store::active_budget"));
        assert!(!items.contains("Store::default_retries"));
        assert!(!items.contains("Store::aliased_helper"));
        assert!(!items.contains("Store::intentionally_kept"));
        assert!(!items.contains("test_support_seed"));
        assert!(!items.contains("MetricsExt"));
    }

    #[test]
    fn lexer_handles_nested_comments_raw_strings_lifetimes_and_raw_idents() {
        let src = r####"
// line comment with fake_fn()
/* outer /* nested fake_fn2() */ still comment */
pub fn r#match<'a>(s: &'a str) -> &'static str {
    let _ = r#"raw string with fake_fn3()"#;
    let _ = b"byte string \"escaped\" fake_fn4()";
    let _ = 'x';
    let _ = '\'';
    let _ = b'\n';
    s
}
"####;
        let tokens = lex_rust(src);
        let raw_match = tokens
            .iter()
            .find(|t| t.kind == TokKind::Ident && t.text == "match")
            .expect("expected raw match token");
        assert!(raw_match.is_raw);
        assert!(!raw_match.is_kw("match"));
        assert!(raw_match.is_trackable_ident());
        let idents: Vec<&str> = tokens
            .iter()
            .filter(|t| t.kind == TokKind::Ident)
            .map(|t| t.text)
            .collect();
        assert!(!idents.contains(&"fake_fn"));
        assert!(!idents.contains(&"fake_fn2"));
        assert!(!idents.contains(&"fake_fn3"));
        assert!(!idents.contains(&"fake_fn4"));
        assert!(!idents.contains(&"a"));
        assert!(!idents.contains(&"static"));
    }

    #[test]
    fn unified_diff_parser_handles_removed_double_dash_sql_and_added_double_plus_lines() {
        let diff = "\
diff --git a/crates/orchestrator/src/sql.rs b/crates/orchestrator/src/sql.rs
index 1111111..2222222 100644
--- a/crates/orchestrator/src/sql.rs
+++ b/crates/orchestrator/src/sql.rs
@@ -10,3 +10,3 @@ fn query() {
--- old sql comment
---- markdown divider
-    same_hunk_dead();
+++ added_plus_line
+    let _ = 1;
+    let _ = 2;
@@ -40,2 +39,0 @@ fn cleanup() {
-    later_hunk_dead();
-    let _ = 0;
";
        let removed = parse_unified_diff_removed_lines(diff);
        assert_eq!(
            removed.keys().cloned().collect::<Vec<_>>(),
            vec!["crates/orchestrator/src/sql.rs".to_owned()],
            "deleted `-- ` line must not corrupt current_old_path: {removed:?}"
        );
        let lines = &removed["crates/orchestrator/src/sql.rs"];
        assert_eq!(
            lines,
            &vec![
                (10, "-- old sql comment".to_owned()),
                (11, "--- markdown divider".to_owned()),
                (12, "    same_hunk_dead();".to_owned()),
                (40, "    later_hunk_dead();".to_owned()),
                (41, "    let _ = 0;".to_owned()),
            ]
        );

        // End-to-end git diff check: deleting a raw SQL `-- comment` line AND the last
        // caller of `Store::plan_costs` in a later hunk still catches `Store::plan_costs`.
        let (tmp, _base) = build_workspace_fixture();
        let root = tmp.path();
        let main_src =
            std::fs::read_to_string(root.join("crates/orchestrator/src/main.rs")).unwrap();
        let with_sql =
            format!("const SQL: &str = r#\"\n-- old sql comment\nSELECT 1;\n\"#;\n{main_src}");
        write_file(root, "crates/orchestrator/src/main.rs", &with_sql);
        let base_sql = git_commit(root, "add sql raw string");

        let after_delete = with_sql
            .replace("-- old sql comment\n", "")
            .replace(
                "    let summary: PlanCostSummary = store.plan_costs().await;\n    let _ = orch_core::legacy_core_price(summary.total_cents);\n",
                "    let _ = orch_core::legacy_core_price(0);\n",
            )
            .replace("Ok(summary.total_cents)", "Ok(0)");
        assert_ne!(after_delete, with_sql);
        write_file(root, "crates/orchestrator/src/main.rs", &after_delete);
        let head_sql = git_commit(root, "delete sql comment and plan_costs call");

        let report = scan_dead_dependency_items_git(root, &base_sql, &head_sql).unwrap();
        let items: BTreeSet<String> = report.findings.iter().map(|f| f.item.clone()).collect();
        assert!(
            items.contains("Store::plan_costs"),
            "deleted `-- ` line in earlier hunk must not hide later dead method: {items:?}"
        );
        assert!(
            items.contains("PlanCostSummary"),
            "deleted `-- ` line in earlier hunk must not hide later dead type: {items:?}"
        );
    }

    #[test]
    fn body_cfg_test_handles_comparisons_struct_literals_tail_exprs_and_inline_mods() {
        let (tmp, _base) = build_workspace_fixture();
        let root = tmp.path();

        write_file(
            root,
            "crates/orch-domain/src/cfg_cases.rs",
            r#"pub struct LiveParamType;
pub fn live_after_lt_arg() -> u32 { 1 }
pub fn live_after_assert_lt() -> u32 { 2 }
pub fn live_in_struct_lit() -> u32 { 3 }
pub fn live_in_else_after_tail() -> u32 { 4 }
pub fn live_after_cfg_if_lt() -> u32 { 5 }
pub fn live_after_struct_arm() -> u32 { 6 }
pub fn live_after_or_pat_arm() -> u32 { 7 }
pub fn live_after_if_let_struct() -> u32 { 8 }
pub fn live_in_const_array() -> u32 { 9 }

pub fn test_only_lt_arg() -> u32 { 10 }
pub fn test_only_tail() -> u32 { 11 }
pub fn test_only_if_branch() -> u32 { 12 }
pub fn test_only_else_branch() -> u32 { 13 }
pub fn test_only_struct_arm() -> u32 { 14 }
pub fn test_only_guarded_struct_arm() -> u32 { 15 }
pub fn test_only_or_pat_struct_arm() -> u32 { 16 }
pub fn test_only_if_let_struct() -> u32 { 17 }
pub fn test_only_const_array() -> u32 { 18 }
pub fn test_only_inner_block_attr() -> u32 { 19 }
pub fn inline_test_mod_child_only() -> u32 { 20 }
pub fn inner_attr_test_dep() -> u32 { 21 }
pub fn inner_attr_child_dep() -> u32 { 22 }
pub fn whole_file_test_child_dep() -> u32 { 23 }

pub mod inner_allowed_dead {
    #![allow(dead_code)]
    pub fn intentionally_unused_inner() -> u32 { 99 }
}
"#,
        );
        let lib_src = std::fs::read_to_string(root.join("crates/orch-domain/src/lib.rs")).unwrap();
        write_file(
            root,
            "crates/orch-domain/src/lib.rs",
            &format!("pub mod cfg_cases;\n{lib_src}"),
        );

        write_file(
            root,
            "crates/orchestrator/src/cfg_callers.rs",
            r#"use std::collections::HashMap;
use orch_domain::cfg_cases;

const HOOKS: &[fn() -> u32] = &[
    #[cfg(test)]
    cfg_cases::test_only_const_array,
    cfg_cases::live_in_const_array,
];

struct Cfg {
    flag: bool,
    other: bool,
    live: u32,
}

struct Pat {
    a: u32,
}

fn helper_take(_a: bool, _b: bool, _c: u32) {}

pub fn with_cfg_param(
    #[cfg(test)] _m: HashMap<String, Vec<u32>>,
    _live: cfg_cases::LiveParamType,
) {}

pub fn exercise_body_cfg(a: u32, b: u32, c: u32, d: u32, cond: bool, p: Pat) -> u32 {
    let _ = HOOKS;
    helper_take(
        #[cfg(test)] cfg_cases::test_only_lt_arg() < b,
        c > d,
        cfg_cases::live_after_lt_arg(),
    );
    assert!(#[cfg(test)] a < 10);
    let _ = cfg_cases::live_after_assert_lt();

    let cfg = Cfg {
        #[cfg(test)]
        flag: a < b,
        other: c > d,
        live: cfg_cases::live_in_struct_lit(),
    };
    let _ = (cfg.flag, cfg.other, cfg.live);

    let tail = if cond {
        #[cfg(test)]
        cfg_cases::test_only_tail()
    } else {
        cfg_cases::live_in_else_after_tail()
    };

    #[cfg(test)]
    if a < b {
        let _ = cfg_cases::test_only_if_branch();
    } else {
        let _ = cfg_cases::test_only_else_branch();
    }
    if c > 0 {
        let _ = cfg_cases::live_after_cfg_if_lt();
    }

    #[cfg(test)]
    if let Pat { a: x } = { Pat { a: 1 } } {
        let _ = (x, cfg_cases::test_only_if_let_struct());
    }
    {
        let _ = cfg_cases::live_after_if_let_struct();
    }

    {
        #![cfg(test)]
        let _ = cfg_cases::test_only_inner_block_attr();
    }

    let arm1 = match p {
        #[cfg(test)]
        Pat { a: 1 } => cfg_cases::test_only_struct_arm(),
        #[cfg(test)]
        Pat { a: x } if x > 10 => cfg_cases::test_only_guarded_struct_arm(),
        _ => cfg_cases::live_after_struct_arm(),
    };

    let arm2 = match Pat { a: 3 } {
        #[cfg(test)]
        Pat { a: 1 } | Pat { a: 2 } => {
            cfg_cases::test_only_or_pat_struct_arm()
        }
        | Pat { a: 3 } => cfg_cases::live_after_or_pat_arm(),
        _ => 0,
    };

    tail + arm1 + arm2
}

#[cfg(test)]
mod unit_tests {
    mod helper;
}

mod inner_cfg_mod {
    #![cfg(test)]
    mod helper2;
    pub fn touch() -> u32 {
        orch_domain::cfg_cases::inner_attr_test_dep()
    }
}

mod whole_file_test_parent;
"#,
        );
        // Submodules declared in non-root `src/cfg_callers.rs` resolve under `src/cfg_callers/`.
        write_file(
            root,
            "crates/orchestrator/src/cfg_callers/unit_tests/helper.rs",
            "pub fn touch() -> u32 { orch_domain::cfg_cases::inline_test_mod_child_only() }\n",
        );
        write_file(
            root,
            "crates/orchestrator/src/cfg_callers/inner_cfg_mod/helper2.rs",
            "pub fn touch() -> u32 { orch_domain::cfg_cases::inner_attr_child_dep() }\n",
        );
        write_file(
            root,
            "crates/orchestrator/src/cfg_callers/whole_file_test_parent.rs",
            "#![cfg(test)]\nmod child;\n",
        );
        write_file(
            root,
            "crates/orchestrator/src/cfg_callers/whole_file_test_parent/child.rs",
            "pub fn touch() -> u32 { orch_domain::cfg_cases::whole_file_test_child_dep() }\n",
        );

        let main_src =
            std::fs::read_to_string(root.join("crates/orchestrator/src/main.rs")).unwrap();
        write_file(
            root,
            "crates/orchestrator/src/main.rs",
            &format!("mod cfg_callers;\n{main_src}"),
        );

        let graph = resolve_cargo_workspace(root).unwrap();
        let report = scan_dead_dependency_items_full_sweep(root, &graph).unwrap();
        let items: BTreeSet<String> = report.findings.iter().map(|f| f.item.clone()).collect();

        // Live callers after/beside `#[cfg(test)]` constructs MUST NOT false-positive.
        for live in [
            "LiveParamType",
            "live_after_lt_arg",
            "live_after_assert_lt",
            "live_in_struct_lit",
            "live_in_else_after_tail",
            "live_after_cfg_if_lt",
            "live_after_struct_arm",
            "live_after_or_pat_arm",
            "live_after_if_let_struct",
            "live_in_const_array",
            "intentionally_unused_inner",
        ] {
            assert!(
                !items.contains(live),
                "expected `{live}` to remain live/allowed, got findings: {items:?}"
            );
        }

        // Test-only callers (including guarded/or-pattern struct arms, `if let` struct patterns,
        // inner `#![cfg(test)]` blocks, out-of-line children of inline test modules, and
        // whole-file `#![cfg(test)]` parent modules) MUST NOT keep dead dependency items alive.
        for dead in [
            "test_only_lt_arg",
            "test_only_tail",
            "test_only_if_branch",
            "test_only_else_branch",
            "test_only_struct_arm",
            "test_only_guarded_struct_arm",
            "test_only_or_pat_struct_arm",
            "test_only_if_let_struct",
            "test_only_const_array",
            "test_only_inner_block_attr",
            "inline_test_mod_child_only",
            "inner_attr_test_dep",
            "inner_attr_child_dep",
            "whole_file_test_child_dep",
        ] {
            assert!(
                items.contains(dead),
                "expected `{dead}` to be flagged dead, got findings: {items:?}"
            );
        }
    }

    #[test]
    fn deleting_named_test_file_in_src_does_not_flag_preexisting_unused_dep() {
        let (tmp, _base) = build_workspace_fixture();
        let root = tmp.path();

        write_file(
            root,
            "crates/orch-domain/src/preexisting.rs",
            "pub fn preexisting_unused() -> u32 { 7 }\n",
        );
        let lib_src = std::fs::read_to_string(root.join("crates/orch-domain/src/lib.rs")).unwrap();
        write_file(
            root,
            "crates/orch-domain/src/lib.rs",
            &format!("pub mod preexisting;\n{lib_src}"),
        );
        write_file(
            root,
            "crates/orchestrator/src/legacy_tests.rs",
            "#[test]\nfn t() { let _ = orch_domain::preexisting::preexisting_unused(); }\n",
        );
        let main_src =
            std::fs::read_to_string(root.join("crates/orchestrator/src/main.rs")).unwrap();
        write_file(
            root,
            "crates/orchestrator/src/main.rs",
            &format!("#[cfg(test)]\nmod legacy_tests;\n{main_src}"),
        );
        let base_with_test = git_commit(root, "add legacy_tests.rs");

        std::fs::remove_file(root.join("crates/orchestrator/src/legacy_tests.rs")).unwrap();
        write_file(root, "crates/orchestrator/src/main.rs", &main_src);
        let head_deleted = git_commit(root, "delete legacy_tests.rs");

        let report = scan_dead_dependency_items_git(root, &base_with_test, &head_deleted).unwrap();
        assert!(
            report.findings.is_empty(),
            "deleting a src/*_tests.rs file must not flag preexisting unused dep: {:?}",
            report.findings
        );
    }

    #[test]
    fn format_string_interpolations_keep_live_consts_and_catch_deleted_format_callers() {
        let (tmp, _base) = build_workspace_fixture();
        let root = tmp.path();

        write_file(
            root,
            "crates/orch-domain/src/fmt_consts.rs",
            r#"pub const STORE_MEDIA_PREFIX: &str = "stores/";
pub const FORMATTED_WIDTH_CONST: &str = "ok";
pub const REMOVED_FMT_CONST: &str = "legacy";
pub const REMOVED_WIDTH_CONST: usize = 6;
pub const WIDTH_CONST: usize = 8;
pub const BARE_WIDTH_CONST: usize = 10;
pub const PREC_CONST: usize = 2;
pub const PAD_WIDTH_CONST: usize = 12;
pub const PAD_PREC_CONST: usize = 3;
pub const ZERO_WIDTH_CONST: usize = 4;
pub const UTF8_WIDTH_CONST: usize = 5;
pub const r#type: usize = 7;
pub const ODD_BRACES_LIVE: &str = "odd";
pub const RAW_FMT_CONST: &str = "raw";
pub const ESCAPED_BACKSLASH_LIVE: &str = "bs";
pub const ALIASED_FMT_CONST: &str = "aliased";

pub const ESCAPED_ONLY_CONST: &str = "never";
pub const TEST_ONLY_FMT_CONST: &str = "test";
pub const SELF_REF_CONST: &str = "{SELF_REF_CONST}";
pub const BYTE_STR_DEAD: &str = "b";
pub const RAW_BYTE_DEAD: &str = "br";
pub const C_STR_DEAD: &str = "c";
pub const RAW_C_DEAD: &str = "cr";
pub const cafe: &str = "unicode_escape_collision";
pub const DOC_ONLY_DEAD: &str = "doc";
pub const TEST_MULTILINE_DEAD: &str = "ml";
pub const CASCADING_FMT_CONST: &str = "cascade";

pub fn dead_fn_using_fmt_const() -> String {
    format!("{CASCADING_FMT_CONST}")
}
"#,
        );
        let lib_src = std::fs::read_to_string(root.join("crates/orch-domain/src/lib.rs")).unwrap();
        write_file(
            root,
            "crates/orch-domain/src/lib.rs",
            &format!("pub mod fmt_consts;\n{lib_src}"),
        );
        write_file(
            root,
            "crates/orchestrator/src/fmt_use.rs",
            r##"use orch_domain::fmt_consts::{
    ALIASED_FMT_CONST as LOCAL_FMT, BARE_WIDTH_CONST, ESCAPED_BACKSLASH_LIVE,
    FORMATTED_WIDTH_CONST, ODD_BRACES_LIVE, PAD_PREC_CONST, PAD_WIDTH_CONST, PREC_CONST,
    RAW_FMT_CONST, REMOVED_FMT_CONST, REMOVED_WIDTH_CONST, STORE_MEDIA_PREFIX, UTF8_WIDTH_CONST,
    WIDTH_CONST, ZERO_WIDTH_CONST, r#type,
};

fn take_two(_a: &str, _b: &str) {}

#[doc = "preexisting doc ref {DOC_ONLY_DEAD}"]
pub fn build_query(val: f64, n: usize) -> String {
    let _ = b"{BYTE_STR_DEAD}";
    let _ = br#"{RAW_BYTE_DEAD}"#;
    let _ = c"{C_STR_DEAD}";
    let _ = cr#"{RAW_C_DEAD}"#;
    let _ = "\u{cafe}";
    take_two(
        #[cfg(test)]
        "line1
{TEST_MULTILINE_DEAD}",
        "ok",
    );
    let _ = format!(r#"{RAW_FMT_CONST}"#);
    let _ = format!("\\u{ESCAPED_BACKSLASH_LIVE}");
    let _ = format!("{{{ODD_BRACES_LIVE}}}");
    let _ = format!("{val:WIDTH_CONST$} {:BARE_WIDTH_CONST$} {val:.PREC_CONST$}");
    let _ = format!("{val:0>PAD_WIDTH_CONST$.PAD_PREC_CONST$} {n:0ZERO_WIDTH_CONST$}");
    let _ = format!("{val:🚀>UTF8_WIDTH_CONST$} {n:r#type$} {LOCAL_FMT}");
    let _ = format!("{n:REMOVED_WIDTH_CONST$}");
    let a = format!(
        "prefix={STORE_MEDIA_PREFIX}\n\
         extra={REMOVED_FMT_CONST}\n\
         padded={FORMATTED_WIDTH_CONST:>8}\n\
         literal={{ESCAPED_ONLY_CONST}}"
    );
    a
}

#[cfg(test)]
mod tests {
    use orch_domain::fmt_consts::TEST_ONLY_FMT_CONST;

    #[test]
    fn test_only_fmt() {
        let _ = format!("{TEST_ONLY_FMT_CONST}");
    }
}
"##,
        );
        let main_src =
            std::fs::read_to_string(root.join("crates/orchestrator/src/main.rs")).unwrap();
        write_file(
            root,
            "crates/orchestrator/src/main.rs",
            &format!("mod fmt_use;\n{main_src}"),
        );
        let base_fmt = git_commit(root, "add format string const callers");

        // 1. Full sweep verification.
        let graph = resolve_cargo_workspace(root).unwrap();
        let full = scan_dead_dependency_items_full_sweep(root, &graph).unwrap();
        let full_items: BTreeSet<String> = full.findings.iter().map(|f| f.item.clone()).collect();
        for live in [
            "STORE_MEDIA_PREFIX",
            "FORMATTED_WIDTH_CONST",
            "REMOVED_FMT_CONST",
            "REMOVED_WIDTH_CONST",
            "WIDTH_CONST",
            "BARE_WIDTH_CONST",
            "PREC_CONST",
            "PAD_WIDTH_CONST",
            "PAD_PREC_CONST",
            "ZERO_WIDTH_CONST",
            "UTF8_WIDTH_CONST",
            "type",
            "ODD_BRACES_LIVE",
            "RAW_FMT_CONST",
            "ESCAPED_BACKSLASH_LIVE",
            "ALIASED_FMT_CONST",
        ] {
            assert!(
                !full_items.contains(live),
                "format-interpolated const `{live}` must stay live: {full_items:?}"
            );
        }
        for dead in [
            "ESCAPED_ONLY_CONST",
            "TEST_ONLY_FMT_CONST",
            "SELF_REF_CONST",
            "BYTE_STR_DEAD",
            "RAW_BYTE_DEAD",
            "C_STR_DEAD",
            "RAW_C_DEAD",
            "cafe",
            "DOC_ONLY_DEAD",
            "TEST_MULTILINE_DEAD",
            "dead_fn_using_fmt_const",
            "CASCADING_FMT_CONST",
        ] {
            assert!(
                full_items.contains(dead),
                "non-live item `{dead}` must be flagged dead: {full_items:?}"
            );
        }

        // 2. Diff-scoped check: deleting ONLY the doc line + multi-line `#[cfg(test)]` string
        // line must produce ZERO findings (neither `DOC_ONLY_DEAD` nor `TEST_MULTILINE_DEAD` leaks).
        let orig_fmt_use =
            std::fs::read_to_string(root.join("crates/orchestrator/src/fmt_use.rs")).unwrap();
        let doc_and_test_deleted = orig_fmt_use
            .replace("#[doc = \"preexisting doc ref {DOC_ONLY_DEAD}\"]\n", "")
            .replace("{TEST_MULTILINE_DEAD}\",\n", "\",\n");
        assert_ne!(doc_and_test_deleted, orig_fmt_use);
        write_file(
            root,
            "crates/orchestrator/src/fmt_use.rs",
            &doc_and_test_deleted,
        );
        let head_doc_test = git_commit(root, "delete doc and multiline cfg(test) string lines");

        let clean_diff = scan_dead_dependency_items_git(root, &base_fmt, &head_doc_test).unwrap();
        assert!(
            clean_diff.findings.is_empty(),
            "deleting doc/cfg(test) format placeholders must not flag preexisting dead items: {:?}",
            clean_diff.findings
        );

        // 3. Diff-scoped check: deleting real format callers (`REMOVED_FMT_CONST`,
        // `REMOVED_WIDTH_CONST`, and aliased `LOCAL_FMT`) catches all three.
        let real_deleted = doc_and_test_deleted
            .replace("         extra={REMOVED_FMT_CONST}\\n\\\n", "")
            .replace("    let _ = format!(\"{n:REMOVED_WIDTH_CONST$}\");\n", "")
            .replace(" {LOCAL_FMT}", "");
        write_file(root, "crates/orchestrator/src/fmt_use.rs", &real_deleted);
        let head_removed = git_commit(root, "remove real format const callers");

        let diff_report =
            scan_dead_dependency_items_git(root, &head_doc_test, &head_removed).unwrap();
        let diff_items: BTreeSet<String> = diff_report
            .findings
            .iter()
            .map(|f| f.item.clone())
            .collect();
        for caught in [
            "REMOVED_FMT_CONST",
            "REMOVED_WIDTH_CONST",
            "ALIASED_FMT_CONST",
        ] {
            assert!(
                diff_items.contains(caught),
                "deleting last format-string caller must flag `{caught}`: {diff_items:?}"
            );
        }
        assert!(
            !diff_items.contains("STORE_MEDIA_PREFIX"),
            "still-interpolated STORE_MEDIA_PREFIX must stay live: {diff_items:?}"
        );

        // 4. Fallback path handles middle lines of multi-line format strings with `$` params.
        let fallback = extract_idents_from_removed_lines_fallback(&[(
            42,
            "         mid={MID_LINE:MID_W$.MID_P$}".to_owned(),
        )]);
        assert!(fallback.contains("MID_LINE"), "got: {fallback:?}");
        assert!(fallback.contains("MID_W"), "got: {fallback:?}");
        assert!(fallback.contains("MID_P"), "got: {fallback:?}");

        let pos_zero = extract_format_interpolated_idents_with_lines("{1:0$.PREC_ZERO$}", 1, false);
        assert_eq!(pos_zero, vec![("PREC_ZERO".to_owned(), 1)]);
    }
}
