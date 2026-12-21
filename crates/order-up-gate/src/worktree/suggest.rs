//! Read-only local agent session mining (`order-up-worktree suggest`).
//!
//! Scans local coding agent transcripts (Claude Code, Codex, Antigravity, plus
//! Paseo agent metadata for session-to-cwd attribution), attributes shell
//! commands and environment failures to distinct worktrees of a repository, and
//! emits ranked setup/bootstrap recommendations with redacted evidence.
//!
//! All processing is strictly local and read-only: no files are modified and no
//! network calls are made.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::builder_slot::home_dir;
use crate::history::redacted;

use super::git::discover_repo_lightweight;
use super::proc_inspect::path_is_within;
use super::state::{load_trash_index, normalize_path};

pub const DEFAULT_SUGGEST_DAYS: u32 = 30;
pub const MAX_SUGGEST_DAYS: u32 = 365;
pub const DEFAULT_MIN_WORKTREES: usize = 2;
pub const MAX_MIN_WORKTREES: usize = 100;
pub const DEFAULT_SUGGEST_LIMIT: usize = 20;
pub const MAX_SUGGEST_LIMIT: usize = 100;

const MAX_FILES_PER_PROVIDER: usize = 500;
const MAX_FILE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_PASEO_META_BYTES: u64 = 2 * 1024 * 1024;
const MAX_LINE_BYTES: usize = 2 * 1024 * 1024;
const MAX_WALK_DEPTH: usize = 8;
const MAX_EVIDENCE_ITEMS: usize = 3;
const MAX_SNIPPET_CHARS: usize = 180;
const LINK_WINDOW_COMMANDS: usize = 3;

/// Optional overrides for local transcript directories (defaults to standard
/// locations under `$HOME` when `None`).
#[derive(Debug, Clone, Default)]
pub struct SuggestSources {
    pub claude_dir: Option<PathBuf>,
    pub codex_dir: Option<PathBuf>,
    pub antigravity_dir: Option<PathBuf>,
    pub paseo_dir: Option<PathBuf>,
}

impl SuggestSources {
    /// Discover default transcript locations under `home`.
    pub fn from_home(home: &Path) -> Self {
        Self {
            claude_dir: Some(home.join(".claude").join("projects")),
            codex_dir: Some(home.join(".codex").join("sessions")),
            antigravity_dir: Some(home.join(".gemini").join("antigravity-cli").join("brain")),
            paseo_dir: Some(home.join(".paseo").join("agents")),
        }
    }

    /// Resolve defaults from the current user's home directory.
    pub fn default_from_env() -> Self {
        match home_dir() {
            Ok(home) => Self::from_home(&home),
            Err(_) => Self::default(),
        }
    }

    /// Populate sources from a single root directory containing optional
    /// `claude/`, `codex/`, `antigravity/`, and `paseo/` subdirectories (or
    /// raw `.jsonl` files).
    pub fn from_root_dir(root: &Path) -> Self {
        let claude = root.join("claude");
        let codex = root.join("codex");
        let antigravity = root.join("antigravity");
        let paseo = root.join("paseo");
        Self {
            claude_dir: Some(if claude.is_dir() {
                claude
            } else {
                root.to_path_buf()
            }),
            codex_dir: Some(if codex.is_dir() {
                codex
            } else {
                root.to_path_buf()
            }),
            antigravity_dir: Some(if antigravity.is_dir() {
                antigravity
            } else {
                root.to_path_buf()
            }),
            paseo_dir: Some(if paseo.is_dir() {
                paseo
            } else {
                root.to_path_buf()
            }),
        }
    }
}

/// Options controlling `suggest_worktree_setup`.
#[derive(Debug, Clone)]
pub struct SuggestOptions {
    pub days: u32,
    pub min_worktrees: usize,
    pub limit: usize,
    pub sources: SuggestSources,
}

impl Default for SuggestOptions {
    fn default() -> Self {
        Self {
            days: DEFAULT_SUGGEST_DAYS,
            min_worktrees: DEFAULT_MIN_WORKTREES,
            limit: DEFAULT_SUGGEST_LIMIT,
            sources: SuggestSources::default_from_env(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SuggestConfidence {
    Low,
    Medium,
    High,
}

impl SuggestConfidence {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::High => "high",
            Self::Medium => "medium",
            Self::Low => "low",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SuggestionKind {
    SetupCommand,
    MissingEnvError,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetSurface {
    OrderUpToml,
    AgentsMd,
}

impl TargetSurface {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OrderUpToml => ".order-up.toml",
            Self::AgentsMd => "AGENTS.md",
        }
    }
}

/// One ranked setup/friction recommendation backed by local transcript evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeSuggestion {
    pub id: String,
    pub kind: SuggestionKind,
    pub confidence: SuggestConfidence,
    pub title: String,
    pub canonical_command: Option<String>,
    pub error_signature: Option<String>,
    pub worktree_count: usize,
    pub session_count: usize,
    pub occurrence_count: usize,
    pub worktrees: Vec<String>,
    pub providers: Vec<String>,
    pub preceding_errors: Vec<String>,
    pub recovery_commands: Vec<String>,
    pub target_surface: TargetSurface,
    pub proposed_snippet: String,
}

/// Aggregate result returned by `suggest_worktree_setup`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SuggestReport {
    pub repo_root: PathBuf,
    pub days: u32,
    pub min_worktrees: usize,
    pub sessions_scanned: usize,
    pub sessions_matched: usize,
    pub distinct_worktrees_seen: usize,
    pub files_skipped: usize,
    pub suggestions: Vec<WorktreeSuggestion>,
}

#[derive(Debug, Clone)]
struct RepoScope {
    main_worktree: PathBuf,
    known_worktrees: Vec<(PathBuf, String)>,
    worktree_roots: Vec<PathBuf>,
}

impl RepoScope {
    fn discover(repo_hint: &Path) -> Result<Self> {
        let (repo, raw_worktrees) = discover_repo_lightweight(repo_hint)?;
        let trashed = load_trash_index(&repo.git_common_dir).unwrap_or_default();

        let main_name = dir_basename(&repo.main_worktree);
        let mut known_map: BTreeMap<PathBuf, String> = BTreeMap::new();
        let mut wt_roots: BTreeSet<PathBuf> = BTreeSet::new();

        known_map.insert(repo.main_worktree.clone(), main_name);
        if let Some(parent) = repo.main_worktree.parent() {
            wt_roots.insert(parent.join(".worktrees"));
        }

        for wt in &raw_worktrees {
            let norm = normalize_path(&wt.path);
            let name = dir_basename(&norm);
            known_map.insert(norm.clone(), name);
            if !wt.is_main
                && let Some(parent) = norm.parent()
                && parent
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n == ".worktrees" || n.ends_with(".worktrees"))
            {
                wt_roots.insert(parent.to_path_buf());
            }
        }

        for entry in &trashed {
            let norm = normalize_path(&entry.original_path);
            known_map.insert(norm.clone(), entry.worktree_name.clone());
            if let Some(parent) = norm.parent()
                && parent
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n == ".worktrees" || n.ends_with(".worktrees"))
            {
                wt_roots.insert(parent.to_path_buf());
            }
        }

        // Longest paths first so nested worktrees match before their parent.
        let mut known_worktrees: Vec<(PathBuf, String)> = known_map.into_iter().collect();
        known_worktrees.sort_by_key(|(p, _)| std::cmp::Reverse(p.as_os_str().len()));

        let mut worktree_roots: Vec<PathBuf> = wt_roots.into_iter().collect();
        worktree_roots.sort_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));

        Ok(Self {
            main_worktree: repo.main_worktree,
            known_worktrees,
            worktree_roots,
        })
    }

    /// Match a path against this repository's main checkout, known/trashed
    /// worktrees, or sibling `<repo_parent>/.worktrees/<name>` directories.
    /// Returns `(worktree_root_path, worktree_label)`.
    fn match_path(&self, candidate: &Path) -> Option<(PathBuf, String)> {
        if !candidate.is_absolute() {
            return None;
        }
        // Check `.worktrees/<name>` roots first so a worktree inside a project
        // parent always gets its own worktree label.
        for wt_root in &self.worktree_roots {
            if let Ok(rel) = candidate.strip_prefix(wt_root)
                && let Some(first) = rel.components().next()
                && let std::path::Component::Normal(os_name) = first
                && let Some(name) = os_name.to_str()
                && !name.is_empty()
                && !name.starts_with('.')
            {
                return Some((wt_root.join(name), name.to_owned()));
            }
        }

        for (wt_path, label) in &self.known_worktrees {
            if path_is_within(candidate, wt_path) {
                return Some((wt_path.clone(), label.clone()));
            }
        }
        None
    }

    /// Scan arbitrary text (e.g., an Antigravity command or tool arg) for an
    /// absolute path belonging to this repository family.
    fn infer_from_text(&self, text: &str) -> Option<(PathBuf, String)> {
        for raw_token in text.split(|c: char| {
            c.is_whitespace() || matches!(c, '\'' | '"' | ';' | '&' | '|' | '(' | ')' | '=' | ',')
        }) {
            if !raw_token.starts_with('/') {
                continue;
            }
            let trimmed = raw_token.trim_end_matches(['/', ':', '.', ')']);
            if let Some(found) = self.match_path(Path::new(trimmed)) {
                return Some(found);
            }
        }
        None
    }

    /// Replace repository/worktree-specific absolute paths in a command or
    /// error with `<worktree>` so identical work across worktrees clusters.
    fn normalize_paths(&self, text: &str, active_wt_root: Option<&Path>) -> String {
        let mut out = text.to_owned();
        if let Some(wt_root) = active_wt_root {
            let root_s = wt_root.to_string_lossy();
            if !root_s.is_empty() {
                out = out.replace(root_s.as_ref(), "<worktree>");
            }
        }
        let main_s = self.main_worktree.to_string_lossy();
        if !main_s.is_empty() {
            out = out.replace(main_s.as_ref(), "<worktree>");
        }
        for wt_root in &self.worktree_roots {
            let prefix = format!("{}/", wt_root.to_string_lossy().trim_end_matches('/'));
            while let Some(idx) = out.find(&prefix) {
                let after = &out[idx + prefix.len()..];
                let name_len = after
                    .find(|c: char| {
                        c == '/'
                            || c.is_whitespace()
                            || matches!(c, '\'' | '"' | ';' | '&' | '|' | ')')
                    })
                    .unwrap_or(after.len());
                if name_len == 0 {
                    break;
                }
                let end = idx + prefix.len() + name_len;
                out.replace_range(idx..end, "<worktree>");
            }
        }
        nix_store_hash_re()
            .replace_all(&out, "/nix/store/<hash>-")
            .into_owned()
    }
}

fn nix_store_hash_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"/nix/store/[a-z0-9]{32}-").expect("valid nix_store_hash regex"))
}

#[derive(Debug, Clone)]
struct CommandEvent {
    cwd: Option<PathBuf>,
    command: String,
    failed: bool,
    output: String,
}

#[derive(Debug, Clone)]
struct ParsedSession {
    session_id: String,
    provider: &'static str,
    default_cwd: Option<PathBuf>,
    events: Vec<CommandEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ErrorSignature {
    key: String,
    label: String,
    snippet: String,
    target_surface: TargetSurface,
}

const MAX_FAILED_OUTPUT_BYTES: usize = 16 * 1024;

fn truncate_utf8_str(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn truncate_utf8_string(mut s: String, max_bytes: usize) -> String {
    if s.len() > max_bytes {
        let end = truncate_utf8_str(&s, max_bytes).len();
        s.truncate(end);
        s.shrink_to_fit();
    }
    s
}

#[derive(Debug, Default)]
struct CommandCluster {
    canonical_command: String,
    category: &'static str,
    worktrees: BTreeSet<String>,
    sessions: BTreeSet<String>,
    providers: BTreeSet<&'static str>,
    occurrences: usize,
    preceding_errors: BTreeMap<String, usize>,
}

#[derive(Debug, Default)]
struct ErrorCluster {
    signature: String,
    label: String,
    target_surface: Option<TargetSurface>,
    worktrees: BTreeSet<String>,
    sessions: BTreeSet<String>,
    providers: BTreeSet<&'static str>,
    occurrences: usize,
    recovery_commands: BTreeMap<String, usize>,
}

fn dir_basename(path: &Path) -> String {
    path.file_name()
        .and_then(|n| n.to_str())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| path.to_string_lossy().into_owned())
}

/// Mine local agent session transcripts for repeated setup commands and
/// environment failures across worktrees of the repository at `repo_hint`.
pub fn suggest_worktree_setup(repo_hint: &Path, opts: &SuggestOptions) -> Result<SuggestReport> {
    if opts.days == 0 || opts.days > MAX_SUGGEST_DAYS {
        bail!("--days must be between 1 and {MAX_SUGGEST_DAYS}");
    }
    if opts.min_worktrees == 0 || opts.min_worktrees > MAX_MIN_WORKTREES {
        bail!("--min-worktrees must be between 1 and {MAX_MIN_WORKTREES}");
    }
    if opts.limit == 0 || opts.limit > MAX_SUGGEST_LIMIT {
        bail!("--limit must be between 1 and {MAX_SUGGEST_LIMIT}");
    }

    let scope = RepoScope::discover(repo_hint)?;
    let cutoff = SystemTime::now()
        .checked_sub(Duration::from_secs(u64::from(opts.days) * 24 * 3600))
        .unwrap_or(SystemTime::UNIX_EPOCH);

    let paseo_index = load_paseo_session_index(opts.sources.paseo_dir.as_deref());

    let mut sessions_scanned = 0usize;
    let mut sessions_matched = 0usize;
    let mut files_skipped = 0usize;
    let mut seen_worktrees: BTreeSet<String> = BTreeSet::new();
    let mut cmd_clusters: BTreeMap<String, CommandCluster> = BTreeMap::new();
    let mut err_clusters: BTreeMap<String, ErrorCluster> = BTreeMap::new();
    let mut seen_file_paths: BTreeSet<PathBuf> = BTreeSet::new();

    let mut process_session = |session: ParsedSession| {
        sessions_scanned += 1;
        let matched = mine_session(
            &scope,
            &session,
            &mut seen_worktrees,
            &mut cmd_clusters,
            &mut err_clusters,
        );
        if matched {
            sessions_matched += 1;
        }
    };

    // 1. Claude Code sessions
    if let Some(dir) = opts.sources.claude_dir.as_deref() {
        let (files, skipped) = collect_recent_files(dir, cutoff, |p| {
            p.extension().and_then(|e| e.to_str()) == Some("jsonl")
                && p.file_name().and_then(|n| n.to_str()) != Some("transcript.jsonl")
                && p.file_name().and_then(|n| n.to_str()) != Some("transcript_full.jsonl")
        });
        files_skipped += skipped;
        for file in files {
            if !seen_file_paths.insert(file.clone()) {
                continue;
            }
            match parse_claude_session(&file, &paseo_index) {
                Ok(Some(sess)) => process_session(sess),
                Ok(None) => {}
                Err(_) => files_skipped += 1,
            }
        }
    }

    // 2. Codex sessions
    if let Some(dir) = opts.sources.codex_dir.as_deref() {
        let (files, skipped) = collect_recent_files(dir, cutoff, |p| {
            p.extension().and_then(|e| e.to_str()) == Some("jsonl")
                && p.file_name().and_then(|n| n.to_str()) != Some("transcript.jsonl")
                && p.file_name().and_then(|n| n.to_str()) != Some("transcript_full.jsonl")
        });
        files_skipped += skipped;
        for file in files {
            if !seen_file_paths.insert(file.clone()) {
                continue;
            }
            match parse_codex_session(&file, &paseo_index) {
                Ok(Some(sess)) => process_session(sess),
                Ok(None) => {}
                Err(_) => files_skipped += 1,
            }
        }
    }

    // 3. Antigravity transcripts
    if let Some(dir) = opts.sources.antigravity_dir.as_deref() {
        let (files, skipped) = collect_recent_files(dir, cutoff, |p| {
            p.file_name().and_then(|n| n.to_str()) == Some("transcript.jsonl")
        });
        files_skipped += skipped;
        for file in files {
            if !seen_file_paths.insert(file.clone()) {
                continue;
            }
            match parse_antigravity_session(&file, &paseo_index, &scope) {
                Ok(Some(sess)) => process_session(sess),
                Ok(None) => {}
                Err(_) => files_skipped += 1,
            }
        }
    }

    let mut suggestions = build_suggestions(&cmd_clusters, &err_clusters, opts.min_worktrees);
    suggestions.sort_by(|a, b| {
        b.confidence
            .cmp(&a.confidence)
            .then_with(|| b.worktree_count.cmp(&a.worktree_count))
            .then_with(|| b.occurrence_count.cmp(&a.occurrence_count))
            .then_with(|| a.id.cmp(&b.id))
    });
    suggestions.truncate(opts.limit);

    Ok(SuggestReport {
        repo_root: scope.main_worktree,
        days: opts.days,
        min_worktrees: opts.min_worktrees,
        sessions_scanned,
        sessions_matched,
        distinct_worktrees_seen: seen_worktrees.len(),
        files_skipped,
        suggestions,
    })
}

fn load_paseo_session_index(paseo_dir: Option<&Path>) -> HashMap<String, PathBuf> {
    let mut index = HashMap::new();
    let Some(dir) = paseo_dir else {
        return index;
    };
    if !dir.is_dir() {
        return index;
    }
    let (files, _) = collect_recent_files(dir, SystemTime::UNIX_EPOCH, |p| {
        p.extension().and_then(|e| e.to_str()) == Some("json")
    });
    for path in files {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.len() > MAX_PASEO_META_BYTES {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let Some(cwd_str) = val.get("cwd").and_then(Value::as_str) else {
            continue;
        };
        if cwd_str.is_empty() {
            continue;
        }
        let cwd = PathBuf::from(cwd_str);
        if let Some(id) = val.get("id").and_then(Value::as_str)
            && !id.is_empty()
        {
            index.insert(id.to_owned(), cwd.clone());
        }
        if let Some(sess_id) = val
            .get("persistence")
            .and_then(|p| p.get("sessionId"))
            .and_then(Value::as_str)
            && !sess_id.is_empty()
        {
            index.insert(sess_id.to_owned(), cwd);
        }
    }
    index
}

fn collect_recent_files<F>(root: &Path, cutoff: SystemTime, predicate: F) -> (Vec<PathBuf>, usize)
where
    F: Fn(&Path) -> bool,
{
    if !root.is_dir() {
        return (Vec::new(), 0);
    }
    let mut candidates: Vec<(SystemTime, PathBuf)> = Vec::new();
    let mut skipped = 0usize;
    let mut stack: Vec<(PathBuf, usize)> = vec![(root.to_path_buf(), 0)];

    while let Some((dir, depth)) = stack.pop() {
        if depth > MAX_WALK_DEPTH {
            continue;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.file_type().is_dir() {
                stack.push((path, depth + 1));
                continue;
            }
            if !meta.file_type().is_file() || !predicate(&path) {
                continue;
            }
            let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            if modified < cutoff {
                continue;
            }
            if meta.len() > MAX_FILE_BYTES {
                skipped += 1;
                continue;
            }
            candidates.push((modified, path));
        }
    }

    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    if candidates.len() > MAX_FILES_PER_PROVIDER {
        skipped += candidates.len() - MAX_FILES_PER_PROVIDER;
        candidates.truncate(MAX_FILES_PER_PROVIDER);
    }
    (candidates.into_iter().map(|(_, p)| p).collect(), skipped)
}

enum LineRead {
    Eof,
    Line,
    Oversized,
}

fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<LineRead> {
    buf.clear();
    let mut total = 0usize;
    let mut oversized = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if total == 0 {
                return Ok(LineRead::Eof);
            }
            return Ok(if oversized {
                LineRead::Oversized
            } else {
                LineRead::Line
            });
        }
        let (consume, found_nl) = match available.iter().position(|&b| b == b'\n') {
            Some(pos) => (pos + 1, true),
            None => (available.len(), false),
        };
        if !oversized {
            if total + consume > max_bytes {
                oversized = true;
                buf.clear();
            } else {
                buf.extend_from_slice(&available[..consume]);
            }
        }
        total = total.saturating_add(consume);
        reader.consume(consume);
        if found_nl {
            return Ok(if oversized {
                LineRead::Oversized
            } else {
                LineRead::Line
            });
        }
    }
}

fn parse_claude_session(
    path: &Path,
    paseo_index: &HashMap<String, PathBuf>,
) -> Result<Option<ParsedSession>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut line_buf = Vec::new();

    let stem_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("claude")
        .to_owned();
    let mut session_id = stem_id.clone();
    let mut default_cwd = paseo_index.get(&stem_id).cloned();
    let mut is_claude_format = false;

    let mut events: Vec<CommandEvent> = Vec::new();
    let mut pending_by_id: HashMap<String, usize> = HashMap::new();

    loop {
        match read_bounded_line(&mut reader, &mut line_buf, MAX_LINE_BYTES)? {
            LineRead::Eof => break,
            LineRead::Oversized => continue,
            LineRead::Line => {}
        }
        let Ok(obj) = serde_json::from_slice::<Value>(&line_buf) else {
            continue;
        };
        let Some(entry_type) = obj.get("type").and_then(Value::as_str) else {
            continue;
        };
        if matches!(
            entry_type,
            "session_meta" | "response_item" | "turn_context" | "PLANNER_RESPONSE" | "USER_INPUT"
        ) {
            return Ok(None);
        }
        if matches!(
            entry_type,
            "user" | "assistant" | "queue-operation" | "file-history-snapshot"
        ) {
            is_claude_format = true;
        }
        if let Some(sid) = obj.get("sessionId").and_then(Value::as_str)
            && !sid.is_empty()
        {
            session_id = sid.to_owned();
            if default_cwd.is_none() {
                default_cwd = paseo_index.get(sid).cloned();
            }
        }
        let line_cwd = obj
            .get("cwd")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        if default_cwd.is_none() {
            default_cwd = line_cwd.clone();
        }

        let Some(blocks) = obj
            .get("message")
            .and_then(|m| m.get("content"))
            .and_then(Value::as_array)
        else {
            continue;
        };

        for block in blocks {
            let Some(btype) = block.get("type").and_then(Value::as_str) else {
                continue;
            };
            if btype == "tool_use" {
                let name = block.get("name").and_then(Value::as_str).unwrap_or("");
                if !matches!(name, "Bash" | "bash" | "shell") {
                    continue;
                }
                let Some(cmd) = block
                    .get("input")
                    .and_then(|i| i.get("command").or_else(|| i.get("cmd")))
                    .and_then(Value::as_str)
                else {
                    continue;
                };
                let idx = events.len();
                events.push(CommandEvent {
                    cwd: line_cwd.clone().or_else(|| default_cwd.clone()),
                    command: cmd.to_owned(),
                    failed: false,
                    output: String::new(),
                });
                if let Some(id) = block.get("id").and_then(Value::as_str) {
                    pending_by_id.insert(id.to_owned(), idx);
                }
            } else if btype == "tool_result"
                && let Some(tool_id) = block.get("tool_use_id").and_then(Value::as_str)
                && let Some(&idx) = pending_by_id.get(tool_id)
            {
                let content = extract_text_content(block.get("content"));
                let is_err = block
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                    || output_indicates_failure(&content);
                if let Some(ev) = events.get_mut(idx) {
                    ev.failed = is_err;
                    ev.output = if is_err {
                        truncate_utf8_string(content, MAX_FAILED_OUTPUT_BYTES)
                    } else {
                        String::new()
                    };
                }
            }
        }
    }

    if !is_claude_format || events.is_empty() {
        return Ok(None);
    }
    Ok(Some(ParsedSession {
        session_id,
        provider: "claude",
        default_cwd,
        events,
    }))
}

fn parse_codex_session(
    path: &Path,
    paseo_index: &HashMap<String, PathBuf>,
) -> Result<Option<ParsedSession>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut line_buf = Vec::new();

    let stem_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("codex")
        .to_owned();
    let mut session_id = stem_id.clone();
    let mut current_cwd = paseo_index.get(&stem_id).cloned();
    let mut default_cwd = current_cwd.clone();
    let mut is_codex_format = false;

    let mut events: Vec<CommandEvent> = Vec::new();
    let mut pending_by_call_id: HashMap<String, usize> = HashMap::new();

    loop {
        match read_bounded_line(&mut reader, &mut line_buf, MAX_LINE_BYTES)? {
            LineRead::Eof => break,
            LineRead::Oversized => continue,
            LineRead::Line => {}
        }
        let Ok(obj) = serde_json::from_slice::<Value>(&line_buf) else {
            continue;
        };
        let Some(entry_type) = obj.get("type").and_then(Value::as_str) else {
            continue;
        };
        if matches!(
            entry_type,
            "user" | "assistant" | "PLANNER_RESPONSE" | "USER_INPUT"
        ) {
            return Ok(None);
        }
        let payload = obj.get("payload");
        match entry_type {
            "session_meta" => {
                is_codex_format = true;
                if let Some(pl) = payload {
                    if let Some(id) = pl.get("id").and_then(Value::as_str)
                        && !id.is_empty()
                    {
                        session_id = id.to_owned();
                        if current_cwd.is_none() {
                            current_cwd = paseo_index.get(id).cloned();
                        }
                    }
                    if let Some(cwd) = pl.get("cwd").and_then(Value::as_str)
                        && !cwd.is_empty()
                    {
                        current_cwd = Some(PathBuf::from(cwd));
                        if default_cwd.is_none() {
                            default_cwd = current_cwd.clone();
                        }
                    }
                }
            }
            "turn_context" => {
                is_codex_format = true;
                if let Some(cwd) = payload
                    .and_then(|p| p.get("cwd"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    current_cwd = Some(PathBuf::from(cwd));
                    if default_cwd.is_none() {
                        default_cwd = current_cwd.clone();
                    }
                }
            }
            "response_item" => {
                is_codex_format = true;
                let Some(pl) = payload else { continue };
                let Some(pt) = pl.get("type").and_then(Value::as_str) else {
                    continue;
                };
                match pt {
                    "custom_tool_call" => {
                        let name = pl.get("name").and_then(Value::as_str).unwrap_or("");
                        if !matches!(
                            name,
                            "exec" | "shell" | "bash" | "exec_command" | "shell_command"
                        ) {
                            continue;
                        }
                        let extracted = extract_codex_commands_from_input(pl.get("input"));
                        for (cmd, workdir) in extracted {
                            let idx = events.len();
                            events.push(CommandEvent {
                                cwd: workdir.or_else(|| current_cwd.clone()),
                                command: cmd,
                                failed: false,
                                output: String::new(),
                            });
                            if let Some(cid) = pl.get("call_id").and_then(Value::as_str) {
                                pending_by_call_id.insert(cid.to_owned(), idx);
                            }
                        }
                    }
                    "function_call" => {
                        let name = pl.get("name").and_then(Value::as_str).unwrap_or("");
                        if !matches!(
                            name,
                            "exec_command" | "shell_command" | "shell" | "exec" | "bash"
                        ) {
                            continue;
                        }
                        for (cmd, workdir) in extract_codex_commands_from_input(pl.get("arguments"))
                        {
                            let idx = events.len();
                            events.push(CommandEvent {
                                cwd: workdir.or_else(|| current_cwd.clone()),
                                command: cmd,
                                failed: false,
                                output: String::new(),
                            });
                            if let Some(cid) = pl.get("call_id").and_then(Value::as_str) {
                                pending_by_call_id.insert(cid.to_owned(), idx);
                            }
                        }
                    }
                    "local_shell_call" => {
                        let action = pl.get("action");
                        let cmd = action
                            .and_then(|a| a.get("command"))
                            .and_then(Value::as_array)
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(Value::as_str)
                                    .collect::<Vec<_>>()
                                    .join(" ")
                            })
                            .filter(|s| !s.is_empty());
                        if let Some(cmd) = cmd {
                            let workdir = action
                                .and_then(|a| a.get("working_directory"))
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(PathBuf::from);
                            let idx = events.len();
                            events.push(CommandEvent {
                                cwd: workdir.or_else(|| current_cwd.clone()),
                                command: cmd,
                                failed: false,
                                output: String::new(),
                            });
                            if let Some(cid) = pl.get("call_id").and_then(Value::as_str) {
                                pending_by_call_id.insert(cid.to_owned(), idx);
                            }
                        }
                    }
                    "custom_tool_call_output"
                    | "function_call_output"
                    | "local_shell_call_output" => {
                        if let Some(cid) = pl.get("call_id").and_then(Value::as_str)
                            && let Some(&idx) = pending_by_call_id.get(cid)
                        {
                            let output = extract_text_content(pl.get("output"));
                            let failed = output_indicates_failure(&output);
                            if let Some(ev) = events.get_mut(idx) {
                                ev.failed = failed;
                                ev.output = if failed {
                                    truncate_utf8_string(output, MAX_FAILED_OUTPUT_BYTES)
                                } else {
                                    String::new()
                                };
                            }
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    if !is_codex_format || events.is_empty() {
        return Ok(None);
    }
    Ok(Some(ParsedSession {
        session_id,
        provider: "codex",
        default_cwd,
        events,
    }))
}

fn extract_codex_commands_from_input(raw: Option<&Value>) -> Vec<(String, Option<PathBuf>)> {
    let Some(val) = raw else {
        return Vec::new();
    };
    if let Some(s) = val.as_str() {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Vec::new();
        }
        if trimmed.starts_with('{')
            && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
        {
            return extract_codex_command_from_obj(&parsed)
                .into_iter()
                .collect();
        }
        if trimmed.contains("exec_command(") {
            return extract_codex_js_exec_commands(trimmed);
        }
        return vec![(trimmed.to_owned(), None)];
    }
    extract_codex_command_from_obj(val).into_iter().collect()
}

/// Extract shell command strings from Codex JS batch-exec payloads such as
/// `exec_command({ cmd: "npm ci", workdir: "/repo" })` or backtick template literals.
fn extract_codex_js_exec_commands(js: &str) -> Vec<(String, Option<PathBuf>)> {
    let mut out = Vec::new();
    let mut search = js;
    while let Some(pos) = search.find("exec_command(") {
        let after_call = &search[pos + "exec_command(".len()..];
        let call_end = find_js_call_end(after_call, 4096);
        let window = &after_call[..call_end];
        let cmd_found = extract_js_string_prop(window, &["cmd", "command"]);
        let workdir_found = extract_js_string_prop(window, &["workdir", "cwd"])
            .filter(|wd| wd.starts_with('/'))
            .map(PathBuf::from);
        if let Some(cmd) = cmd_found {
            out.push((cmd, workdir_found));
        }
        let advance = call_end.max(1).min(after_call.len());
        search = &after_call[advance..];
    }
    out
}

fn find_js_call_end(s: &str, max_bytes: usize) -> usize {
    let mut depth = 1usize;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    let mut last_idx = 0usize;
    for (idx, ch) in s.char_indices() {
        if idx >= max_bytes {
            return last_idx;
        }
        last_idx = idx + ch.len_utf8();
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '"' | '\'' | '`' => quote = Some(ch),
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return idx;
                }
            }
            _ => {}
        }
    }
    last_idx
}

fn extract_js_string_prop(src: &str, keys: &[&str]) -> Option<String> {
    for key in keys {
        for needle in [
            format!("{key}:"),
            format!("\"{key}\":"),
            format!("'{key}':"),
        ] {
            let mut rest = src;
            while let Some(idx) = rest.find(&needle) {
                // Ensure the match isn't part of a longer identifier (e.g. `mycmd:`).
                let boundary_ok = idx == 0
                    || !rest[..idx]
                        .chars()
                        .next_back()
                        .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
                let after = rest[idx + needle.len()..].trim_start();
                if boundary_ok && let Some(parsed) = parse_js_quoted_string(after) {
                    return Some(parsed);
                }
                rest = &rest[idx + needle.len()..];
            }
        }
    }
    None
}

fn parse_js_quoted_string(s: &str) -> Option<String> {
    let mut chars = s.chars();
    let quote = chars.next()?;
    if !matches!(quote, '"' | '\'' | '`') {
        return None;
    }
    let mut out = String::new();
    let mut escaped = false;
    for ch in chars {
        if escaped {
            match ch {
                'n' => out.push('\n'),
                't' => out.push('\t'),
                'r' => out.push('\r'),
                other => out.push(other),
            }
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == quote {
            return if out.trim().is_empty() {
                None
            } else {
                Some(out)
            };
        }
        out.push(ch);
    }
    None
}

fn extract_codex_command_from_obj(obj: &Value) -> Option<(String, Option<PathBuf>)> {
    let cmd_val = obj.get("cmd").or_else(|| obj.get("command"))?;
    let cmd = if let Some(s) = cmd_val.as_str() {
        s.to_owned()
    } else if let Some(arr) = cmd_val.as_array() {
        arr.iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" ")
    } else {
        return None;
    };
    if cmd.trim().is_empty() {
        return None;
    }
    let workdir = obj
        .get("workdir")
        .or_else(|| obj.get("cwd"))
        .or_else(|| obj.get("working_directory"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    Some((cmd, workdir))
}

fn parse_antigravity_session(
    path: &Path,
    paseo_index: &HashMap<String, PathBuf>,
    scope: &RepoScope,
) -> Result<Option<ParsedSession>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut line_buf = Vec::new();

    // Antigravity path: `<brain>/<conversation-id>/.system_generated/logs/transcript.jsonl`
    let conversation_id = path
        .parent()
        .and_then(Path::parent)
        .and_then(Path::parent)
        .and_then(Path::file_name)
        .and_then(|n| n.to_str())
        .unwrap_or("antigravity")
        .to_owned();

    let mut default_cwd = paseo_index.get(&conversation_id).cloned();
    let mut is_ag_format = false;
    let mut events: Vec<CommandEvent> = Vec::new();
    let mut pending_queue: VecDeque<usize> = VecDeque::new();

    loop {
        match read_bounded_line(&mut reader, &mut line_buf, MAX_LINE_BYTES)? {
            LineRead::Eof => break,
            LineRead::Oversized => continue,
            LineRead::Line => {}
        }
        let Ok(obj) = serde_json::from_slice::<Value>(&line_buf) else {
            continue;
        };
        let Some(step_type) = obj.get("type").and_then(Value::as_str) else {
            continue;
        };
        match step_type {
            "PLANNER_RESPONSE" => {
                is_ag_format = true;
                pending_queue.clear();
                let Some(calls) = obj.get("tool_calls").and_then(Value::as_array) else {
                    continue;
                };
                for call in calls {
                    let name = call.get("name").and_then(Value::as_str).unwrap_or("");
                    let args = call.get("args");
                    if default_cwd.is_none()
                        && let Some(p_str) = args
                            .and_then(|a| a.get("Path").or_else(|| a.get("Cwd")))
                            .and_then(Value::as_str)
                        && let Some((wt_root, _)) = scope.match_path(Path::new(p_str))
                    {
                        default_cwd = Some(wt_root);
                    }
                    if name == "run_command"
                        && let Some(cmd) = args
                            .and_then(|a| a.get("CommandLine"))
                            .and_then(Value::as_str)
                    {
                        let inferred = scope.infer_from_text(cmd).map(|(p, _)| p);
                        if default_cwd.is_none() {
                            default_cwd = inferred.clone();
                        }
                        let idx = events.len();
                        events.push(CommandEvent {
                            cwd: inferred.or_else(|| default_cwd.clone()),
                            command: cmd.to_owned(),
                            failed: false,
                            output: String::new(),
                        });
                        pending_queue.push_back(idx);
                    }
                }
            }
            "GENERIC" | "ERROR_MESSAGE" if !pending_queue.is_empty() => {
                let content = obj
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let status = obj.get("status").and_then(Value::as_str).unwrap_or("");
                if (content.contains("Command exited with code")
                    || content.contains("Command output:")
                    || status == "ERROR"
                    || step_type == "ERROR_MESSAGE")
                    && let Some(idx) = pending_queue.pop_front()
                    && let Some(ev) = events.get_mut(idx)
                {
                    let failed = status == "ERROR"
                        || step_type == "ERROR_MESSAGE"
                        || output_indicates_failure(content);
                    ev.failed = failed;
                    ev.output = if failed {
                        truncate_utf8_str(content, MAX_FAILED_OUTPUT_BYTES).to_owned()
                    } else {
                        String::new()
                    };
                }
            }
            "USER_INPUT" => {
                is_ag_format = true;
            }
            _ => {}
        }
    }

    if !is_ag_format || events.is_empty() {
        return Ok(None);
    }
    Ok(Some(ParsedSession {
        session_id: conversation_id,
        provider: "antigravity",
        default_cwd,
        events,
    }))
}

fn extract_text_content(val: Option<&Value>) -> String {
    let Some(v) = val else {
        return String::new();
    };
    if let Some(s) = v.as_str() {
        return s.to_owned();
    }
    if let Some(arr) = v.as_array() {
        let mut out = String::new();
        for item in arr {
            if let Some(t) = item.get("text").and_then(Value::as_str) {
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(t);
            }
        }
        return out;
    }
    String::new()
}

fn exit_code_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)(?:Command|Process)\s+exited\s+with\s+code\s+(\d+)|Exit\s+code:\s*(\d+)")
            .expect("valid exit_code regex")
    })
}

fn output_indicates_failure(output: &str) -> bool {
    for cap in exit_code_re().captures_iter(output) {
        let raw = cap.get(1).or_else(|| cap.get(2)).map(|m| m.as_str());
        if let Some(code_str) = raw
            && let Ok(code) = code_str.parse::<i32>()
        {
            return code != 0;
        }
    }
    false
}

fn mine_session(
    scope: &RepoScope,
    session: &ParsedSession,
    seen_worktrees: &mut BTreeSet<String>,
    cmd_clusters: &mut BTreeMap<String, CommandCluster>,
    err_clusters: &mut BTreeMap<String, ErrorCluster>,
) -> bool {
    let mut matched_any = false;
    // Per-worktree recent failing error signatures: (cmd_index, signature_key, snippet)
    let mut recent_errors: HashMap<String, VecDeque<(usize, String, String)>> = HashMap::new();
    // Global monotonic index per worktree inside this session.
    let mut wt_step: HashMap<String, usize> = HashMap::new();

    for ev in &session.events {
        let resolved = resolve_event_worktree(scope, ev, session.default_cwd.as_deref());
        let Some((wt_root, wt_name)) = resolved else {
            continue;
        };
        matched_any = true;
        seen_worktrees.insert(wt_name.clone());

        let step = {
            let entry = wt_step.entry(wt_name.clone()).or_insert(0);
            *entry += 1;
            *entry
        };

        // Prune stale errors outside the recovery link window.
        if let Some(q) = recent_errors.get_mut(&wt_name) {
            while let Some((err_step, _, _)) = q.front() {
                if step.saturating_sub(*err_step) > LINK_WINDOW_COMMANDS {
                    q.pop_front();
                } else {
                    break;
                }
            }
        }

        // Extract setup/bootstrap commands from the shell invocation.
        let mut found_setup_cmds: Vec<(String, &'static str)> = Vec::new();
        for seg in split_shell_segments(&ev.command) {
            if let Some((canonical, category)) = classify_setup_segment(seg, scope, &wt_root) {
                found_setup_cmds.push((canonical, category));
            }
        }

        // Record setup commands (and link any recent preceding errors in the same worktree).
        for (canonical, category) in &found_setup_cmds {
            let cluster = cmd_clusters
                .entry(canonical.clone())
                .or_insert_with(|| CommandCluster {
                    canonical_command: canonical.clone(),
                    category,
                    ..Default::default()
                });
            cluster.worktrees.insert(wt_name.clone());
            cluster.sessions.insert(session.session_id.clone());
            cluster.providers.insert(session.provider);
            cluster.occurrences += 1;

            if let Some(q) = recent_errors.get(&wt_name) {
                for (_, err_key, err_snippet) in q {
                    *cluster
                        .preceding_errors
                        .entry(err_snippet.clone())
                        .or_insert(0) += 1;
                    if !ev.failed
                        && let Some(ec) = err_clusters.get_mut(err_key)
                    {
                        *ec.recovery_commands.entry(canonical.clone()).or_insert(0) += 1;
                    }
                }
            }
        }

        // Extract environment/setup error signatures from failing commands.
        if ev.failed && !ev.output.is_empty() {
            for sig in extract_error_signatures(&ev.output, scope, &wt_root) {
                let cluster = err_clusters
                    .entry(sig.key.clone())
                    .or_insert_with(|| ErrorCluster {
                        signature: sig.key.clone(),
                        label: sig.label.clone(),
                        target_surface: Some(sig.target_surface),
                        ..Default::default()
                    });
                cluster.worktrees.insert(wt_name.clone());
                cluster.sessions.insert(session.session_id.clone());
                cluster.providers.insert(session.provider);
                cluster.occurrences += 1;

                let q = recent_errors.entry(wt_name.clone()).or_default();
                q.push_back((step, sig.key, sig.snippet));
                while q.len() > 8 {
                    q.pop_front();
                }
            }
        }
    }

    matched_any
}

fn resolve_event_worktree(
    scope: &RepoScope,
    ev: &CommandEvent,
    default_cwd: Option<&Path>,
) -> Option<(PathBuf, String)> {
    // Prefer an explicit `cd <abs_path>` at the start of the shell command so
    // commands run from a parent workspace (e.g. `cd /proj/.worktrees/wt-a && ...`)
    // attribute to `wt-a`, not the parent dir.
    if let Some(cd_path) = extract_leading_cd_path(&ev.command)
        && let Some(found) = scope.match_path(Path::new(&cd_path))
    {
        return Some(found);
    }
    if let Some(cwd) = ev.cwd.as_deref()
        && let Some(found) = scope.match_path(cwd)
    {
        return Some(found);
    }
    if let Some(found) = scope.infer_from_text(&ev.command) {
        return Some(found);
    }
    if let Some(cwd) = default_cwd
        && let Some(found) = scope.match_path(cwd)
    {
        return Some(found);
    }
    None
}

fn extract_leading_cd_path(cmd: &str) -> Option<String> {
    let trimmed = cmd.trim_start();
    let rest = trimmed.strip_prefix("cd ")?.trim_start();
    let (token, _) = split_first_shell_token(rest)?;
    if token.starts_with('/') {
        Some(token)
    } else {
        None
    }
}

fn split_first_shell_token(s: &str) -> Option<(String, &str)> {
    let mut out = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut end_idx = s.len();

    for (idx, ch) in s.char_indices() {
        if escaped {
            out.push(ch);
            escaped = false;
            continue;
        }
        if !in_single && ch == '\\' {
            escaped = true;
            continue;
        }
        if !in_double && ch == '\'' {
            in_single = !in_single;
            continue;
        }
        if !in_single && ch == '"' {
            in_double = !in_double;
            continue;
        }
        if !in_single && !in_double && (ch.is_whitespace() || matches!(ch, ';' | '&' | '|')) {
            end_idx = idx;
            break;
        }
        out.push(ch);
    }

    if out.is_empty() {
        None
    } else {
        Some((out, &s[end_idx..]))
    }
}

/// Split a shell command string on unquoted `&&`, `||`, `;`, and `\n`.
pub(crate) fn split_shell_segments(cmd: &str) -> Vec<&str> {
    let mut segments = Vec::new();
    let mut start = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let bytes = cmd.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if escaped {
            escaped = false;
            i += cmd[i..].chars().next().map_or(1, char::len_utf8);
            continue;
        }
        if !in_single && b == b'\\' {
            escaped = true;
            i += 1;
            continue;
        }
        if !in_double && b == b'\'' {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if !in_single && b == b'"' {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double {
            if b == b';' || b == b'\n' {
                let trimmed = cmd[start..i].trim();
                if !trimmed.is_empty() {
                    segments.push(trimmed);
                }
                i += 1;
                start = i;
                continue;
            }
            if (b == b'&' || b == b'|') && bytes.get(i + 1) == Some(&b) {
                let trimmed = cmd[start..i].trim();
                if !trimmed.is_empty() {
                    segments.push(trimmed);
                }
                i += 2;
                start = i;
                continue;
            }
        }
        i += 1;
    }
    let trimmed = cmd[start..].trim();
    if !trimmed.is_empty() {
        segments.push(trimmed);
    }
    segments
}

fn strip_wrappers(segment: &str) -> String {
    let mut tokens: Vec<&str> = segment.split_whitespace().collect();
    if tokens.is_empty() {
        return String::new();
    }

    // Strip leading env assignments (`FOO=bar`), `env`, `timeout N`, `lab-job ... --`, `lab-gate ... --`.
    let mut idx = 0;
    while idx < tokens.len() {
        let tok = tokens[idx];
        if is_env_assignment(tok) || tok == "env" {
            idx += 1;
            continue;
        }
        if tok == "timeout" && idx + 1 < tokens.len() {
            idx += 2;
            continue;
        }
        if matches!(tok, "lab-job" | "lab-gate")
            && let Some(sep) = tokens[idx..].iter().position(|&t| t == "--")
        {
            idx += sep + 1;
            continue;
        }
        if tok == "nix"
            && tokens.get(idx + 1).copied() == Some("develop")
            && let Some(pos) = tokens[idx..]
                .iter()
                .position(|&t| matches!(t, "--command" | "-c"))
        {
            idx += pos + 1;
            continue;
        }
        break;
    }
    tokens.drain(..idx);
    if tokens.is_empty() {
        return String::new();
    }
    // Skip `cd <dir>`, `export ...`, comments.
    if matches!(tokens[0], "cd" | "export" | "set" | "unset") || tokens[0].starts_with('#') {
        return String::new();
    }
    tokens.join(" ")
}

fn is_env_assignment(tok: &str) -> bool {
    let Some((k, _)) = tok.split_once('=') else {
        return false;
    };
    !k.is_empty()
        && k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !k.as_bytes()[0].is_ascii_digit()
}

/// Classify whether a normalized shell segment represents a worktree
/// setup/install/codegen/environment-bootstrap command.
fn classify_setup_segment(
    segment: &str,
    scope: &RepoScope,
    wt_root: &Path,
) -> Option<(String, &'static str)> {
    let stripped = strip_wrappers(segment);
    if stripped.is_empty() {
        return None;
    }
    let raw_head = stripped.split_whitespace().next()?;

    // Explicitly exclude routine navigation/search/vcs/test commands before normalizing paths.
    if matches!(
        raw_head,
        "git"
            | "gh"
            | "rg"
            | "grep"
            | "ls"
            | "cat"
            | "head"
            | "tail"
            | "sed"
            | "awk"
            | "find"
            | "wc"
            | "echo"
            | "printf"
            | "rm"
            | "mv"
            | "mkdir"
            | "chmod"
            | "curl"
            | "jq"
            | "order-up-git"
            | "order-up-pr"
            | "order-up-tests"
            | "order-up-worktree"
            | "builder-slot"
            | "journalctl"
            | "systemctl"
            | "df"
            | "du"
    ) {
        return None;
    }
    if !matches!(
        raw_head,
        "npm"
            | "pnpm"
            | "yarn"
            | "bun"
            | "npx"
            | "uv"
            | "pip"
            | "pip3"
            | "poetry"
            | "pdm"
            | "bundle"
            | "composer"
            | "python"
            | "python3"
            | "direnv"
            | "mise"
            | "nix"
            | "nix-shell"
            | "devenv"
            | "cargo"
            | "sqlx"
            | "diesel"
            | "alembic"
            | "go"
            | "buf"
            | "protoc"
            | "make"
            | "just"
            | "docker"
            | "cp"
            | "ln"
    ) {
        return None;
    }

    let normalized_paths = scope.normalize_paths(&stripped, Some(wt_root));
    let tokens: Vec<&str> = normalized_paths.split_whitespace().collect();
    let head = *tokens.first()?;
    let second = tokens.get(1).copied().unwrap_or("");
    let third = tokens.get(2).copied().unwrap_or("");

    let category: Option<&'static str> = match head {
        "npm" | "pnpm" | "yarn" | "bun" => match second {
            "ci" | "install" | "i" => Some("deps"),
            "run"
                if matches!(
                    third,
                    "build" | "codegen" | "generate" | "setup" | "prepare" | "bootstrap" | "proto"
                ) =>
            {
                Some("codegen")
            }
            "prisma" if third == "generate" => Some("codegen"),
            _ => None,
        },
        "npx" => match (second, third) {
            ("prisma", "generate" | "migrate") => Some("codegen"),
            (_, "codegen" | "generate") => Some("codegen"),
            _ => None,
        },
        "uv" if matches!(second, "sync" | "venv" | "pip") => Some("deps"),
        "pip" | "pip3" if second == "install" => Some("deps"),
        "poetry" | "pdm" | "bundle" | "composer" if matches!(second, "install" | "sync") => {
            Some("deps")
        }
        "python" | "python3" if second == "-m" && matches!(third, "venv" | "pip") => Some("deps"),
        "direnv" if matches!(second, "allow" | "reload") => Some("devshell"),
        "mise" if matches!(second, "trust" | "install") => Some("devshell"),
        "nix" if matches!(second, "develop" | "print-dev-env") => Some("devshell"),
        "nix-shell" | "devenv" => Some("devshell"),
        "cargo" if matches!(second, "fetch" | "sqlx") => Some("deps"),
        "sqlx" if matches!(second, "migrate" | "prepare" | "database") => Some("codegen"),
        "diesel" if second == "migration" => Some("codegen"),
        "alembic" if second == "upgrade" => Some("codegen"),
        "go" if second == "mod" && third == "download" => Some("deps"),
        "buf" if second == "generate" => Some("codegen"),
        "protoc" => Some("codegen"),
        "make" | "just"
            if matches!(
                second,
                "setup"
                    | "bootstrap"
                    | "deps"
                    | "install"
                    | "codegen"
                    | "proto"
                    | "generate"
                    | "prepare"
                    | "init"
            ) =>
        {
            Some("codegen")
        }
        "docker" if second == "compose" && matches!(third, "up" | "build") => Some("services"),
        "cp" | "ln"
            if tokens.iter().any(|t| {
                t.contains(".env")
                    || t.contains("node_modules")
                    || t.contains(".venv")
                    || t.contains(".direnv")
            }) =>
        {
            Some("local_files")
        }
        _ => None,
    };

    let category = category?;
    let redacted_cmd = sanitize_snippet(&normalized_paths);
    if redacted_cmd.is_empty() {
        return None;
    }
    Some((redacted_cmd, category))
}

fn missing_cmd_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?m)(?:^|:\s*)([A-Za-z0-9_./-]{2,48}):\s*(?:command not found|not found)\b|which:\s+no\s+([A-Za-z0-9_.-]{2,48})\s+in\b",
        )
        .expect("valid missing_cmd regex")
    })
}

fn missing_node_mod_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"Cannot find module '([^'\r\n]{1,120})'").expect("valid missing_node_mod regex")
    })
}

fn missing_py_mod_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"ModuleNotFoundError:\s+No module named '([^'\r\n]{1,120})'")
            .expect("valid missing_py_mod regex")
    })
}

fn enoent_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"ENOENT:\s+no such file or directory,\s+(?:open|stat|scandir)\s+'([^'\r\n]{1,160})'",
        )
        .expect("valid enoent regex")
    })
}

fn cargo_subcmd_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"no such command:\s+`([A-Za-z0-9_-]{2,48})`").expect("valid cargo_subcmd regex")
    })
}

fn extract_error_signatures(
    output: &str,
    scope: &RepoScope,
    wt_root: &Path,
) -> Vec<ErrorSignature> {
    let mut found = Vec::new();
    let mut seen_keys = BTreeSet::new();
    // Bound scanned output to avoid scanning megabytes of test logs.
    let window = truncate_utf8_str(output, MAX_FAILED_OUTPUT_BYTES);

    for cap in missing_cmd_re().captures_iter(window) {
        let tool = cap
            .get(1)
            .or_else(|| cap.get(2))
            .map(|m| m.as_str())
            .unwrap_or("");
        let tool = tool.rsplit('/').next().unwrap_or(tool);
        if tool.is_empty() || matches!(tool, "sh" | "bash" | "zsh" | "env" | "line") {
            continue;
        }
        let key = format!("missing_command:{tool}");
        if seen_keys.insert(key.clone()) {
            found.push(ErrorSignature {
                key,
                label: format!("Missing tool `{tool}` (`command not found`)"),
                snippet: sanitize_snippet(&format!("{tool}: command not found")),
                target_surface: TargetSurface::OrderUpToml,
            });
        }
    }

    for cap in missing_node_mod_re().captures_iter(window) {
        let module = cap[1].trim();
        let norm = scope.normalize_paths(module, Some(wt_root));
        let key = format!("missing_node_module:{norm}");
        if seen_keys.insert(key.clone()) {
            found.push(ErrorSignature {
                key,
                label: format!("Missing Node module `{norm}`"),
                snippet: sanitize_snippet(&format!("Cannot find module '{norm}'")),
                target_surface: TargetSurface::OrderUpToml,
            });
        }
    }

    for cap in missing_py_mod_re().captures_iter(window) {
        let module = cap[1].trim();
        let key = format!("missing_python_module:{module}");
        if seen_keys.insert(key.clone()) {
            found.push(ErrorSignature {
                key,
                label: format!("Missing Python module `{module}`"),
                snippet: sanitize_snippet(&format!(
                    "ModuleNotFoundError: No module named '{module}'"
                )),
                target_surface: TargetSurface::OrderUpToml,
            });
        }
    }

    for cap in enoent_re().captures_iter(window) {
        let raw_path = cap[1].trim();
        let norm = scope.normalize_paths(raw_path, Some(wt_root));
        let key = format!("missing_file:{norm}");
        if seen_keys.insert(key.clone()) {
            found.push(ErrorSignature {
                key,
                label: format!("Missing local/generated file `{norm}`"),
                snippet: sanitize_snippet(&format!("ENOENT: '{norm}'")),
                target_surface: TargetSurface::AgentsMd,
            });
        }
    }

    for cap in cargo_subcmd_re().captures_iter(window) {
        let sub = cap[1].trim();
        let key = format!("missing_cargo_subcommand:{sub}");
        if seen_keys.insert(key.clone()) {
            found.push(ErrorSignature {
                key,
                label: format!("Missing cargo subcommand `cargo {sub}`"),
                snippet: sanitize_snippet(&format!("error: no such command: `{sub}`")),
                target_surface: TargetSurface::OrderUpToml,
            });
        }
    }

    if window.contains("direnv: error") && window.contains("is blocked") {
        let key = "direnv_blocked".to_owned();
        if seen_keys.insert(key.clone()) {
            found.push(ErrorSignature {
                key,
                label: "direnv environment blocked in fresh worktrees".to_owned(),
                snippet: "direnv: error .envrc is blocked".to_owned(),
                target_surface: TargetSurface::AgentsMd,
            });
        }
    }

    if window.contains("Cargo.lock needs to be updated") {
        let key = "cargo_lock_drift".to_owned();
        if seen_keys.insert(key.clone()) {
            found.push(ErrorSignature {
                key,
                label: "Cargo.lock out of sync under --locked builds".to_owned(),
                snippet: "the lock file Cargo.lock needs to be updated".to_owned(),
                target_surface: TargetSurface::AgentsMd,
            });
        }
    }

    found
}

fn sanitize_snippet(raw: &str) -> String {
    let tokens: Vec<String> = raw.split_whitespace().map(ToOwned::to_owned).collect();
    if tokens.is_empty() {
        return String::new();
    }
    let clean = redacted(&tokens).join(" ");
    let collapsed: String = clean
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = collapsed.trim();
    if trimmed.chars().count() <= MAX_SNIPPET_CHARS {
        trimmed.to_owned()
    } else {
        let mut s: String = trimmed.chars().take(MAX_SNIPPET_CHARS - 1).collect();
        s.push('…');
        s
    }
}

fn top_keys_by_count(map: &BTreeMap<String, usize>, limit: usize) -> Vec<String> {
    let mut pairs: Vec<(&String, usize)> = map.iter().map(|(k, &v)| (k, v)).collect();
    pairs.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    pairs
        .into_iter()
        .take(limit)
        .map(|(k, count)| format!("x{count} {k}"))
        .collect()
}

fn slug_id(prefix: &str, text: &str) -> String {
    let mut slug = String::new();
    let mut last_dash = false;
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if !last_dash && !slug.is_empty() {
            slug.push('-');
            last_dash = true;
        }
        if slug.len() >= 36 {
            break;
        }
    }
    let trimmed = slug.trim_matches('-');
    if trimmed.is_empty() {
        prefix.to_owned()
    } else {
        format!("{prefix}-{trimmed}")
    }
}

fn confidence_for(worktrees: usize, has_linked_evidence: bool) -> SuggestConfidence {
    if worktrees >= 3 || (worktrees >= 2 && has_linked_evidence) {
        SuggestConfidence::High
    } else if worktrees >= 2 {
        SuggestConfidence::Medium
    } else {
        SuggestConfidence::Low
    }
}

fn build_suggestions(
    cmd_clusters: &BTreeMap<String, CommandCluster>,
    err_clusters: &BTreeMap<String, ErrorCluster>,
    min_worktrees: usize,
) -> Vec<WorktreeSuggestion> {
    let mut out = Vec::new();

    for cluster in cmd_clusters.values() {
        if cluster.worktrees.len() < min_worktrees {
            continue;
        }
        let target_surface = match cluster.category {
            "local_files" | "devshell" => TargetSurface::AgentsMd,
            _ => TargetSurface::OrderUpToml,
        };
        let proposed_snippet = match target_surface {
            TargetSurface::OrderUpToml => {
                format!(
                    "# Add to repository bootstrap or .order-up.toml dev/stage setup:\n# command: {}",
                    cluster.canonical_command
                )
            }
            TargetSurface::AgentsMd => {
                format!(
                    "- Fresh worktree setup: run `{}` before building or testing.",
                    cluster.canonical_command
                )
            }
        };
        let confidence = confidence_for(
            cluster.worktrees.len(),
            !cluster.preceding_errors.is_empty(),
        );

        out.push(WorktreeSuggestion {
            id: slug_id("setup", &cluster.canonical_command),
            kind: SuggestionKind::SetupCommand,
            confidence,
            title: format!(
                "Repeated {} step `{}`",
                cluster.category, cluster.canonical_command
            ),
            canonical_command: Some(cluster.canonical_command.clone()),
            error_signature: None,
            worktree_count: cluster.worktrees.len(),
            session_count: cluster.sessions.len(),
            occurrence_count: cluster.occurrences,
            worktrees: cluster.worktrees.iter().cloned().collect(),
            providers: cluster
                .providers
                .iter()
                .copied()
                .map(str::to_owned)
                .collect(),
            preceding_errors: top_keys_by_count(&cluster.preceding_errors, MAX_EVIDENCE_ITEMS),
            recovery_commands: Vec::new(),
            target_surface,
            proposed_snippet,
        });
    }

    for cluster in err_clusters.values() {
        if cluster.worktrees.len() < min_worktrees {
            continue;
        }
        let target_surface = cluster.target_surface.unwrap_or(TargetSurface::AgentsMd);
        let top_recovery = cluster
            .recovery_commands
            .iter()
            .max_by(|a, b| a.1.cmp(b.1).then_with(|| b.0.cmp(a.0)))
            .map(|(cmd, _)| cmd.as_str());
        let proposed_snippet = match (target_surface, top_recovery) {
            (_, Some(cmd)) => format!(
                "- Mitigate `{}` in fresh worktrees by running `{cmd}` (or baking it into devShell / .order-up.toml).",
                cluster.label
            ),
            (TargetSurface::OrderUpToml, None) => format!(
                "# Ensure devShell / .order-up.toml provides prerequisite for: {}",
                cluster.label
            ),
            (TargetSurface::AgentsMd, None) => {
                format!(
                    "- Document fresh-worktree prerequisite for: {}",
                    cluster.label
                )
            }
        };
        let confidence = confidence_for(
            cluster.worktrees.len(),
            !cluster.recovery_commands.is_empty(),
        );

        out.push(WorktreeSuggestion {
            id: slug_id("env", &cluster.signature),
            kind: SuggestionKind::MissingEnvError,
            confidence,
            title: cluster.label.clone(),
            canonical_command: None,
            error_signature: Some(cluster.signature.clone()),
            worktree_count: cluster.worktrees.len(),
            session_count: cluster.sessions.len(),
            occurrence_count: cluster.occurrences,
            worktrees: cluster.worktrees.iter().cloned().collect(),
            providers: cluster
                .providers
                .iter()
                .copied()
                .map(str::to_owned)
                .collect(),
            preceding_errors: Vec::new(),
            recovery_commands: top_keys_by_count(&cluster.recovery_commands, MAX_EVIDENCE_ITEMS),
            target_surface,
            proposed_snippet,
        });
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::process::Command;

    fn git(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("run git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn init_repo_fixture() -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
        let td = tempfile::tempdir().unwrap();
        let main = td.path().join("repo");
        fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-q", "-b", "main"]);
        git(&main, &["config", "commit.gpgsign", "false"]);
        fs::write(main.join("README.md"), "hello\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "chore: init"]);

        let wt_a = td.path().join(".worktrees/wt-alpha");
        let wt_b = td.path().join(".worktrees/wt-beta");
        fs::create_dir_all(wt_a.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/a",
                wt_a.to_str().unwrap(),
                "main",
            ],
        );
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/b",
                wt_b.to_str().unwrap(),
                "main",
            ],
        );
        (
            td,
            normalize_path(&main),
            normalize_path(&wt_a),
            normalize_path(&wt_b),
        )
    }

    #[test]
    fn mines_claude_codex_and_antigravity_sessions_and_clusters_across_worktrees() {
        let (td, main, wt_a, wt_b) = init_repo_fixture();
        let logs = td.path().join("logs");
        let claude_dir = logs.join("claude/proj");
        let codex_dir = logs.join("codex/2026/12/14");
        let ag_conv = logs.join("antigravity/conv-111/.system_generated/logs");
        let paseo_dir = logs.join("paseo/proj");
        fs::create_dir_all(&claude_dir).unwrap();
        fs::create_dir_all(&codex_dir).unwrap();
        fs::create_dir_all(&ag_conv).unwrap();
        fs::create_dir_all(&paseo_dir).unwrap();

        // 1. Claude Code session in wt-alpha: missing prisma module -> npx prisma generate
        let claude_lines = [
            json!({
                "type": "assistant",
                "sessionId": "claude-s1",
                "cwd": wt_a,
                "message": {
                    "role": "assistant",
                    "content": [{
                        "type": "tool_use",
                        "id": "tu-1",
                        "name": "Bash",
                        "input": {"command": "npm test"}
                    }]
                }
            }),
            json!({
                "type": "user",
                "sessionId": "claude-s1",
                "cwd": wt_a,
                "message": {
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": "tu-1",
                        "is_error": true,
                        "content": "Error: Cannot find module '.prisma/client/default'"
                    }]
                }
            }),
            json!({
                "type": "assistant",
                "sessionId": "claude-s1",
                "cwd": wt_a,
                "message": {
                    "role": "assistant",
                    "content": [{
                        "type": "tool_use",
                        "id": "tu-2",
                        "name": "Bash",
                        "input": {"command": "npx prisma generate && npm ci"}
                    }]
                }
            }),
            json!({
                "type": "user",
                "sessionId": "claude-s1",
                "cwd": wt_a,
                "message": {
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": "tu-2",
                        "is_error": false,
                        "content": "Generated Prisma Client"
                    }]
                }
            }),
        ];
        fs::write(
            claude_dir.join("claude-s1.jsonl"),
            claude_lines
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();

        // 2. Codex session in wt-beta: same prisma error + npx prisma generate + unrelated git status
        let codex_lines = [
            json!({"type": "session_meta", "payload": {"id": "codex-s2", "cwd": wt_b}}),
            json!({
                "type": "response_item",
                "payload": {
                    "type": "custom_tool_call",
                    "name": "exec",
                    "call_id": "c1",
                    "input": "npm test"
                }
            }),
            json!({
                "type": "response_item",
                "payload": {
                    "type": "custom_tool_call_output",
                    "call_id": "c1",
                    "output": "Process exited with code 1\nError: Cannot find module '.prisma/client/default'"
                }
            }),
            json!({
                "type": "response_item",
                "payload": {
                    "type": "function_call",
                    "name": "exec_command",
                    "call_id": "c2",
                    "arguments": "{\"cmd\": \"npx prisma generate\"}"
                }
            }),
            json!({
                "type": "response_item",
                "payload": {
                    "type": "function_call_output",
                    "call_id": "c2",
                    "output": "Process exited with code 0\nDone"
                }
            }),
            json!({
                "type": "response_item",
                "payload": {
                    "type": "custom_tool_call",
                    "name": "exec",
                    "call_id": "c3",
                    "input": "git status && rg foo crates/"
                }
            }),
        ];
        fs::write(
            codex_dir.join("rollout-s2.jsonl"),
            codex_lines
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();

        // 3. Antigravity session in a historical (already deleted!) worktree wt-gamma attributed via Paseo index
        let wt_gamma = td.path().join(".worktrees/wt-gamma");
        fs::write(
            paseo_dir.join("paseo-1.json"),
            json!({
                "id": "paseo-1",
                "cwd": wt_gamma,
                "persistence": {"provider": "antigravity", "sessionId": "conv-111"}
            })
            .to_string(),
        )
        .unwrap();
        let ag_lines = [
            json!({
                "type": "PLANNER_RESPONSE",
                "tool_calls": [{
                    "name": "run_command",
                    "args": {"CommandLine": "npm ci"}
                }]
            }),
            json!({
                "type": "GENERIC",
                "status": "DONE",
                "content": "Command exited with code 0\nadded 100 packages"
            }),
        ];
        fs::write(
            ag_conv.join("transcript.jsonl"),
            ag_lines
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();

        // 4. Unrelated repo session must NOT pollute suggestions.
        let other_repo = td.path().join("other-repo");
        fs::create_dir_all(&other_repo).unwrap();
        fs::write(
            claude_dir.join("other.jsonl"),
            json!({
                "type": "assistant",
                "sessionId": "other-s",
                "cwd": other_repo,
                "message": {
                    "role": "assistant",
                    "content": [{
                        "type": "tool_use",
                        "id": "o1",
                        "name": "Bash",
                        "input": {"command": "poetry install"}
                    }]
                }
            })
            .to_string()
                + "\n",
        )
        .unwrap();

        let report = suggest_worktree_setup(
            &main,
            &SuggestOptions {
                days: 30,
                min_worktrees: 2,
                limit: 20,
                sources: SuggestSources::from_root_dir(&logs),
            },
        )
        .unwrap();

        assert_eq!(report.sessions_scanned, 4);
        assert_eq!(report.sessions_matched, 3);
        assert_eq!(report.distinct_worktrees_seen, 3);

        // `npx prisma generate` ran in wt-alpha & wt-beta after missing prisma module -> High confidence.
        let prisma = report
            .suggestions
            .iter()
            .find(|s| s.canonical_command.as_deref() == Some("npx prisma generate"))
            .expect("expected npx prisma generate suggestion");
        assert_eq!(prisma.confidence, SuggestConfidence::High);
        assert_eq!(prisma.worktree_count, 2);
        assert_eq!(prisma.providers, vec!["claude", "codex"]);
        assert!(!prisma.preceding_errors.is_empty());

        // `npm ci` ran in wt-alpha (claude) & historical wt-gamma (antigravity via Paseo index).
        let npm_ci = report
            .suggestions
            .iter()
            .find(|s| s.canonical_command.as_deref() == Some("npm ci"))
            .expect("expected npm ci suggestion");
        assert_eq!(npm_ci.worktree_count, 2);
        assert_eq!(npm_ci.worktrees, vec!["wt-alpha", "wt-gamma"]);
        assert_eq!(npm_ci.providers, vec!["antigravity", "claude"]);

        // Missing `.prisma/client/default` error linked to `npx prisma generate` recovery.
        let prisma_err = report
            .suggestions
            .iter()
            .find(|s| {
                s.error_signature.as_deref() == Some("missing_node_module:.prisma/client/default")
            })
            .expect("expected missing prisma module error suggestion");
        assert_eq!(prisma_err.confidence, SuggestConfidence::High);
        assert!(
            prisma_err
                .recovery_commands
                .iter()
                .any(|r| r.contains("npx prisma generate"))
        );

        // Routine commands (`git status`, `rg`) and unrelated repo (`poetry install`) must NOT appear.
        assert!(
            !report
                .suggestions
                .iter()
                .any(|s| s.title.contains("poetry") || s.title.contains("git status"))
        );
    }

    #[test]
    fn redacts_secrets_and_handles_oversized_lines_safely() {
        let (td, main, wt_a, wt_b) = init_repo_fixture();
        let logs = td.path().join("logs");
        let claude_dir = logs.join("claude/proj");
        fs::create_dir_all(&claude_dir).unwrap();

        let fake_token = format!("ghp_{}", "a1b2c3".repeat(6));
        let make_line = |sid: &str, cwd: &Path| {
            json!({
                "type": "assistant",
                "sessionId": sid,
                "cwd": cwd,
                "message": {
                    "role": "assistant",
                    "content": [{
                        "type": "tool_use",
                        "id": "t1",
                        "name": "Bash",
                        "input": {"command": format!("npm install --registry https://user:{fake_token}@npm.example.com")}
                    }]
                }
            })
            .to_string()
        };

        // Include a >2 MiB line to verify bounded reader skips it without failing.
        let huge = format!(
            "{{\"type\":\"user\",\"blob\":\"{}\"}}",
            "x".repeat(MAX_LINE_BYTES + 128)
        );
        fs::write(
            claude_dir.join("s1.jsonl"),
            format!("{huge}\n{}\n", make_line("s1", &wt_a)),
        )
        .unwrap();
        fs::write(
            claude_dir.join("s2.jsonl"),
            format!("{}\n", make_line("s2", &wt_b)),
        )
        .unwrap();

        let report = suggest_worktree_setup(
            &main,
            &SuggestOptions {
                days: 30,
                min_worktrees: 2,
                limit: 10,
                sources: SuggestSources::from_root_dir(&logs),
            },
        )
        .unwrap();
        assert_eq!(report.suggestions.len(), 1);
        let serialized = serde_json::to_string(&report).unwrap();
        assert!(!serialized.contains("ghp_"));
    }

    #[test]
    fn split_shell_segments_respects_quotes() {
        let segs = split_shell_segments("echo 'a && b' && npm ci; echo \"c; d\" || pnpm install");
        assert_eq!(
            segs,
            vec!["echo 'a && b'", "npm ci", "echo \"c; d\"", "pnpm install"]
        );
    }

    #[test]
    fn extracts_codex_js_exec_command_calls_without_leaking_js_syntax() {
        let js = r#"
            const res = await Promise.all([
                exec_command({ cmd: `ln -s /nix/store/7w1msymk8m680mzx8z7vswr9bswdqsid-pkg/node_modules plugin/node_modules`, workdir: "/repo/wt-1", yield_time_ms: 1000 }),
                exec_command({ "cmd": "npm ci", "workdir": "/repo/wt-2" })
            ]);
        "#;
        let cmds = extract_codex_js_exec_commands(js);
        assert_eq!(cmds.len(), 2);
        assert_eq!(
            cmds[0].0,
            "ln -s /nix/store/7w1msymk8m680mzx8z7vswr9bswdqsid-pkg/node_modules plugin/node_modules"
        );
        assert_eq!(cmds[0].1.as_deref(), Some(Path::new("/repo/wt-1")));
        assert_eq!(cmds[1].0, "npm ci");
        assert_eq!(cmds[1].1.as_deref(), Some(Path::new("/repo/wt-2")));

        let normalized = nix_store_hash_re()
            .replace_all(&cmds[0].0, "/nix/store/<hash>-")
            .into_owned();
        assert_eq!(
            normalized,
            "ln -s /nix/store/<hash>-pkg/node_modules plugin/node_modules"
        );
    }

    #[test]
    fn parser_discards_success_output_and_truncates_failed_output_at_utf8_boundary() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("session.jsonl");
        let huge_ok = "ok-line\n".repeat(4096);
        let prefix = "Error: Cannot find module '.prisma/client/default'\n";
        // Place a 4-byte UTF-8 char straddling MAX_FAILED_OUTPUT_BYTES.
        let pad_len = MAX_FAILED_OUTPUT_BYTES - prefix.len() - 2;
        let huge_fail = format!("{prefix}{}🦀{}", "a".repeat(pad_len), "b".repeat(8192));
        let lines = [
            json!({
                "type": "assistant",
                "cwd": "/repo/wt-1",
                "message": {
                    "content": [
                        {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "cargo test"}},
                        {"type": "tool_use", "id": "t2", "name": "Bash", "input": {"command": "npm test"}}
                    ]
                }
            }),
            json!({
                "type": "user",
                "cwd": "/repo/wt-1",
                "message": {
                    "content": [
                        {"type": "tool_result", "tool_use_id": "t1", "is_error": false, "content": huge_ok},
                        {"type": "tool_result", "tool_use_id": "t2", "is_error": true, "content": huge_fail}
                    ]
                }
            }),
        ];
        let body = lines
            .iter()
            .map(|v| serde_json::to_string(v).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&path, body).unwrap();

        let parsed = parse_claude_session(&path, &HashMap::new())
            .unwrap()
            .expect("claude session");
        assert_eq!(parsed.events.len(), 2);
        assert!(!parsed.events[0].failed);
        assert!(
            parsed.events[0].output.is_empty(),
            "successful command output should be discarded"
        );
        assert!(parsed.events[1].failed);
        assert!(parsed.events[1].output.len() <= MAX_FAILED_OUTPUT_BYTES);
        assert_eq!(parsed.events[1].output.len(), MAX_FAILED_OUTPUT_BYTES - 2);
        assert!(
            parsed.events[1]
                .output
                .contains("Cannot find module '.prisma/client/default'")
        );
    }
}
