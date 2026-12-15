//! Git worktree discovery, merge/dirty/unpushed/git-op inspection, disk usage sizing,
//! and atomic worktree restoration helpers.

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::fs;
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};

use super::proc_inspect::path_is_within;
use super::state::normalize_path;

/// Lightweight repository discovery metadata (no base-branch or merge checks).
#[derive(Debug, Clone)]
pub struct RepoLightweight {
    pub git_common_dir: PathBuf,
    pub main_worktree: PathBuf,
    pub main_is_bare: bool,
}

/// Discovered repository paths and base-branch resolution.
#[derive(Debug, Clone)]
pub struct RepoContext {
    pub git_common_dir: PathBuf,
    pub main_worktree: PathBuf,
    pub main_is_bare: bool,
    pub base_branch: String,
    pub base_ref: String,
}

/// Raw entry parsed from `git worktree list --porcelain -z`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawWorktree {
    pub path: PathBuf,
    pub head_oid: String,
    pub branch: Option<String>,
    pub detached: bool,
    pub bare: bool,
    pub locked: bool,
    pub lock_reason: Option<String>,
    pub prunable: bool,
    pub prunable_reason: Option<String>,
    pub is_main: bool,
}

/// How a worktree's HEAD relates to the repository's default base branch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MergeState {
    DefaultBranch,
    MergedAncestor,
    MergedPatchEquivalent,
    MergedPr { number: u64, url: String },
    NotMerged,
    Unknown,
}

impl MergeState {
    pub fn is_merged(&self) -> bool {
        matches!(
            self,
            Self::MergedAncestor | Self::MergedPatchEquivalent | Self::MergedPr { .. }
        )
    }

    pub fn label(&self) -> String {
        match self {
            Self::DefaultBranch => "base".to_owned(),
            Self::MergedAncestor => "merged".to_owned(),
            Self::MergedPatchEquivalent => "merged(squash)".to_owned(),
            Self::MergedPr { number, .. } => format!("merged(#{number})"),
            Self::NotMerged => "open".to_owned(),
            Self::Unknown => "unknown".to_owned(),
        }
    }
}

/// Metadata for a merged GitHub PR matched by `(headRefName, headRefOid)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedPrInfo {
    pub number: u64,
    pub url: String,
    pub base_ref_name: String,
}

#[derive(Debug, Clone, Deserialize)]
struct GhMergedPr {
    number: u64,
    #[serde(rename = "headRefName")]
    head_ref_name: String,
    #[serde(rename = "headRefOid")]
    head_ref_oid: String,
    #[serde(rename = "baseRefName")]
    base_ref_name: String,
    url: String,
}

fn run_git(cwd: &Path, args: &[&str]) -> Result<std::process::Output> {
    Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .with_context(|| format!("run git {} in {}", args.join(" "), cwd.display()))
}

fn run_git_stdout_bytes(cwd: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let out = run_git(cwd, args)?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        bail!(
            "git {} failed in {}: {}",
            args.join(" "),
            cwd.display(),
            stderr
        );
    }
    Ok(out.stdout)
}

fn run_git_stdout(cwd: &Path, args: &[&str]) -> Result<String> {
    let bytes = run_git_stdout_bytes(cwd, args)?;
    Ok(String::from_utf8_lossy(&bytes).trim().to_owned())
}

fn path_from_bytes(bytes: &[u8]) -> PathBuf {
    #[cfg(unix)]
    {
        PathBuf::from(OsStr::from_bytes(bytes))
    }
    #[cfg(not(unix))]
    {
        PathBuf::from(String::from_utf8_lossy(bytes).into_owned())
    }
}

/// List raw git worktree entries via NUL-delimited `git worktree list --porcelain -z`.
pub fn list_raw_worktrees(repo_dir: &Path) -> Result<Vec<RawWorktree>> {
    let porcelain = run_git_stdout_bytes(repo_dir, &["worktree", "list", "--porcelain", "-z"])?;
    Ok(parse_worktree_porcelain_z(&porcelain))
}

/// Lightweight repository discovery for `env` and `ps` (skips base resolution,
/// merge checks, dirty/unpushed checks, and `gh` queries).
pub fn discover_repo_lightweight(repo_hint: &Path) -> Result<(RepoLightweight, Vec<RawWorktree>)> {
    let raw_common = run_git_stdout(repo_hint, &["rev-parse", "--git-common-dir"])?;
    let common_path = PathBuf::from(&raw_common);
    let git_common_dir = if common_path.is_absolute() {
        normalize_path(&common_path)
    } else {
        normalize_path(&repo_hint.join(&common_path))
    };

    let worktrees = list_raw_worktrees(repo_hint)?;
    let main_entry = worktrees
        .iter()
        .find(|w| w.is_main && !w.bare)
        .or_else(|| worktrees.first())
        .ok_or_else(|| anyhow!("no git worktrees found for {}", repo_hint.display()))?;

    Ok((
        RepoLightweight {
            git_common_dir,
            main_worktree: main_entry.path.clone(),
            main_is_bare: main_entry.bare,
        },
        worktrees,
    ))
}

/// Resolve the git common directory, main worktree, and base branch for `repo_hint`.
pub fn discover_repo(
    repo_hint: &Path,
    base_override: Option<&str>,
) -> Result<(RepoContext, Vec<RawWorktree>)> {
    let (light, worktrees) = discover_repo_lightweight(repo_hint)?;
    let (base_branch, base_ref) = resolve_base(&light.main_worktree, base_override)?;
    Ok((
        RepoContext {
            git_common_dir: light.git_common_dir,
            main_worktree: light.main_worktree,
            main_is_bare: light.main_is_bare,
            base_branch,
            base_ref,
        },
        worktrees,
    ))
}

/// Parse `git worktree list --porcelain -z` (NUL-terminated) output into structured entries.
/// Preserves spaces, trailing whitespace, and newlines in worktree paths safely.
pub fn parse_worktree_porcelain_z(output: &[u8]) -> Vec<RawWorktree> {
    let mut entries = Vec::new();
    let mut current: Option<RawWorktree> = None;

    let flush = |entries: &mut Vec<RawWorktree>, current: &mut Option<RawWorktree>| {
        if let Some(mut wt) = current.take() {
            wt.path = normalize_path(&wt.path);
            if entries.is_empty() {
                wt.is_main = true;
            }
            entries.push(wt);
        }
    };

    for record in output.split(|&b| b == 0) {
        if record.is_empty() {
            flush(&mut entries, &mut current);
            continue;
        }
        if let Some(path_bytes) = record.strip_prefix(b"worktree ") {
            flush(&mut entries, &mut current);
            current = Some(RawWorktree {
                path: path_from_bytes(path_bytes),
                head_oid: String::new(),
                branch: None,
                detached: false,
                bare: false,
                locked: false,
                lock_reason: None,
                prunable: false,
                prunable_reason: None,
                is_main: false,
            });
            continue;
        }
        let Some(wt) = current.as_mut() else {
            continue;
        };
        if let Some(head) = record.strip_prefix(b"HEAD ") {
            wt.head_oid = String::from_utf8_lossy(head).trim().to_owned();
        } else if let Some(branch) = record.strip_prefix(b"branch ") {
            let branch_str = String::from_utf8_lossy(branch);
            wt.branch = Some(
                branch_str
                    .strip_prefix("refs/heads/")
                    .unwrap_or(&branch_str)
                    .to_owned(),
            );
        } else if record == b"detached" {
            wt.detached = true;
        } else if record == b"bare" {
            wt.bare = true;
        } else if record == b"locked" {
            wt.locked = true;
        } else if let Some(reason) = record.strip_prefix(b"locked ") {
            wt.locked = true;
            wt.lock_reason = Some(String::from_utf8_lossy(reason).into_owned());
        } else if record == b"prunable" {
            wt.prunable = true;
        } else if let Some(reason) = record.strip_prefix(b"prunable ") {
            wt.prunable = true;
            wt.prunable_reason = Some(String::from_utf8_lossy(reason).into_owned());
        }
    }
    flush(&mut entries, &mut current);
    entries
}

fn ref_exists(repo: &Path, git_ref: &str) -> bool {
    if git_ref.is_empty() || git_ref.starts_with('-') {
        return false;
    }
    let commit_spec = format!("{git_ref}^{{commit}}");
    run_git(
        repo,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            &commit_spec,
        ],
    )
    .map(|o| o.status.success())
    .unwrap_or(false)
}

fn resolve_base(main_worktree: &Path, base_override: Option<&str>) -> Result<(String, String)> {
    if let Some(requested) = base_override {
        if requested.is_empty() || requested.starts_with('-') {
            bail!("invalid --base ref `{requested}`");
        }
        if ref_exists(main_worktree, requested) {
            let branch = requested
                .strip_prefix("origin/")
                .unwrap_or(requested)
                .to_owned();
            return Ok((branch, requested.to_owned()));
        }
        let origin_ref = format!("origin/{requested}");
        if ref_exists(main_worktree, &origin_ref) {
            return Ok((requested.to_owned(), origin_ref));
        }
        bail!("cannot resolve base ref `{requested}`");
    }

    if let Ok(sym) = run_git_stdout(
        main_worktree,
        &["symbolic-ref", "-q", "--short", "refs/remotes/origin/HEAD"],
    ) && let Some(branch) = sym.strip_prefix("origin/")
        && !branch.is_empty()
        && !branch.starts_with('-')
        && ref_exists(main_worktree, &sym)
    {
        return Ok((branch.to_owned(), sym));
    }

    for (branch, git_ref) in [
        ("main", "origin/main"),
        ("master", "origin/master"),
        ("main", "main"),
        ("master", "master"),
    ] {
        if ref_exists(main_worktree, git_ref) {
            return Ok((branch.to_owned(), git_ref.to_owned()));
        }
    }

    // Fallback to HEAD of the main worktree when no main/master exists yet.
    let current = run_git_stdout(main_worktree, &["symbolic-ref", "--short", "HEAD"])
        .unwrap_or_else(|_| "HEAD".to_owned());
    Ok((current.clone(), current))
}

/// Resolve the per-worktree gitdir (`.git` directory for main, or `gitdir:` target
/// for linked worktrees).
pub fn worktree_git_dir(worktree_path: &Path) -> Option<PathBuf> {
    if !worktree_path.is_dir() {
        return None;
    }
    let dot_git = worktree_path.join(".git");
    if let Ok(meta) = fs::symlink_metadata(&dot_git) {
        if meta.file_type().is_dir() {
            return Some(dot_git);
        }
        if meta.file_type().is_file()
            && meta.len() <= 4096
            && let Ok(content) = fs::read_to_string(&dot_git)
            && let Some(raw_target) = content.trim().strip_prefix("gitdir:")
        {
            let target = PathBuf::from(raw_target.trim());
            let resolved = if target.is_absolute() {
                target
            } else {
                worktree_path.join(target)
            };
            return Some(normalize_path(&resolved));
        }
    }
    run_git_stdout(worktree_path, &["rev-parse", "--git-dir"])
        .ok()
        .map(|raw| {
            let p = PathBuf::from(raw);
            if p.is_absolute() {
                normalize_path(&p)
            } else {
                normalize_path(&worktree_path.join(p))
            }
        })
}

/// Returns `true` if the per-worktree gitdir indicates an in-progress git operation
/// (`rebase`, `merge`, `cherry-pick`, `revert`, or `bisect`).
pub fn has_git_op_in_progress(worktree_path: &Path) -> bool {
    const MARKERS: &[&str] = &[
        "rebase-merge",
        "rebase-apply",
        "MERGE_HEAD",
        "CHERRY_PICK_HEAD",
        "REVERT_HEAD",
        "BISECT_LOG",
    ];
    let Some(git_dir) = worktree_git_dir(worktree_path) else {
        return false;
    };
    MARKERS
        .iter()
        .any(|m| fs::symlink_metadata(git_dir.join(m)).is_ok())
}

/// Returns `true` if the worktree has modified, staged, or untracked files.
pub fn is_worktree_dirty(worktree_path: &Path) -> Result<bool> {
    if !worktree_path.is_dir() {
        return Ok(false);
    }
    let out = run_git(
        worktree_path,
        &["status", "--porcelain=v1", "--untracked-files=normal"],
    )?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        bail!("git status failed in {}: {stderr}", worktree_path.display());
    }
    Ok(!out.stdout.is_empty())
}

/// Returns `true` if the worktree has local commits not yet pushed to its remote
/// (and not already merged into the base branch).
pub fn is_worktree_unpushed(
    main_worktree: &Path,
    wt: &RawWorktree,
    merge_state: &MergeState,
) -> bool {
    if wt.bare || merge_state.is_merged() || matches!(merge_state, MergeState::DefaultBranch) {
        return false;
    }
    if !wt.path.is_dir() || wt.head_oid.is_empty() {
        return false;
    }

    if let Some(ref branch) = wt.branch {
        // Check configured upstream first.
        if let Ok(upstream) = run_git_stdout(
            &wt.path,
            &["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"],
        ) && !upstream.is_empty()
        {
            return rev_count_ahead(main_worktree, &upstream, &wt.head_oid) > 0;
        }
        // Fallback to origin/<branch> if it exists.
        let origin_branch = format!("refs/remotes/origin/{branch}");
        if ref_exists(main_worktree, &origin_branch) {
            return rev_count_ahead(main_worktree, &origin_branch, &wt.head_oid) > 0;
        }
        // Local-only branch with no remote tracking ref and not merged.
        return true;
    }

    // Detached HEAD not merged into base -> treat as unpushed to stay safe.
    true
}

fn rev_count_ahead(repo: &Path, base_ref: &str, head_oid: &str) -> u64 {
    if base_ref.is_empty()
        || base_ref.starts_with('-')
        || head_oid.is_empty()
        || head_oid.starts_with('-')
    {
        return 1;
    }
    let range = format!("{base_ref}..{head_oid}");
    run_git_stdout(
        repo,
        &["rev-list", "--count", "--end-of-options", &range, "--"],
    )
    .ok()
    .and_then(|s| s.parse::<u64>().ok())
    .unwrap_or(1)
}

fn is_valid_github_slug_part(s: &str) -> bool {
    !s.is_empty()
        && !s.starts_with('-')
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Extract `owner/repo` from a GitHub `origin` remote URL (HTTPS or SSH).
pub fn parse_github_owner_repo(remote_url: &str) -> Option<String> {
    let trimmed = remote_url.trim().trim_end_matches('/');
    let path = if let Some(rest) = trimmed.strip_prefix("git@github.com:") {
        rest
    } else if let Some(rest) = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .or_else(|| trimmed.strip_prefix("ssh://"))
    {
        match rest.split_once('/') {
            Some((authority, path)) => {
                let host = authority
                    .rsplit_once('@')
                    .map(|(_, h)| h)
                    .unwrap_or(authority);
                let host_no_port = host.split_once(':').map(|(h, _)| h).unwrap_or(host);
                if !host_no_port.eq_ignore_ascii_case("github.com") {
                    return None;
                }
                path
            }
            None => return None,
        }
    } else {
        return None;
    };

    let clean = path.strip_suffix(".git").unwrap_or(path).trim_matches('/');
    let (owner, repo) = clean.split_once('/')?;
    if repo.contains('/') {
        return None;
    }
    if !is_valid_github_slug_part(owner) || !is_valid_github_slug_part(repo) {
        return None;
    }
    Some(format!("{owner}/{repo}"))
}

fn origin_github_repo(repo_dir: &Path) -> Option<String> {
    let url = run_git_stdout(repo_dir, &["remote", "get-url", "origin"]).ok()?;
    parse_github_owner_repo(&url)
}

/// Build the argument vector for `gh pr list` pinned to `base_branch` (and
/// `--repo <owner/repo>` when available).
pub fn build_gh_pr_list_args(base_branch: &str, github_repo: Option<&str>) -> Option<Vec<String>> {
    if base_branch.is_empty() || base_branch.starts_with('-') {
        return None;
    }
    let mut args = vec![
        "pr".to_owned(),
        "list".to_owned(),
        "--state".to_owned(),
        "merged".to_owned(),
        "--base".to_owned(),
        base_branch.to_owned(),
        "--limit".to_owned(),
        "100".to_owned(),
        "--json".to_owned(),
        "number,headRefName,headRefOid,baseRefName,url".to_owned(),
    ];
    if let Some(slug) = github_repo
        && !slug.is_empty()
        && !slug.starts_with('-')
    {
        args.push("--repo".to_owned());
        args.push(slug.to_owned());
    }
    Some(args)
}

/// Parse `gh pr list --json number,headRefName,headRefOid,baseRefName,url` output,
/// retaining ONLY PRs whose `baseRefName` exactly matches `expected_base`.
pub fn parse_merged_prs_json(
    raw: &[u8],
    expected_base: &str,
) -> HashMap<(String, String), MergedPrInfo> {
    let mut map = HashMap::new();
    let Ok(prs) = serde_json::from_slice::<Vec<GhMergedPr>>(raw) else {
        return map;
    };
    for pr in prs {
        if pr.base_ref_name != expected_base {
            continue;
        }
        map.insert(
            (pr.head_ref_name, pr.head_ref_oid),
            MergedPrInfo {
                number: pr.number,
                url: pr.url,
                base_ref_name: pr.base_ref_name,
            },
        );
    }
    map
}

/// Fetch recently merged PRs targeting `base_branch` from GitHub in a single batched `gh` call.
/// Returns a map keyed by `(headRefName, headRefOid)` -> [`MergedPrInfo`].
pub fn fetch_merged_prs_via_gh(
    main_worktree: &Path,
    base_branch: &str,
) -> HashMap<(String, String), MergedPrInfo> {
    let github_repo = origin_github_repo(main_worktree);
    let Some(args) = build_gh_pr_list_args(base_branch, github_repo.as_deref()) else {
        return HashMap::new();
    };
    let Ok(out) = Command::new("gh")
        .args(&args)
        .current_dir(main_worktree)
        .stdin(Stdio::null())
        .output()
    else {
        return HashMap::new();
    };
    if !out.status.success() {
        return HashMap::new();
    }
    parse_merged_prs_json(&out.stdout, base_branch)
}

/// Classify whether `wt` has merged into `repo.base_ref` (via ancestry, read-only local
/// squash-merge patch-id equivalence, or an exact-OID merged GitHub PR into `repo.base_branch`).
pub fn classify_merge_state(
    repo: &RepoContext,
    wt: &RawWorktree,
    merged_prs: &HashMap<(String, String), MergedPrInfo>,
) -> MergeState {
    if wt.bare || wt.head_oid.is_empty() {
        return MergeState::Unknown;
    }
    if wt.branch.as_deref() == Some(repo.base_branch.as_str()) {
        return MergeState::DefaultBranch;
    }

    // 1. Direct ancestor check (fast-forward, merge commit, or rebase).
    if !wt.head_oid.starts_with('-')
        && !repo.base_ref.starts_with('-')
        && let Ok(out) = run_git(
            &repo.main_worktree,
            &[
                "merge-base",
                "--is-ancestor",
                "--",
                &wt.head_oid,
                &repo.base_ref,
            ],
        )
        && out.status.success()
    {
        return MergeState::MergedAncestor;
    }

    // 2. Strictly read-only local squash-merge detection via `git patch-id --stable`.
    if is_squash_merged_locally(&repo.main_worktree, &repo.base_ref, &wt.head_oid) {
        return MergeState::MergedPatchEquivalent;
    }

    // 3. Exact (branch, head_oid) match against merged GitHub PRs targeting `repo.base_branch`.
    if let Some(ref branch) = wt.branch
        && let Some(pr) = merged_prs.get(&(branch.clone(), wt.head_oid.clone()))
        && pr.base_ref_name == repo.base_branch
    {
        return MergeState::MergedPr {
            number: pr.number,
            url: pr.url.clone(),
        };
    }

    MergeState::NotMerged
}

fn run_git_patch_ids(repo_dir: &Path, git_args: &[&str]) -> Option<Vec<String>> {
    let mut producer = Command::new("git")
        .arg("-C")
        .arg(repo_dir)
        .args(git_args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let producer_stdout = producer.stdout.take()?;

    let patch_id_res = Command::new("git")
        .args(["patch-id", "--stable"])
        .stdin(Stdio::from(producer_stdout))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output();

    let producer_status = producer.wait().ok();
    let patch_id_out = patch_id_res.ok()?;
    if !producer_status.is_some_and(|s| s.success()) || !patch_id_out.status.success() {
        return None;
    }

    let text = String::from_utf8_lossy(&patch_id_out.stdout);
    let ids = text
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|id| !id.is_empty() && !id.chars().all(|c| c == '0'))
        .map(ToOwned::to_owned)
        .collect();
    Some(ids)
}

/// Strictly read-only squash-merge detection: computes `git patch-id --stable` of
/// `git diff <mb> <head>` and compares against `git log --no-merges --patch <mb>..<base>`
/// without writing any objects to `.git/objects/`.
fn is_squash_merged_locally(main_worktree: &Path, base_ref: &str, head_oid: &str) -> bool {
    if base_ref.is_empty()
        || base_ref.starts_with('-')
        || head_oid.is_empty()
        || head_oid.starts_with('-')
    {
        return false;
    }
    let Ok(merge_base) = run_git_stdout(main_worktree, &["merge-base", "--", base_ref, head_oid])
    else {
        return false;
    };
    if merge_base.is_empty() || merge_base == head_oid {
        return false;
    }

    let Some(branch_ids) = run_git_patch_ids(
        main_worktree,
        &[
            "-c",
            "diff.noprefix=false",
            "-c",
            "diff.mnemonicPrefix=false",
            "diff",
            "--no-ext-diff",
            "--no-color",
            "--binary",
            "--end-of-options",
            &merge_base,
            head_oid,
            "--",
        ],
    ) else {
        return false;
    };
    let [branch_patch_id] = branch_ids.as_slice() else {
        return false;
    };

    let range = format!("{merge_base}..{base_ref}");
    let Some(base_ids) = run_git_patch_ids(
        main_worktree,
        &[
            "-c",
            "diff.noprefix=false",
            "-c",
            "diff.mnemonicPrefix=false",
            "log",
            "--no-merges",
            "--patch",
            "--no-ext-diff",
            "--no-color",
            "--binary",
            "--end-of-options",
            &range,
            "--",
        ],
    ) else {
        return false;
    };

    base_ids.iter().any(|id| id == branch_patch_id)
}

/// Sum actual on-disk bytes under `root`, deduplicating hardlinked inodes and
/// never following symlinks.
pub fn dir_disk_bytes(root: &Path) -> u64 {
    dir_disk_bytes_excluding(root, &[])
}

/// Sum actual on-disk bytes under `root`, skipping any nested worktree roots in
/// `exclude_roots`, deduplicating hardlinked inodes, and never following symlinks.
pub fn dir_disk_bytes_excluding(root: &Path, exclude_roots: &[PathBuf]) -> u64 {
    let excluded: HashSet<PathBuf> = exclude_roots
        .iter()
        .filter(|ex| *ex != root && path_is_within(ex, root))
        .cloned()
        .collect();

    let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();
    let mut total = 0u64;
    let mut stack = vec![root.to_path_buf()];

    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if excluded.contains(&path) {
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            #[cfg(unix)]
            {
                let key = (meta.dev(), meta.ino());
                if !seen_inodes.insert(key) {
                    continue;
                }
            }
            if meta.file_type().is_dir() {
                stack.push(path);
            } else {
                #[cfg(unix)]
                let bytes = {
                    // `st_blocks` is in 512-byte units on Linux/Unix.
                    let blocks_bytes = meta.blocks().saturating_mul(512);
                    if blocks_bytes > 0 {
                        blocks_bytes
                    } else {
                        meta.len()
                    }
                };
                #[cfg(not(unix))]
                let bytes = meta.len();
                total = total.saturating_add(bytes);
            }
        }
    }
    total
}

/// Immediately prune missing worktree admin entries in the repository.
pub fn git_worktree_prune(main_worktree: &Path) -> Result<()> {
    run_git_stdout(main_worktree, &["worktree", "prune", "--expire", "now"])?;
    Ok(())
}

/// Delete a local branch after its worktree has been trashed.
pub fn git_delete_branch(main_worktree: &Path, branch: &str) -> Result<()> {
    if branch.is_empty() || branch.starts_with('-') {
        bail!("invalid branch name `{branch}`");
    }
    run_git_stdout(main_worktree, &["branch", "-D", "--", branch])?;
    Ok(())
}

fn is_valid_oid(oid: &str) -> bool {
    (4..=64).contains(&oid.len()) && oid.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Re-register a trashed worktree directory back at `original_path` in O(1) via
/// `git worktree add --no-checkout` + `.git` file swap + atomic `rename(2)`,
/// preserving `target/` and all ignored/untracked files without copying.
/// Rolls back all worktree, branch, and file mutations on any error.
pub fn git_restore_worktree(
    main_worktree: &Path,
    original_path: &Path,
    trash_worktree_path: &Path,
    branch: Option<&str>,
    head_oid: &str,
) -> Result<()> {
    if !is_valid_oid(head_oid) {
        bail!("invalid commit oid `{head_oid}`");
    }
    if let Some(b) = branch
        && (b.is_empty() || b.starts_with('-'))
    {
        bail!("invalid branch name `{b}`");
    }

    // Use `symlink_metadata` so dangling symlinks at `original_path` are caught too.
    match fs::symlink_metadata(original_path) {
        Ok(_) => bail!(
            "cannot restore worktree: destination {} already exists",
            original_path.display()
        ),
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err).with_context(|| {
                format!("inspect restore destination {}", original_path.display())
            });
        }
    }

    let trash_meta = fs::symlink_metadata(trash_worktree_path).with_context(|| {
        format!(
            "trashed worktree directory missing at {}",
            trash_worktree_path.display()
        )
    })?;
    if trash_meta.file_type().is_symlink() || !trash_meta.file_type().is_dir() {
        bail!(
            "trashed worktree path {} is not a regular directory",
            trash_worktree_path.display()
        );
    }

    let parent = original_path.parent().ok_or_else(|| {
        anyhow!(
            "cannot determine parent directory for {}",
            original_path.display()
        )
    })?;

    // Verify same-filesystem (`st_dev`) upfront before mutating git or creating dirs.
    #[cfg(unix)]
    {
        let mut probe = parent;
        while !probe.exists() {
            let Some(up) = probe.parent() else {
                break;
            };
            probe = up;
        }
        let probe_meta = fs::metadata(probe)
            .with_context(|| format!("inspect restore parent filesystem {}", probe.display()))?;
        if probe_meta.dev() != trash_meta.dev() {
            bail!(
                "cannot restore worktree atomically across filesystems ({} vs {})",
                trash_worktree_path.display(),
                original_path.display()
            );
        }
    }

    fs::create_dir_all(parent)
        .with_context(|| format!("create parent dir {}", parent.display()))?;

    #[cfg(unix)]
    {
        let parent_meta = fs::metadata(parent)
            .with_context(|| format!("inspect restore parent dir {}", parent.display()))?;
        if parent_meta.dev() != trash_meta.dev() {
            bail!(
                "cannot restore worktree atomically across filesystems ({} vs {})",
                trash_worktree_path.display(),
                original_path.display()
            );
        }
    }

    let orig_str = original_path
        .to_str()
        .ok_or_else(|| anyhow!("non-UTF-8 worktree path {}", original_path.display()))?;

    // Inspect trashed `.git` upfront before registering a new worktree in git.
    let trashed_git_file = trash_worktree_path.join(".git");
    let saved_trashed_git: Option<Vec<u8>> = match fs::symlink_metadata(&trashed_git_file) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                bail!(
                    "trashed worktree .git entry at {} is not a regular file",
                    trashed_git_file.display()
                );
            }
            Some(
                fs::read(&trashed_git_file)
                    .with_context(|| format!("read {}", trashed_git_file.display()))?,
            )
        }
        Err(err) if err.kind() == ErrorKind::NotFound => None,
        Err(err) => {
            return Err(err).with_context(|| format!("inspect {}", trashed_git_file.display()));
        }
    };

    // Choose how to attach git's branch/HEAD metadata without clobbering a moved branch.
    let mut created_branch: Option<&str> = None;
    let add_args: Vec<String> = match branch {
        Some(b) => {
            let full_ref = format!("refs/heads/{b}");
            if let Ok(existing_oid) = run_git_stdout(
                main_worktree,
                &["rev-parse", "--verify", "--end-of-options", &full_ref],
            ) {
                if existing_oid == head_oid {
                    vec![
                        "worktree".into(),
                        "add".into(),
                        "--no-checkout".into(),
                        "--".into(),
                        orig_str.into(),
                        b.into(),
                    ]
                } else {
                    vec![
                        "worktree".into(),
                        "add".into(),
                        "--no-checkout".into(),
                        "--detach".into(),
                        "--".into(),
                        orig_str.into(),
                        head_oid.into(),
                    ]
                }
            } else {
                created_branch = Some(b);
                vec![
                    "worktree".into(),
                    "add".into(),
                    "--no-checkout".into(),
                    "-b".into(),
                    b.into(),
                    "--".into(),
                    orig_str.into(),
                    head_oid.into(),
                ]
            }
        }
        None => vec![
            "worktree".into(),
            "add".into(),
            "--no-checkout".into(),
            "--detach".into(),
            "--".into(),
            orig_str.into(),
            head_oid.into(),
        ],
    };
    let arg_refs: Vec<&str> = add_args.iter().map(String::as_str).collect();
    run_git_stdout(main_worktree, &arg_refs)?;

    let mut replaced_trashed_git = false;
    let mut moved_to_original = false;

    let restore_result: Result<()> = (|| {
        let fresh_git_file = original_path.join(".git");
        if saved_trashed_git.is_some() {
            fs::remove_file(&trashed_git_file)
                .with_context(|| format!("remove stale {}", trashed_git_file.display()))?;
        }
        fs::rename(&fresh_git_file, &trashed_git_file).with_context(|| {
            format!(
                "move {} -> {}",
                fresh_git_file.display(),
                trashed_git_file.display()
            )
        })?;
        replaced_trashed_git = true;

        fs::remove_dir(original_path)
            .with_context(|| format!("remove empty placeholder {}", original_path.display()))?;
        fs::rename(trash_worktree_path, original_path).with_context(|| {
            format!(
                "rename {} -> {}",
                trash_worktree_path.display(),
                original_path.display()
            )
        })?;
        moved_to_original = true;

        // Refresh the git index against HEAD without modifying working tree files.
        run_git_stdout(original_path, &["reset", "--quiet"])?;
        Ok(())
    })();

    if let Err(err) = restore_result {
        if moved_to_original {
            let _ = fs::rename(original_path, trash_worktree_path);
        } else if fs::symlink_metadata(original_path).is_ok() {
            let _ = fs::remove_dir_all(original_path);
        }
        if replaced_trashed_git {
            match saved_trashed_git {
                Some(ref bytes) => {
                    let _ = fs::write(&trashed_git_file, bytes);
                }
                None => {
                    let _ = fs::remove_file(&trashed_git_file);
                }
            }
        }
        let _ = git_worktree_prune(main_worktree);
        if let Some(b) = created_branch {
            let _ = git_delete_branch(main_worktree, b);
        }
        return Err(err);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git(dir: &Path, args: &[&str]) -> String {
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
            "git {:?} failed:\nstdout: {}\nstderr: {}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    #[test]
    fn parses_worktree_porcelain_z_with_spaces_trailing_whitespace_and_bare() {
        let sample = b"worktree /repo/bare.git\0bare\0\0\
worktree /repo/.worktrees/feat with spaces \0HEAD 2222222222222222222222222222222222222222\0branch refs/heads/feat/a\0locked active migration\0\0\
worktree /repo/.worktrees/line1\nline2\0HEAD 3333333333333333333333333333333333333333\0detached\0prunable gitdir file points to non-existent location\0\0";

        let list = parse_worktree_porcelain_z(sample);
        assert_eq!(list.len(), 3);
        assert!(list[0].is_main);
        assert!(list[0].bare);
        assert!(!list[1].is_main);
        assert_eq!(
            list[1].path,
            PathBuf::from("/repo/.worktrees/feat with spaces ")
        );
        assert_eq!(list[1].branch.as_deref(), Some("feat/a"));
        assert!(list[1].locked);
        assert_eq!(list[1].lock_reason.as_deref(), Some("active migration"));
        assert_eq!(list[2].path, PathBuf::from("/repo/.worktrees/line1\nline2"));
        assert!(list[2].detached);
        assert!(list[2].prunable);
    }

    #[test]
    fn parse_github_owner_repo_handles_https_ssh_and_rejects_invalid() {
        assert_eq!(
            parse_github_owner_repo("https://github.com/example/order-up.git").as_deref(),
            Some("example/order-up")
        );
        assert_eq!(
            parse_github_owner_repo("https://x-access-token@github.com/example/order-up/")
                .as_deref(),
            Some("example/order-up")
        );
        assert_eq!(
            parse_github_owner_repo("git@github.com:example/order-up.git").as_deref(),
            Some("example/order-up")
        );
        assert_eq!(
            parse_github_owner_repo("ssh://git@github.com/example/order-up.git").as_deref(),
            Some("example/order-up")
        );
        assert_eq!(parse_github_owner_repo("https://gitlab.com/a/b.git"), None);
        assert_eq!(
            parse_github_owner_repo("https://github.com/-bad/repo.git"),
            None
        );
        assert_eq!(parse_github_owner_repo("/local/path/repo"), None);
    }

    #[test]
    fn build_gh_pr_list_args_includes_base_and_repo_and_base_ref_name() {
        let args = build_gh_pr_list_args("main", Some("example/order-up")).unwrap();
        assert!(args.windows(2).any(|w| w == ["--base", "main"]));
        assert!(args.windows(2).any(|w| w == ["--repo", "example/order-up"]));
        let json_idx = args.iter().position(|a| a == "--json").unwrap();
        assert!(args[json_idx + 1].contains("baseRefName"));

        assert!(build_gh_pr_list_args("--evil", Some("example/order-up")).is_none());
    }

    #[test]
    fn merged_pr_requires_matching_base_ref_name() {
        let raw = br#"[
            {"number": 10, "headRefName": "feat/child", "headRefOid": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "baseRefName": "feat/parent", "url": "https://github.com/o/r/pull/10"},
            {"number": 11, "headRefName": "feat/landed", "headRefOid": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "baseRefName": "main", "url": "https://github.com/o/r/pull/11"}
        ]"#;
        let parsed = parse_merged_prs_json(raw, "main");
        assert!(!parsed.contains_key(&(
            "feat/child".into(),
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()
        )));
        assert!(parsed.contains_key(&(
            "feat/landed".into(),
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()
        )));

        // Even if a mismatched MergedPrInfo is passed directly to classify_merge_state,
        // it must NOT report MergedPr when base_ref_name != repo.base_branch.
        let td = tempfile::tempdir().unwrap();
        let main = td.path().join("main");
        fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-q", "-b", "main"]);
        git(&main, &["config", "commit.gpgsign", "false"]);
        fs::write(main.join("a.txt"), "base\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "init"]);
        git(&main, &["checkout", "-q", "-b", "feat/child"]);
        fs::write(main.join("b.txt"), "child\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "child"]);
        let child_oid = git(&main, &["rev-parse", "HEAD"]);
        git(&main, &["checkout", "-q", "main"]);

        let repo = RepoContext {
            git_common_dir: main.join(".git"),
            main_worktree: main.clone(),
            main_is_bare: false,
            base_branch: "main".into(),
            base_ref: "main".into(),
        };
        let wt = RawWorktree {
            path: main.clone(),
            head_oid: child_oid.clone(),
            branch: Some("feat/child".into()),
            detached: false,
            bare: false,
            locked: false,
            lock_reason: None,
            prunable: false,
            prunable_reason: None,
            is_main: false,
        };

        let mut stacked_prs = HashMap::new();
        stacked_prs.insert(
            ("feat/child".into(), child_oid.clone()),
            MergedPrInfo {
                number: 10,
                url: "https://github.com/o/r/pull/10".into(),
                base_ref_name: "feat/parent".into(),
            },
        );
        assert_eq!(
            classify_merge_state(&repo, &wt, &stacked_prs),
            MergeState::NotMerged
        );

        let mut main_prs = HashMap::new();
        main_prs.insert(
            ("feat/child".into(), child_oid),
            MergedPrInfo {
                number: 12,
                url: "https://github.com/o/r/pull/12".into(),
                base_ref_name: "main".into(),
            },
        );
        assert_eq!(
            classify_merge_state(&repo, &wt, &main_prs),
            MergeState::MergedPr {
                number: 12,
                url: "https://github.com/o/r/pull/12".into(),
            }
        );
    }

    #[test]
    fn resolve_base_rejects_flag_like_override() {
        let td = tempfile::tempdir().unwrap();
        let main = td.path().join("main");
        fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-q", "-b", "main"]);
        git(&main, &["config", "commit.gpgsign", "false"]);
        fs::write(main.join("a"), "1\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "init"]);

        assert!(resolve_base(&main, Some("--all")).is_err());
        assert!(resolve_base(&main, Some("")).is_err());
    }

    fn collect_object_files(git_dir: &Path) -> HashSet<PathBuf> {
        let obj_root = git_dir.join("objects");
        let mut files = HashSet::new();
        let mut stack = vec![obj_root.clone()];
        while let Some(dir) = stack.pop() {
            if let Ok(entries) = fs::read_dir(&dir) {
                for e in entries.flatten() {
                    let p = e.path();
                    if p.is_dir() {
                        stack.push(p);
                    } else if let Ok(rel) = p.strip_prefix(&obj_root) {
                        files.insert(rel.to_path_buf());
                    }
                }
            }
        }
        files
    }

    #[test]
    fn squash_merge_check_is_read_only_and_writes_no_git_objects() {
        let td = tempfile::tempdir().unwrap();
        let main = td.path().join("main");
        fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-q", "-b", "main"]);
        git(&main, &["config", "commit.gpgsign", "false"]);
        fs::write(main.join("base.txt"), "base\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "init"]);

        git(&main, &["checkout", "-q", "-b", "feat/squash"]);
        fs::write(main.join("feature.txt"), "part 1\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "part 1"]);
        fs::write(main.join("feature.txt"), "part 2\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "part 2"]);
        let squash_oid = git(&main, &["rev-parse", "HEAD"]);

        git(&main, &["checkout", "-q", "main"]);
        git(&main, &["checkout", "-q", "-b", "feat/open"]);
        fs::write(main.join("open.txt"), "wip\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "open"]);
        let open_oid = git(&main, &["rev-parse", "HEAD"]);

        git(&main, &["checkout", "-q", "main"]);
        fs::write(main.join("other.txt"), "main moved\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "main move"]);
        git(&main, &["merge", "-q", "--squash", "feat/squash"]);
        git(&main, &["commit", "-q", "-m", "feat: squashed"]);

        let objects_before = collect_object_files(&main.join(".git"));

        let repo = RepoContext {
            git_common_dir: main.join(".git"),
            main_worktree: main.clone(),
            main_is_bare: false,
            base_branch: "main".into(),
            base_ref: "main".into(),
        };
        let empty = HashMap::new();

        let wt_squash = RawWorktree {
            path: main.clone(),
            head_oid: squash_oid,
            branch: Some("feat/squash".into()),
            detached: false,
            bare: false,
            locked: false,
            lock_reason: None,
            prunable: false,
            prunable_reason: None,
            is_main: false,
        };
        assert_eq!(
            classify_merge_state(&repo, &wt_squash, &empty),
            MergeState::MergedPatchEquivalent
        );

        let wt_open = RawWorktree {
            head_oid: open_oid,
            branch: Some("feat/open".into()),
            ..wt_squash
        };
        assert_eq!(
            classify_merge_state(&repo, &wt_open, &empty),
            MergeState::NotMerged
        );

        let objects_after = collect_object_files(&main.join(".git"));
        assert_eq!(
            objects_before, objects_after,
            "is_squash_merged_locally must never write objects into .git/objects"
        );
    }

    #[test]
    fn detects_in_progress_git_operations_in_linked_worktree() {
        let td = tempfile::tempdir().unwrap();
        let main = td.path().join("main");
        fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-q", "-b", "main"]);
        git(&main, &["config", "commit.gpgsign", "false"]);
        fs::write(main.join("a.txt"), "1\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "init"]);

        let wt = td.path().join("wt-op");
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/op",
                wt.to_str().unwrap(),
                "main",
            ],
        );
        assert!(!has_git_op_in_progress(&wt));

        let wt_gitdir = worktree_git_dir(&wt).expect("resolve linked worktree gitdir");
        for marker in [
            "rebase-merge",
            "rebase-apply",
            "MERGE_HEAD",
            "CHERRY_PICK_HEAD",
            "REVERT_HEAD",
            "BISECT_LOG",
        ] {
            let p = wt_gitdir.join(marker);
            if marker.starts_with("rebase-") {
                fs::create_dir_all(&p).unwrap();
            } else {
                fs::write(&p, "marker\n").unwrap();
            }
            assert!(
                has_git_op_in_progress(&wt),
                "expected has_git_op_in_progress for {marker}"
            );
            if marker.starts_with("rebase-") {
                fs::remove_dir_all(&p).unwrap();
            } else {
                fs::remove_file(&p).unwrap();
            }
        }
        assert!(!has_git_op_in_progress(&wt));
    }

    #[cfg(unix)]
    #[test]
    fn git_restore_worktree_rejects_dangling_symlink_and_rolls_back_on_error() {
        use std::os::unix::fs::symlink;

        let td = tempfile::tempdir().unwrap();
        let main = td.path().join("main");
        fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-q", "-b", "main"]);
        git(&main, &["config", "commit.gpgsign", "false"]);
        fs::write(main.join("a.txt"), "1\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "init"]);
        let head = git(&main, &["rev-parse", "HEAD"]);

        let trash_wt = td.path().join(".order-up-trash/wt-1/worktree");
        fs::create_dir_all(&trash_wt).unwrap();
        fs::write(trash_wt.join("a.txt"), "1\n").unwrap();

        // 1. Dangling symlink at original_path must be rejected cleanly.
        let dangling_dest = td.path().join("wt-dangling");
        symlink(td.path().join("does-not-exist"), &dangling_dest).unwrap();
        let err = git_restore_worktree(
            &main,
            &dangling_dest,
            &trash_wt,
            Some("feat/dangling"),
            &head,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("already exists"),
            "unexpected error for dangling symlink: {err}"
        );
        assert!(trash_wt.is_dir());

        // 2. Failure mid-restore (invalid commit oid / corrupt trash .git dir) must roll back
        // worktree registration and newly created branch cleanly.
        let bad_dest = td.path().join("wt-rollback");
        let trash_wt_bad = td.path().join(".order-up-trash/wt-2/worktree");
        fs::create_dir_all(trash_wt_bad.join(".git")).unwrap();
        let err = git_restore_worktree(
            &main,
            &bad_dest,
            &trash_wt_bad,
            Some("feat/rollback-dir-git"),
            &head,
        )
        .unwrap_err();
        assert!(err.to_string().contains("not a regular file"), "{err}");
        assert!(!bad_dest.exists());
        assert!(!ref_exists(&main, "refs/heads/feat/rollback-dir-git"));

        // 3. Force a failure AFTER `git worktree add` (after `.git` swap fails or reset fails)
        // by passing a nonexistent commit-less index scenario: make trash_wt_ro read-only so
        // `fs::rename(fresh_git_file, trashed_git_file)` fails after `git worktree add` created
        // both the worktree registration and the new branch `feat/rollback-post-add`.
        use std::os::unix::fs::PermissionsExt;
        let ro_dest = td.path().join("wt-post-add-rollback");
        let trash_wt_ro = td.path().join(".order-up-trash/wt-3/worktree");
        fs::create_dir_all(&trash_wt_ro).unwrap();
        fs::write(trash_wt_ro.join("kept.txt"), "still here").unwrap();
        fs::set_permissions(&trash_wt_ro, fs::Permissions::from_mode(0o555)).unwrap();

        let res = git_restore_worktree(
            &main,
            &ro_dest,
            &trash_wt_ro,
            Some("feat/rollback-post-add"),
            &head,
        );
        // Restore writable perms before assertions so tempdir cleanup always succeeds.
        fs::set_permissions(&trash_wt_ro, fs::Permissions::from_mode(0o755)).unwrap();

        assert!(
            res.is_err(),
            "expected failure renaming .git into read-only dir"
        );
        assert!(
            fs::symlink_metadata(&ro_dest).is_err(),
            "placeholder dir must be removed on rollback"
        );
        assert!(
            !ref_exists(&main, "refs/heads/feat/rollback-post-add"),
            "newly created branch must be deleted on rollback"
        );
        let remaining_wts = list_raw_worktrees(&main).unwrap();
        assert_eq!(
            remaining_wts.len(),
            1,
            "worktree registration must be pruned on rollback: {remaining_wts:?}"
        );
        assert_eq!(
            fs::read_to_string(trash_wt_ro.join("kept.txt")).unwrap(),
            "still here"
        );
    }

    #[test]
    fn dir_disk_bytes_skips_nested_worktree_roots() {
        let td = tempfile::tempdir().unwrap();
        let root = normalize_path(td.path());
        let nested = root.join(".worktrees/child");
        fs::create_dir_all(&nested).unwrap();
        fs::write(root.join("main.bin"), vec![1u8; 4096]).unwrap();
        fs::write(nested.join("child.bin"), vec![2u8; 65536]).unwrap();

        let with_nested = dir_disk_bytes(&root);
        let without_nested = dir_disk_bytes_excluding(&root, std::slice::from_ref(&nested));
        let child_only = dir_disk_bytes(&nested);

        assert!(
            without_nested < with_nested,
            "excluding nested worktree should reduce root bytes ({without_nested} vs {with_nested})"
        );
        assert!(
            with_nested >= without_nested + child_only,
            "root+nested ({with_nested}) should cover excluded root ({without_nested}) + child ({child_only})"
        );
    }
}
