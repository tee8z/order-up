//! Git worktree lifecycle management, process/port inspection, deterministic port
//! offsets, safe 24-hour trash pruning/restoration, and teardown hooks.
//!
//! Exposed via `order-up-gate worktree ...` and the `order-up-worktree` wrapper.

pub mod git;
pub mod proc_inspect;
pub mod state;
pub mod suggest;

use std::collections::HashMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use self::git::{
    MergeState, MergedPrInfo, RawWorktree, RepoContext, classify_merge_state,
    dir_disk_bytes_excluding, discover_repo, discover_repo_lightweight, fetch_merged_prs_via_gh,
    git_delete_branch, git_restore_worktree, git_worktree_prune, has_git_op_in_progress,
    is_worktree_dirty, is_worktree_unpushed, list_raw_worktrees,
};
use self::proc_inspect::{
    PortBinding, StopReport, WorktreeProcess, inspect_worktree_processes, run_teardown_hook,
    terminate_worktree_processes,
};
use self::state::{
    RepoStateLock, TrashEntry, WorktreeConfig, compute_port_window, ensure_safe_trash_root,
    load_trash_index, load_worktree_config, load_worktree_config_at_ref, make_trash_id,
    normalize_path, reconcile_identities, register_restored_identity, release_identity,
    save_trash_index, trash_entry_dir, validate_trash_id, verify_safe_trash_entry_dir,
    write_trash_manifest,
};

#[derive(Debug)]
struct UsageError(String);

impl std::fmt::Display for UsageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UsageError {}

fn usage_err(msg: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(UsageError(msg.into()))
}

/// Full inspection snapshot of one git worktree.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorktreeStatus {
    pub name: String,
    pub path: PathBuf,
    pub is_main: bool,
    #[serde(default)]
    pub bare: bool,
    pub branch: Option<String>,
    pub head_oid: String,
    pub detached: bool,
    pub locked: bool,
    pub lock_reason: Option<String>,
    pub prunable: bool,
    #[serde(default)]
    pub git_op_in_progress: bool,
    pub merge_state: MergeState,
    pub dirty: bool,
    pub unpushed: bool,
    pub disk_bytes: u64,
    pub worktree_id: String,
    pub port_slot: u32,
    pub port_offset: u32,
    pub port_base: u16,
    pub processes: Vec<WorktreeProcess>,
    pub ports: Vec<PortBinding>,
    pub prune_eligible: bool,
    pub skip_reasons: Vec<String>,
}

/// Result of `list_worktrees`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListReport {
    pub main_worktree: PathBuf,
    pub base_branch: String,
    pub base_ref: String,
    pub total_disk_bytes: u64,
    pub worktrees: Vec<WorktreeStatus>,
}

/// Environment variables exported for a worktree.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorktreeEnv {
    pub worktree_id: String,
    pub worktree_name: String,
    pub worktree_path: PathBuf,
    pub worktree_branch: String,
    pub port_slot: u32,
    pub port_offset: u32,
    pub port_base: u16,
}

impl WorktreeEnv {
    pub fn as_pairs(&self) -> Vec<(String, String)> {
        vec![
            ("ORDER_UP_WORKTREE_ID".into(), self.worktree_id.clone()),
            ("ORDER_UP_WORKTREE_NAME".into(), self.worktree_name.clone()),
            (
                "ORDER_UP_WORKTREE_PATH".into(),
                self.worktree_path.to_string_lossy().into_owned(),
            ),
            (
                "ORDER_UP_WORKTREE_BRANCH".into(),
                self.worktree_branch.clone(),
            ),
            ("ORDER_UP_PORT_OFFSET".into(), self.port_offset.to_string()),
            ("ORDER_UP_PORT_BASE".into(), self.port_base.to_string()),
        ]
    }
}

/// How `prune_worktrees` handles active processes inside a worktree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PruneStopPolicy {
    /// Never signal active processes; skip worktrees with running processes.
    #[default]
    SkipActive,
    /// Send SIGTERM to active `cwd` processes before moving to trash.
    Graceful,
    /// Send SIGTERM and escalate to SIGKILL if processes survive.
    ForceKill,
}

impl PruneStopPolicy {
    pub fn allows_stop(self) -> bool {
        !matches!(self, Self::SkipActive)
    }

    pub fn force_kill(self) -> bool {
        matches!(self, Self::ForceKill)
    }
}

/// How `prune_worktrees` handles a repository's committed `[worktree].teardown` hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PruneTeardownPolicy {
    /// Do not execute `[worktree].teardown`.
    #[default]
    Skip,
    /// Execute `[worktree].teardown` and abort pruning that worktree on non-zero exit.
    Strict,
    /// Execute `[worktree].teardown` and continue pruning even on non-zero exit.
    IgnoreFailure,
}

impl PruneTeardownPolicy {
    pub fn is_enabled(self) -> bool {
        !matches!(self, Self::Skip)
    }

    pub fn ignore_failure(self) -> bool {
        matches!(self, Self::IgnoreFailure)
    }
}

/// Concrete policy payload wrapped by [`PruneMode`] variants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrunePolicy {
    pub stop: PruneStopPolicy,
    pub teardown: PruneTeardownPolicy,
}

/// Execution mode for `prune_worktrees`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PruneMode {
    /// Read-only preview; never mutates worktrees, runs teardown, or signals processes.
    DryRun(PrunePolicy),
    /// Move eligible worktrees into trash with the configured process-stop and teardown policies.
    Apply(PrunePolicy),
}

impl Default for PruneMode {
    fn default() -> Self {
        Self::DryRun(PrunePolicy::default())
    }
}

impl PruneMode {
    /// Safe apply mode: move clean, merged, idle worktrees to trash without stopping
    /// processes or running teardown hooks.
    pub fn safe_apply() -> Self {
        Self::Apply(PrunePolicy::default())
    }

    /// Build a typed [`PruneMode`] from CLI flags (`--apply`, `--stop`, `--run-teardown`, `--force`).
    pub fn from_cli_flags(apply: bool, stop: bool, run_teardown: bool, force: bool) -> Self {
        let policy = PrunePolicy {
            stop: match (stop, force) {
                (false, _) => PruneStopPolicy::SkipActive,
                (true, false) => PruneStopPolicy::Graceful,
                (true, true) => PruneStopPolicy::ForceKill,
            },
            teardown: match (run_teardown, force) {
                (false, _) => PruneTeardownPolicy::Skip,
                (true, false) => PruneTeardownPolicy::Strict,
                (true, true) => PruneTeardownPolicy::IgnoreFailure,
            },
        };
        if apply {
            Self::Apply(policy)
        } else {
            Self::DryRun(policy)
        }
    }

    pub fn is_dry_run(self) -> bool {
        matches!(self, Self::DryRun(_))
    }

    pub fn policy(self) -> PrunePolicy {
        match self {
            Self::DryRun(policy) | Self::Apply(policy) => policy,
        }
    }

    pub fn stop_policy(self) -> PruneStopPolicy {
        self.policy().stop
    }

    pub fn teardown_policy(self) -> PruneTeardownPolicy {
        self.policy().teardown
    }
}

/// Options controlling `prune_worktrees`.
#[derive(Debug, Clone, Default)]
pub struct PruneOptions {
    pub base_override: Option<String>,
    pub mode: PruneMode,
    pub ttl_hours: Option<u64>,
    pub no_gh: bool,
    pub delete_branch: bool,
}

/// Outcome action recorded for one worktree in [`PruneReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PruneAction {
    Skipped,
    WouldPrune,
    Pruned,
    Error,
}

impl PruneAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Skipped => "skipped",
            Self::WouldPrune => "would_prune",
            Self::Pruned => "pruned",
            Self::Error => "error",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "skipped" => Some(Self::Skipped),
            "would_prune" => Some(Self::WouldPrune),
            "pruned" => Some(Self::Pruned),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

impl std::fmt::Display for PruneAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(self.as_str())
    }
}

/// Per-worktree outcome from `prune_worktrees`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PruneItem {
    pub name: String,
    pub path: PathBuf,
    pub branch: Option<String>,
    pub action: PruneAction,
    pub reasons: Vec<String>,
    pub disk_bytes: u64,
    pub trash_id: Option<String>,
    pub trash_dir: Option<PathBuf>,
    pub stop_report: Option<StopReport>,
    pub error: Option<String>,
}

/// Aggregate result of `prune_worktrees`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PruneReport {
    pub dry_run: bool,
    pub base_ref: String,
    pub ttl_hours: u64,
    #[serde(default)]
    pub configured_teardown: Option<Vec<String>>,
    #[serde(default)]
    pub teardown_enabled: bool,
    pub pruned_count: usize,
    pub would_prune_count: usize,
    pub skipped_count: usize,
    pub error_count: usize,
    pub reclaimable_bytes: u64,
    pub items: Vec<PruneItem>,
}

/// Result of `restore_worktree`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreReport {
    pub trash_id: String,
    pub restored_path: PathBuf,
    pub branch: Option<String>,
    pub head_oid: String,
    pub worktree_id: String,
    pub port_slot: u32,
}

/// Outcome action recorded for one trash entry in [`GcReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GcAction {
    Kept,
    WouldRemove,
    Removed,
    Error,
}

impl GcAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Kept => "kept",
            Self::WouldRemove => "would_remove",
            Self::Removed => "removed",
            Self::Error => "error",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "kept" => Some(Self::Kept),
            "would_remove" => Some(Self::WouldRemove),
            "removed" => Some(Self::Removed),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

impl std::fmt::Display for GcAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(self.as_str())
    }
}

/// Per-entry outcome from `gc_trash`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcItem {
    pub trash_id: String,
    pub worktree_name: String,
    pub trash_dir: PathBuf,
    pub disk_bytes: u64,
    pub action: GcAction,
    pub expired: bool,
    #[serde(default)]
    pub error: Option<String>,
}

/// Aggregate result of `gc_trash`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcReport {
    pub dry_run: bool,
    pub removed_count: usize,
    pub would_remove_count: usize,
    pub kept_count: usize,
    #[serde(default)]
    pub error_count: usize,
    pub freed_bytes: u64,
    pub items: Vec<GcItem>,
}

/// Output format for `order-up-gate worktree env`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EnvFormat {
    #[default]
    Shell,
    Json,
}

impl EnvFormat {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "shell" => Some(Self::Shell),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

/// Lightweight typed reference to a discovered git worktree and its assigned slot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeRef {
    pub name: String,
    pub path: PathBuf,
    pub branch: Option<String>,
    pub worktree_id: String,
    pub port_slot: u32,
}

fn now_unix() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

fn current_dir_canonical() -> Option<PathBuf> {
    std::env::current_dir().ok().map(|p| normalize_path(&p))
}

fn worktree_display_name(path: &Path) -> String {
    path.file_name()
        .and_then(|n| n.to_str())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| path.to_string_lossy().into_owned())
}

fn collect_ports(procs: &[WorktreeProcess]) -> Vec<PortBinding> {
    let mut ports: Vec<PortBinding> = procs.iter().flat_map(|p| p.ports.clone()).collect();
    ports.sort();
    ports.dedup();
    ports
}

fn checked_expires_at(base_unix: i64, ttl_hours: u64) -> Result<i64> {
    let hours_i64 = i64::try_from(ttl_hours).context("ttl_hours overflow")?;
    let secs = hours_i64
        .checked_mul(3600)
        .ok_or_else(|| anyhow!("ttl_hours seconds overflow"))?;
    base_unix
        .checked_add(secs)
        .ok_or_else(|| anyhow!("trash expiration timestamp overflow"))
}

#[allow(clippy::too_many_arguments)]
fn evaluate_prune_eligibility(
    wt: &RawWorktree,
    merge_state: &MergeState,
    dirty: bool,
    unpushed: bool,
    git_op_in_progress: bool,
    procs: &[WorktreeProcess],
    caller_cwd: Option<&Path>,
    allow_stop: bool,
) -> (bool, Vec<String>) {
    let mut reasons = Vec::new();
    if wt.is_main {
        reasons.push("main_worktree".to_owned());
    }
    if wt.bare {
        reasons.push("bare_repo".to_owned());
    }
    if wt.prunable {
        reasons.push("prunable_missing".to_owned());
    }
    if wt.locked {
        reasons.push("locked".to_owned());
    }
    if !wt.bare {
        if matches!(merge_state, MergeState::DefaultBranch) {
            reasons.push("default_branch".to_owned());
        } else if !merge_state.is_merged() {
            reasons.push("not_merged".to_owned());
        }
    }
    if git_op_in_progress {
        reasons.push("git_op_in_progress".to_owned());
    }
    if dirty {
        reasons.push("dirty".to_owned());
    }
    if unpushed {
        reasons.push("unpushed".to_owned());
    }

    let caller_in_wt = caller_cwd.is_some_and(|cwd| proc_inspect::path_is_within(cwd, &wt.path))
        || procs.iter().any(|p| p.is_caller_ancestor);
    if caller_in_wt {
        reasons.push("caller_inside_worktree".to_owned());
    } else if !procs.is_empty() {
        if !allow_stop {
            reasons.push(format!("active_processes({})", procs.len()));
        } else {
            let external_fd_count = procs.iter().filter(|p| p.match_kind != "cwd").count();
            if external_fd_count > 0 {
                reasons.push(format!("external_open_fd({external_fd_count})"));
            }
        }
    }

    (reasons.is_empty(), reasons)
}

/// Inspect all worktrees of the repository at `repo_hint`.
pub fn list_worktrees(
    repo_hint: &Path,
    base_override: Option<&str>,
    no_gh: bool,
    include_disk: bool,
) -> Result<(RepoContext, WorktreeConfig, ListReport)> {
    let caller_cwd = current_dir_canonical();
    list_worktrees_with_cwd(
        repo_hint,
        base_override,
        no_gh,
        include_disk,
        caller_cwd.as_deref(),
    )
}

fn list_worktrees_with_cwd(
    repo_hint: &Path,
    base_override: Option<&str>,
    no_gh: bool,
    include_disk: bool,
    caller_cwd: Option<&Path>,
) -> Result<(RepoContext, WorktreeConfig, ListReport)> {
    let (repo, raw_worktrees) = discover_repo(repo_hint, base_override)?;
    let cfg = load_worktree_config_at_ref(&repo.main_worktree, &repo.base_ref)?;
    let active_paths: Vec<PathBuf> = raw_worktrees.iter().map(|w| w.path.clone()).collect();

    let identities = {
        let lock = RepoStateLock::acquire(&repo.git_common_dir)?;
        reconcile_identities(&repo.git_common_dir, &active_paths, &lock)?
    };

    let proc_map = inspect_worktree_processes(&active_paths);

    // First pass: local merge checks; only call `gh` once if any non-main branch is still unmerged.
    let mut local_merges: Vec<MergeState> = Vec::with_capacity(raw_worktrees.len());
    let empty_prs: HashMap<(String, String), MergedPrInfo> = HashMap::new();
    let mut need_gh = false;
    for wt in &raw_worktrees {
        let m = classify_merge_state(&repo, wt, &empty_prs);
        if !wt.is_main
            && !wt.bare
            && !wt.prunable
            && wt.branch.is_some()
            && matches!(m, MergeState::NotMerged)
        {
            need_gh = true;
        }
        local_merges.push(m);
    }

    let gh_prs = if !no_gh && need_gh {
        fetch_merged_prs_via_gh(&repo.main_worktree, &repo.base_branch)
    } else {
        HashMap::new()
    };

    let mut statuses = Vec::with_capacity(raw_worktrees.len());
    let mut total_disk_bytes = 0u64;

    for (wt, initial_merge) in raw_worktrees.into_iter().zip(local_merges) {
        let merge_state = if matches!(initial_merge, MergeState::NotMerged) && !gh_prs.is_empty() {
            classify_merge_state(&repo, &wt, &gh_prs)
        } else {
            initial_merge
        };
        let git_op_in_progress = if wt.bare || wt.prunable {
            false
        } else {
            has_git_op_in_progress(&wt.path)
        };
        let dirty = if wt.bare || wt.prunable {
            false
        } else {
            is_worktree_dirty(&wt.path).unwrap_or(true)
        };
        let unpushed = is_worktree_unpushed(&repo.main_worktree, &wt, &merge_state);
        let procs = proc_map.get(&wt.path).cloned().unwrap_or_default();
        let ports = collect_ports(&procs);
        let disk_bytes = if include_disk && wt.path.is_dir() {
            dir_disk_bytes_excluding(&wt.path, &active_paths)
        } else {
            0
        };
        total_disk_bytes = total_disk_bytes.saturating_add(disk_bytes);

        let ident = identities
            .get(&wt.path)
            .cloned()
            .unwrap_or(state::WorktreeIdentity {
                id: "00000000".into(),
                slot: 0,
            });
        let (port_offset, port_base) = compute_port_window(&cfg, ident.slot);
        let (prune_eligible, skip_reasons) = evaluate_prune_eligibility(
            &wt,
            &merge_state,
            dirty,
            unpushed,
            git_op_in_progress,
            &procs,
            caller_cwd,
            false,
        );

        statuses.push(WorktreeStatus {
            name: worktree_display_name(&wt.path),
            path: wt.path,
            is_main: wt.is_main,
            bare: wt.bare,
            branch: wt.branch,
            head_oid: wt.head_oid,
            detached: wt.detached,
            locked: wt.locked,
            lock_reason: wt.lock_reason,
            prunable: wt.prunable,
            git_op_in_progress,
            merge_state,
            dirty,
            unpushed,
            disk_bytes,
            worktree_id: ident.id,
            port_slot: ident.slot,
            port_offset,
            port_base,
            processes: procs,
            ports,
            prune_eligible,
            skip_reasons,
        });
    }

    let report = ListReport {
        main_worktree: repo.main_worktree.clone(),
        base_branch: repo.base_branch.clone(),
        base_ref: repo.base_ref.clone(),
        total_disk_bytes,
        worktrees: statuses,
    };
    Ok((repo, cfg, report))
}

fn discover_lightweight_worktrees(
    repo_hint: &Path,
) -> Result<(git::RepoLightweight, Vec<WorktreeRef>)> {
    let (repo, raw_worktrees) = discover_repo_lightweight(repo_hint)?;
    let active_paths: Vec<PathBuf> = raw_worktrees.iter().map(|w| w.path.clone()).collect();
    let identities = {
        let lock = RepoStateLock::acquire(&repo.git_common_dir)?;
        reconcile_identities(&repo.git_common_dir, &active_paths, &lock)?
    };

    let list = raw_worktrees
        .into_iter()
        .map(|wt| {
            let ident = identities
                .get(&wt.path)
                .cloned()
                .unwrap_or(state::WorktreeIdentity {
                    id: "00000000".into(),
                    slot: 0,
                });
            WorktreeRef {
                name: worktree_display_name(&wt.path),
                path: wt.path,
                branch: wt.branch,
                worktree_id: ident.id,
                port_slot: ident.slot,
            }
        })
        .collect();
    Ok((repo, list))
}

fn select_lightweight_worktree<'a>(
    worktrees: &'a [WorktreeRef],
    target: Option<&str>,
    cwd_hint: &Path,
) -> Result<&'a WorktreeRef> {
    if let Some(sel) = target {
        let sel_path = normalize_path(Path::new(sel));
        if let Some(wt) = worktrees.iter().find(|w| w.path == sel_path) {
            return Ok(wt);
        }
        let matches: Vec<&WorktreeRef> = worktrees
            .iter()
            .filter(|w| w.name == sel || w.worktree_id == sel || w.branch.as_deref() == Some(sel))
            .collect();
        match matches.len() {
            1 => return Ok(matches[0]),
            n if n > 1 => bail!("ambiguous worktree selector `{sel}` matched {n} worktrees"),
            _ => bail!("worktree `{sel}` not found"),
        }
    }

    let norm_cwd = normalize_path(cwd_hint);
    worktrees
        .iter()
        .filter(|w| proc_inspect::path_is_within(&norm_cwd, &w.path))
        .max_by_key(|w| w.path.as_os_str().len())
        .or_else(|| worktrees.first())
        .ok_or_else(|| anyhow!("no worktrees found"))
}

/// Compute deterministic environment variables for a selected worktree without
/// running merge, dirty, unpushed, `gh`, or `/proc` checks.
pub fn worktree_env(repo_hint: &Path, target: Option<&str>) -> Result<WorktreeEnv> {
    let (repo, worktrees) = discover_lightweight_worktrees(repo_hint)?;
    let cfg = if repo.main_is_bare {
        WorktreeConfig::default()
    } else {
        load_worktree_config(&repo.main_worktree)?
    };
    let wt = select_lightweight_worktree(&worktrees, target, repo_hint)?;
    let (port_offset, port_base) = compute_port_window(&cfg, wt.port_slot);
    Ok(WorktreeEnv {
        worktree_id: wt.worktree_id.clone(),
        worktree_name: wt.name.clone(),
        worktree_path: wt.path.clone(),
        worktree_branch: wt.branch.clone().unwrap_or_else(|| "HEAD".to_owned()),
        port_slot: wt.port_slot,
        port_offset,
        port_base,
    })
}

/// Re-verify live processes, caller CWD, git worktree registration (`head_oid`,
/// `branch`, `locked`, `prunable`, `bare`), in-progress git ops, and dirty state
/// right before moving a worktree into trash to eliminate TOCTOU races.
fn recheck_worktree_before_move(
    repo: &RepoContext,
    wt: &WorktreeStatus,
    caller_cwd: Option<&Path>,
) -> Option<String> {
    if caller_cwd.is_some_and(|cwd| proc_inspect::path_is_within(cwd, &wt.path)) {
        return Some("caller_inside_worktree".to_owned());
    }

    match fs::symlink_metadata(&wt.path) {
        Ok(meta) if !meta.file_type().is_symlink() && meta.file_type().is_dir() => {}
        _ => return Some("worktree_changed_before_move".to_owned()),
    }

    let Ok(fresh_worktrees) = list_raw_worktrees(&repo.main_worktree) else {
        return Some("worktree_state_unavailable".to_owned());
    };
    let Some(fresh) = fresh_worktrees.iter().find(|w| w.path == wt.path) else {
        return Some("worktree_changed_before_move".to_owned());
    };
    if fresh.is_main || fresh.bare || fresh.prunable {
        return Some("worktree_changed_before_move".to_owned());
    }
    if fresh.locked {
        return Some("locked_before_move".to_owned());
    }
    if fresh.head_oid != wt.head_oid {
        return Some("head_changed_before_move".to_owned());
    }
    if fresh.branch != wt.branch {
        return Some("branch_changed_before_move".to_owned());
    }

    if has_git_op_in_progress(&wt.path) {
        return Some("git_op_in_progress_before_move".to_owned());
    }

    let fresh_paths: Vec<PathBuf> = fresh_worktrees.iter().map(|w| w.path.clone()).collect();
    let live_procs = inspect_worktree_processes(&fresh_paths)
        .remove(&wt.path)
        .unwrap_or_default();
    if !live_procs.is_empty() {
        if live_procs.iter().any(|p| p.is_caller_ancestor) {
            return Some("caller_inside_worktree".to_owned());
        }
        if live_procs.iter().all(|p| p.match_kind != "cwd") {
            return Some(format!(
                "external_open_fd_before_move({})",
                live_procs.len()
            ));
        }
        return Some(format!(
            "active_processes_before_move({})",
            live_procs.len()
        ));
    }

    if is_worktree_dirty(&wt.path).unwrap_or(true) {
        return Some("dirty_before_move".to_owned());
    }

    None
}

/// Safely move clean, merged, idle worktrees into the 24h trash directory (or
/// dry-run report what would be pruned when `opts.mode` is [`PruneMode::DryRun`]).
pub fn prune_worktrees(repo_hint: &Path, opts: &PruneOptions) -> Result<PruneReport> {
    let caller_cwd = current_dir_canonical();
    prune_worktrees_with_cwd(repo_hint, opts, caller_cwd.as_deref())
}

fn prune_worktrees_with_cwd(
    repo_hint: &Path,
    opts: &PruneOptions,
    caller_cwd: Option<&Path>,
) -> Result<PruneReport> {
    let (repo, cfg, list) = list_worktrees_with_cwd(
        repo_hint,
        opts.base_override.as_deref(),
        opts.no_gh,
        true,
        caller_cwd,
    )?;
    let ttl_hours = opts.ttl_hours.unwrap_or(cfg.trash_ttl_hours);
    if ttl_hours == 0 || ttl_hours > state::MAX_TRASH_TTL_HOURS {
        bail!(
            "--ttl-hours must be between 1 and {}",
            state::MAX_TRASH_TTL_HOURS
        );
    }

    let policy = opts.mode.policy();
    let mut report = PruneReport {
        dry_run: opts.mode.is_dry_run(),
        base_ref: repo.base_ref.clone(),
        ttl_hours,
        configured_teardown: cfg.teardown.clone(),
        teardown_enabled: policy.teardown.is_enabled(),
        pruned_count: 0,
        would_prune_count: 0,
        skipped_count: 0,
        error_count: 0,
        reclaimable_bytes: 0,
        items: Vec::new(),
    };

    let now = now_unix();
    let expires_at = checked_expires_at(now, ttl_hours)?;
    let active_paths: Vec<PathBuf> = list.worktrees.iter().map(|w| w.path.clone()).collect();

    for wt in list.worktrees {
        let raw_equiv = RawWorktree {
            path: wt.path.clone(),
            head_oid: wt.head_oid.clone(),
            branch: wt.branch.clone(),
            detached: wt.detached,
            bare: wt.bare,
            locked: wt.locked,
            lock_reason: wt.lock_reason.clone(),
            prunable: wt.prunable,
            prunable_reason: None,
            is_main: wt.is_main,
        };
        let (eligible, reasons) = evaluate_prune_eligibility(
            &raw_equiv,
            &wt.merge_state,
            wt.dirty,
            wt.unpushed,
            wt.git_op_in_progress,
            &wt.processes,
            caller_cwd,
            policy.stop.allows_stop(),
        );

        if !eligible {
            report.skipped_count += 1;
            report.items.push(PruneItem {
                name: wt.name,
                path: wt.path,
                branch: wt.branch,
                action: PruneAction::Skipped,
                reasons,
                disk_bytes: wt.disk_bytes,
                trash_id: None,
                trash_dir: None,
                stop_report: None,
                error: None,
            });
            continue;
        }

        let apply_policy = match opts.mode {
            PruneMode::DryRun(_) => {
                report.would_prune_count += 1;
                report.reclaimable_bytes = report.reclaimable_bytes.saturating_add(wt.disk_bytes);
                report.items.push(PruneItem {
                    name: wt.name,
                    path: wt.path,
                    branch: wt.branch,
                    action: PruneAction::WouldPrune,
                    reasons: vec![wt.merge_state.label()],
                    disk_bytes: wt.disk_bytes,
                    trash_id: None,
                    trash_dir: None,
                    stop_report: None,
                    error: None,
                });
                continue;
            }
            PruneMode::Apply(apply_policy) => apply_policy,
        };

        let env_pairs = WorktreeEnv {
            worktree_id: wt.worktree_id.clone(),
            worktree_name: wt.name.clone(),
            worktree_path: wt.path.clone(),
            worktree_branch: wt.branch.clone().unwrap_or_else(|| "HEAD".to_owned()),
            port_slot: wt.port_slot,
            port_offset: wt.port_offset,
            port_base: wt.port_base,
        }
        .as_pairs();

        let mut stop_report: Option<StopReport> = None;

        // Step 1: Run optional `[worktree].teardown` hook ONLY when explicitly opted in
        // via `--run-teardown` (WITHOUT sending SIGTERM/SIGKILL).
        if apply_policy.teardown.is_enabled()
            && let Some(ref teardown) = cfg.teardown
        {
            match run_teardown_hook(
                &wt.path,
                teardown,
                &env_pairs,
                apply_policy.teardown.ignore_failure(),
            ) {
                Ok(exit_code) => {
                    stop_report = Some(StopReport {
                        teardown_ran: exit_code.is_some(),
                        teardown_exit_code: exit_code,
                        ..Default::default()
                    });
                }
                Err(err) => {
                    report.error_count += 1;
                    report.items.push(PruneItem {
                        name: wt.name,
                        path: wt.path,
                        branch: wt.branch,
                        action: PruneAction::Error,
                        reasons: vec!["teardown_failed".into()],
                        disk_bytes: wt.disk_bytes,
                        trash_id: None,
                        trash_dir: None,
                        stop_report: None,
                        error: Some(err.to_string()),
                    });
                    continue;
                }
            }
        }

        // Step 2: ONLY send SIGTERM/SIGKILL when process-stop is explicitly enabled.
        if apply_policy.stop.allows_stop() {
            match terminate_worktree_processes(
                &wt.path,
                &active_paths,
                apply_policy.stop.force_kill(),
            ) {
                Ok(mut sr) => {
                    if let Some(prev) = stop_report.take() {
                        sr.teardown_ran = prev.teardown_ran;
                        sr.teardown_exit_code = prev.teardown_exit_code;
                    }
                    if !sr.remaining_pids.is_empty() {
                        let only_external_fd = !sr.external_fd_pids.is_empty()
                            && sr.remaining_pids.len() == sr.external_fd_pids.len();
                        if only_external_fd {
                            report.skipped_count += 1;
                            report.items.push(PruneItem {
                                name: wt.name,
                                path: wt.path,
                                branch: wt.branch,
                                action: PruneAction::Skipped,
                                reasons: vec![format!(
                                    "external_open_fd({})",
                                    sr.external_fd_pids.len()
                                )],
                                disk_bytes: wt.disk_bytes,
                                trash_id: None,
                                trash_dir: None,
                                stop_report: Some(sr),
                                error: None,
                            });
                        } else {
                            report.error_count += 1;
                            report.items.push(PruneItem {
                                name: wt.name,
                                path: wt.path,
                                branch: wt.branch,
                                action: PruneAction::Error,
                                reasons: vec!["processes_survived_sigterm".into()],
                                disk_bytes: wt.disk_bytes,
                                trash_id: None,
                                trash_dir: None,
                                stop_report: Some(sr),
                                error: Some(
                                    "processes still active after SIGTERM (pass --force to SIGKILL)"
                                        .into(),
                                ),
                            });
                        }
                        continue;
                    }
                    stop_report = Some(sr);
                }
                Err(err) => {
                    report.error_count += 1;
                    report.items.push(PruneItem {
                        name: wt.name,
                        path: wt.path,
                        branch: wt.branch,
                        action: PruneAction::Error,
                        reasons: vec!["stop_failed".into()],
                        disk_bytes: wt.disk_bytes,
                        trash_id: None,
                        trash_dir: None,
                        stop_report,
                        error: Some(err.to_string()),
                    });
                    continue;
                }
            }
        }

        // Step 3: Re-check live processes, head_oid, branch, locked, git-ops, and dirty state
        // right before moving to eliminate TOCTOU races.
        if let Some(skip_reason) = recheck_worktree_before_move(&repo, &wt, caller_cwd) {
            report.skipped_count += 1;
            report.items.push(PruneItem {
                name: wt.name,
                path: wt.path,
                branch: wt.branch,
                action: PruneAction::Skipped,
                reasons: vec![skip_reason],
                disk_bytes: wt.disk_bytes,
                trash_id: None,
                trash_dir: None,
                stop_report,
                error: None,
            });
            continue;
        }

        match trash_single_worktree(&repo, &wt, now, expires_at, opts.delete_branch) {
            Ok(entry) => {
                report.pruned_count += 1;
                report.reclaimable_bytes = report.reclaimable_bytes.saturating_add(wt.disk_bytes);
                report.items.push(PruneItem {
                    name: wt.name,
                    path: wt.path,
                    branch: wt.branch,
                    action: PruneAction::Pruned,
                    reasons: vec![wt.merge_state.label()],
                    disk_bytes: wt.disk_bytes,
                    trash_id: Some(entry.id),
                    trash_dir: Some(entry.trash_dir),
                    stop_report,
                    error: None,
                });
            }
            Err(err) => {
                report.error_count += 1;
                report.items.push(PruneItem {
                    name: wt.name,
                    path: wt.path,
                    branch: wt.branch,
                    action: PruneAction::Error,
                    reasons: vec!["trash_failed".into()],
                    disk_bytes: wt.disk_bytes,
                    trash_id: None,
                    trash_dir: None,
                    stop_report,
                    error: Some(err.to_string()),
                });
            }
        }
    }

    Ok(report)
}

fn trash_single_worktree(
    repo: &RepoContext,
    wt: &WorktreeStatus,
    trashed_at_unix: i64,
    expires_at_unix: i64,
    delete_branch: bool,
) -> Result<TrashEntry> {
    let lock = RepoStateLock::acquire(&repo.git_common_dir)?;
    let trash_id = make_trash_id(&wt.name);
    let entry_dir = trash_entry_dir(&wt.path, &trash_id)?;
    let parent = wt.path.parent().ok_or_else(|| {
        anyhow!(
            "cannot determine parent directory for worktree {}",
            wt.path.display()
        )
    })?;
    let _trash_root = ensure_safe_trash_root(parent)?;
    fs::create_dir(&entry_dir)
        .with_context(|| format!("create trash entry dir {}", entry_dir.display()))?;

    let dest_wt = entry_dir.join("worktree");
    let entry = TrashEntry {
        id: trash_id,
        repo_common_dir: repo.git_common_dir.clone(),
        original_path: wt.path.clone(),
        trash_dir: entry_dir.clone(),
        worktree_name: wt.name.clone(),
        branch: wt.branch.clone(),
        head_oid: wt.head_oid.clone(),
        merge_reason: wt.merge_state.label(),
        trashed_at_unix,
        expires_at_unix,
        disk_bytes: wt.disk_bytes,
        worktree_id: wt.worktree_id.clone(),
        port_slot: wt.port_slot,
    };

    if let Err(err) = write_trash_manifest(&entry) {
        let _ = fs::remove_dir_all(&entry_dir);
        if let Some(trash_root) = entry_dir.parent() {
            let _ = fs::remove_dir(trash_root);
        }
        return Err(err);
    }

    if let Err(err) = fs::rename(&wt.path, &dest_wt) {
        let _ = fs::remove_dir_all(&entry_dir);
        if let Some(trash_root) = entry_dir.parent() {
            let _ = fs::remove_dir(trash_root);
        }
        return Err(err).with_context(|| {
            format!(
                "move worktree {} -> {}",
                wt.path.display(),
                dest_wt.display()
            )
        });
    }

    // Persist trash index & release identity before pruning git admin metadata,
    // rolling back `fs::rename` and metadata mutations on any failure.
    let mut released_identity = false;
    let mut prev_entries_saved: Option<Vec<TrashEntry>> = None;

    let commit_result: Result<()> = (|| {
        release_identity(&repo.git_common_dir, &wt.path, &lock)?;
        released_identity = true;

        let mut entries = load_trash_index(&repo.git_common_dir)?;
        let prev = entries.clone();
        entries.push(entry.clone());
        save_trash_index(&repo.git_common_dir, &entries, &lock)?;
        prev_entries_saved = Some(prev);

        git_worktree_prune(&repo.main_worktree)?;
        Ok(())
    })();

    if let Err(err) = commit_result {
        return Err(rollback_trashed_worktree(
            &repo.git_common_dir,
            wt,
            &entry,
            released_identity,
            prev_entries_saved,
            &lock,
            err,
        ));
    }

    // Delete local branch ONLY AFTER `save_trash_index` and `git_worktree_prune` succeed.
    if delete_branch && let Some(ref branch) = wt.branch {
        let _ = git_delete_branch(&repo.main_worktree, branch);
    }

    Ok(entry)
}

fn rollback_trashed_worktree(
    repo_common_dir: &Path,
    wt: &WorktreeStatus,
    entry: &TrashEntry,
    released_identity: bool,
    prev_entries_saved: Option<Vec<TrashEntry>>,
    lock: &RepoStateLock,
    commit_err: anyhow::Error,
) -> anyhow::Error {
    let entry_dir = &entry.trash_dir;
    let dest_wt = entry_dir.join("worktree");
    match fs::rename(&dest_wt, &wt.path) {
        Ok(()) => {
            if let Some(prev) = prev_entries_saved {
                let _ = save_trash_index(repo_common_dir, &prev, lock);
            }
            if released_identity {
                let _ = register_restored_identity(
                    repo_common_dir,
                    &wt.path,
                    &wt.worktree_id,
                    wt.port_slot,
                    lock,
                );
            }
            let _ = fs::remove_dir_all(entry_dir);
            if let Some(trash_root) = entry_dir.parent() {
                let _ = fs::remove_dir(trash_root);
            }
            commit_err
        }
        Err(rename_err) => {
            // Never delete `entry_dir` when moving `dest_wt` back fails: it holds the
            // sole remaining copy of the worktree. Keep/record `entry` in `trash.json`
            // (best-effort) so `order-up-worktree restore` can still recover it.
            if prev_entries_saved.is_none()
                && let Ok(mut entries) = load_trash_index(repo_common_dir)
                && !entries.iter().any(|e| e.id == entry.id)
            {
                entries.push(entry.clone());
                let _ = save_trash_index(repo_common_dir, &entries, lock);
            }
            commit_err.context(format!(
                "rollback rename {} -> {} failed ({rename_err}); preserved trash entry {} at {}",
                dest_wt.display(),
                wt.path.display(),
                entry.id,
                entry_dir.display()
            ))
        }
    }
}

/// List all trashed worktrees indexed for `repo_hint`.
pub fn list_trash(repo_hint: &Path) -> Result<Vec<TrashEntry>> {
    let (repo, _) = discover_repo_lightweight(repo_hint)?;
    let _lock = RepoStateLock::acquire(&repo.git_common_dir)?;
    load_trash_index(&repo.git_common_dir)
}

/// Restore a trashed worktree by exact ID or unique prefix.
pub fn restore_worktree(repo_hint: &Path, selector: &str) -> Result<RestoreReport> {
    validate_trash_id(selector)?;
    let (repo, _) = discover_repo_lightweight(repo_hint)?;
    let lock = RepoStateLock::acquire(&repo.git_common_dir)?;
    let mut entries = load_trash_index(&repo.git_common_dir)?;

    let idx = if let Some(exact) = entries.iter().position(|e| e.id == selector) {
        exact
    } else {
        let matched_indices: Vec<usize> = entries
            .iter()
            .enumerate()
            .filter(|(_, e)| e.id.starts_with(selector))
            .map(|(i, _)| i)
            .collect();
        match matched_indices.len() {
            1 => matched_indices[0],
            0 => bail!("no trashed worktree matching `{selector}`"),
            n => bail!("ambiguous trash selector `{selector}` matched {n} entries"),
        }
    };

    let entry = entries[idx].clone();
    verify_safe_trash_entry_dir(&entry, &repo.git_common_dir)?;

    let trash_wt = entry.trash_dir.join("worktree");
    git_restore_worktree(
        &repo.main_worktree,
        &entry.original_path,
        &trash_wt,
        entry.branch.as_deref(),
        &entry.head_oid,
    )?;

    let ident = register_restored_identity(
        &repo.git_common_dir,
        &entry.original_path,
        &entry.worktree_id,
        entry.port_slot,
        &lock,
    )?;

    entries.remove(idx);
    save_trash_index(&repo.git_common_dir, &entries, &lock)?;

    // Clean up empty trash entry directory and empty `.order-up-trash` parent.
    let _ = fs::remove_file(entry.trash_dir.join("manifest.json"));
    let _ = fs::remove_dir(&entry.trash_dir);
    if let Some(trash_root) = entry.trash_dir.parent() {
        let _ = fs::remove_dir(trash_root);
    }

    Ok(RestoreReport {
        trash_id: entry.id,
        restored_path: entry.original_path,
        branch: entry.branch,
        head_oid: entry.head_oid,
        worktree_id: ident.id,
        port_slot: ident.slot,
    })
}

/// Purge expired trash entries (or all entries if `all == true`).
pub fn gc_trash(
    repo_hint: &Path,
    apply: bool,
    all: bool,
    ttl_override_hours: Option<u64>,
) -> Result<GcReport> {
    if let Some(h) = ttl_override_hours
        && h > state::MAX_TRASH_TTL_HOURS
    {
        bail!(
            "--ttl-hours must be between 0 and {}",
            state::MAX_TRASH_TTL_HOURS
        );
    }

    let (repo, _) = discover_repo_lightweight(repo_hint)?;
    let lock = RepoStateLock::acquire(&repo.git_common_dir)?;
    let entries = load_trash_index(&repo.git_common_dir)?;
    let now = now_unix();

    let mut report = GcReport {
        dry_run: !apply,
        removed_count: 0,
        would_remove_count: 0,
        kept_count: 0,
        error_count: 0,
        freed_bytes: 0,
        items: Vec::new(),
    };

    let mut remaining = Vec::new();
    for entry in entries {
        let effective_expires = match ttl_override_hours {
            Some(h) => checked_expires_at(entry.trashed_at_unix, h)?,
            None => entry.expires_at_unix,
        };
        let entry_missing = matches!(
            fs::symlink_metadata(&entry.trash_dir),
            Err(ref e) if e.kind() == ErrorKind::NotFound
        );
        let expired = all || now >= effective_expires || entry_missing;
        if !expired {
            report.kept_count += 1;
            report.items.push(GcItem {
                trash_id: entry.id.clone(),
                worktree_name: entry.worktree_name.clone(),
                trash_dir: entry.trash_dir.clone(),
                disk_bytes: entry.disk_bytes,
                action: GcAction::Kept,
                expired: false,
                error: None,
            });
            remaining.push(entry);
            continue;
        }

        if !apply {
            report.would_remove_count += 1;
            report.freed_bytes = report.freed_bytes.saturating_add(entry.disk_bytes);
            report.items.push(GcItem {
                trash_id: entry.id.clone(),
                worktree_name: entry.worktree_name.clone(),
                trash_dir: entry.trash_dir.clone(),
                disk_bytes: entry.disk_bytes,
                action: GcAction::WouldRemove,
                expired: true,
                error: None,
            });
            remaining.push(entry);
            continue;
        }

        if !entry_missing {
            let remove_res =
                verify_safe_trash_entry_dir(&entry, &repo.git_common_dir).and_then(|()| {
                    fs::remove_dir_all(&entry.trash_dir).with_context(|| {
                        format!("remove trashed dir {}", entry.trash_dir.display())
                    })
                });
            if let Err(err) = remove_res {
                report.error_count += 1;
                report.items.push(GcItem {
                    trash_id: entry.id.clone(),
                    worktree_name: entry.worktree_name.clone(),
                    trash_dir: entry.trash_dir.clone(),
                    disk_bytes: entry.disk_bytes,
                    action: GcAction::Error,
                    expired: true,
                    error: Some(err.to_string()),
                });
                remaining.push(entry);
                continue;
            }
            if let Some(trash_root) = entry.trash_dir.parent() {
                let _ = fs::remove_dir(trash_root);
            }
        }
        report.removed_count += 1;
        report.freed_bytes = report.freed_bytes.saturating_add(entry.disk_bytes);
        report.items.push(GcItem {
            trash_id: entry.id,
            worktree_name: entry.worktree_name,
            trash_dir: entry.trash_dir,
            disk_bytes: entry.disk_bytes,
            action: GcAction::Removed,
            expired: true,
            error: None,
        });
    }

    if apply {
        save_trash_index(&repo.git_common_dir, &remaining, &lock)?;
    }

    Ok(report)
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.1}G", b / GIB)
    } else if b >= MIB {
        format!("{:.1}M", b / MIB)
    } else if b >= KIB {
        format!("{:.0}K", b / KIB)
    } else {
        format!("{bytes}B")
    }
}

fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

fn print_usage() {
    eprintln!(
        "Usage: order-up-worktree <subcommand> [ARGS...]\n\
         \n\
         Subcommands:\n\
           ls       [--repo PATH] [--base REF] [--no-gh] [--no-size] [--json]\n\
                    List worktrees with merge state, dirty/unpushed status, live processes,\n\
                    assigned port offsets, and disk usage.\n\
           ps       [WORKTREE] [--repo PATH] [--json]\n\
                    Show active processes and listening TCP/UDP ports per worktree.\n\
           env      [WORKTREE] [--repo PATH] [--format shell|json]\n\
                    Emit deterministic ORDER_UP_WORKTREE_* and ORDER_UP_PORT_* env vars.\n\
           prune    [--repo PATH] [--base REF] [--apply] [--stop] [--run-teardown] [--force]\n\
                    [--ttl-hours N] [--no-gh] [--delete-branch] [--json]\n\
                    Move clean, merged, idle worktrees to a 24h trash (dry-run by default).\n\
                    Pass --run-teardown to execute a repo's committed [worktree].teardown hook.\n\
           trash    [--repo PATH] [--json]\n\
                    List trashed worktrees awaiting restore or GC.\n\
           restore  <TRASH_ID> [--repo PATH] [--json]\n\
                    Restore a trashed worktree with its ignored files and port slot.\n\
           gc       [--repo PATH] [--apply] [--all] [--ttl-hours N] [--json]\n\
                    Permanently delete expired trash entries (dry-run by default).\n\
           suggest  [--repo PATH] [--days N] [--min-worktrees N] [--limit N]\n\
                    [--logs-dir PATH] [--json]\n\
                    Mine local coding agent transcripts for repeated worktree setup\n\
                    commands and missing-environment errors (read-only)."
    );
}

fn parse_repo_default(repo_flag: Option<PathBuf>) -> Result<PathBuf> {
    match repo_flag {
        Some(p) => Ok(p),
        None => std::env::current_dir().context("resolve current directory"),
    }
}

fn validate_base_flag(raw: &str) -> Result<String> {
    if raw.is_empty() || raw.starts_with('-') {
        return Err(usage_err(format!("invalid --base ref `{raw}`")));
    }
    Ok(raw.to_owned())
}

/// CLI entrypoint for `order-up-worktree` / `order-up-gate worktree`.
pub fn run_cli(args: &[String]) -> i32 {
    let Some(cmd) = args.first().map(String::as_str) else {
        print_usage();
        return 2;
    };
    let rest = &args[1..];
    let res = match cmd {
        "ls" | "list" => cmd_ls(rest),
        "ps" => cmd_ps(rest),
        "env" => cmd_env(rest),
        "prune" => cmd_prune(rest),
        "trash" => cmd_trash(rest),
        "restore" => cmd_restore(rest),
        "gc" => cmd_gc(rest),
        "suggest" => cmd_suggest(rest),
        "-h" | "--help" | "help" => {
            print_usage();
            return 0;
        }
        other => {
            eprintln!("order-up-worktree: unknown subcommand `{other}`");
            print_usage();
            return 2;
        }
    };
    match res {
        Ok(code) => code,
        Err(err) => {
            eprintln!("order-up-worktree: {err:#}");
            if err.downcast_ref::<UsageError>().is_some() {
                2
            } else {
                1
            }
        }
    }
}

fn cmd_ls(args: &[String]) -> Result<i32> {
    let mut repo_flag = None;
    let mut base = None;
    let mut no_gh = false;
    let mut include_disk = true;
    let mut json_out = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo_flag = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--repo requires a path"))?,
                ));
            }
            "--base" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| usage_err("--base requires a ref"))?;
                base = Some(validate_base_flag(raw)?);
            }
            "--no-gh" => no_gh = true,
            "--no-size" => include_disk = false,
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(0);
            }
            flag => return Err(usage_err(format!("unknown flag `{flag}` for ls"))),
        }
        i += 1;
    }

    let repo_hint = parse_repo_default(repo_flag)?;
    let (_repo, _cfg, report) = list_worktrees(&repo_hint, base.as_deref(), no_gh, include_disk)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(0);
    }

    println!(
        "{:<28} {:<24} {:<15} {:<6} {:<5} {:<6} {:<8} PRUNE",
        "NAME", "BRANCH", "STATE", "DIRTY", "PROCS", "OFFSET", "SIZE"
    );
    for wt in &report.worktrees {
        let branch = wt.branch.as_deref().unwrap_or(if wt.bare {
            "(bare)"
        } else if wt.detached {
            "(detached)"
        } else {
            "-"
        });
        let dirty = if wt.dirty { "yes" } else { "no" };
        let size = if include_disk {
            format_bytes(wt.disk_bytes)
        } else {
            "-".to_owned()
        };
        let prune = if wt.prune_eligible {
            "ready".to_owned()
        } else {
            wt.skip_reasons.join(",")
        };
        println!(
            "{:<28} {:<24} {:<15} {:<6} {:<5} {:<6} {:<8} {}",
            truncate(&wt.name, 28),
            truncate(branch, 24),
            wt.merge_state.label(),
            dirty,
            wt.processes.len(),
            format!("+{}", wt.port_offset),
            size,
            prune
        );
    }
    if include_disk {
        println!(
            "\n{} worktree(s), total {} (base: {})",
            report.worktrees.len(),
            format_bytes(report.total_disk_bytes),
            report.base_ref
        );
    }
    Ok(0)
}

fn cmd_ps(args: &[String]) -> Result<i32> {
    let mut repo_flag = None;
    let mut target = None;
    let mut json_out = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo_flag = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--repo requires a path"))?,
                ));
            }
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(0);
            }
            val if !val.starts_with('-') && target.is_none() => target = Some(val.to_owned()),
            flag => return Err(usage_err(format!("unknown argument `{flag}` for ps"))),
        }
        i += 1;
    }

    let repo_hint = parse_repo_default(repo_flag)?;
    let (_repo, worktrees) = discover_lightweight_worktrees(&repo_hint)?;
    let active_paths: Vec<PathBuf> = worktrees.iter().map(|w| w.path.clone()).collect();
    let proc_map = inspect_worktree_processes(&active_paths);

    let selected: Vec<&WorktreeRef> = if let Some(ref sel) = target {
        vec![select_lightweight_worktree(
            &worktrees,
            Some(sel),
            &repo_hint,
        )?]
    } else {
        worktrees.iter().collect()
    };

    if json_out {
        #[derive(Serialize)]
        struct PsEntry<'a> {
            name: &'a str,
            path: &'a Path,
            processes: Vec<WorktreeProcess>,
            ports: Vec<PortBinding>,
        }
        let rows: Vec<PsEntry<'_>> = selected
            .iter()
            .map(|w| {
                let procs = proc_map.get(&w.path).cloned().unwrap_or_default();
                let ports = collect_ports(&procs);
                PsEntry {
                    name: &w.name,
                    path: &w.path,
                    processes: procs,
                    ports,
                }
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&rows)?);
        return Ok(0);
    }

    let mut any = false;
    println!(
        "{:<24} {:<8} {:<16} {:<8} {:<16} CMD",
        "WORKTREE", "PID", "COMM", "VIA", "PORTS"
    );
    for wt in selected {
        let procs = proc_map.get(&wt.path).map(Vec::as_slice).unwrap_or(&[]);
        for p in procs {
            any = true;
            let ports = if p.ports.is_empty() {
                "-".to_owned()
            } else {
                p.ports
                    .iter()
                    .map(|b| format!("{}:{}", b.proto, b.port))
                    .collect::<Vec<_>>()
                    .join(",")
            };
            println!(
                "{:<24} {:<8} {:<16} {:<8} {:<16} {}",
                truncate(&wt.name, 24),
                p.pid,
                truncate(&p.comm, 16),
                p.match_kind,
                truncate(&ports, 16),
                truncate(&p.cmdline, 72)
            );
        }
    }
    if !any {
        println!("(no active worktree processes found)");
    }
    Ok(0)
}

fn cmd_env(args: &[String]) -> Result<i32> {
    let mut repo_flag = None;
    let mut target = None;
    let mut format = EnvFormat::Shell;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo_flag = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--repo requires a path"))?,
                ));
            }
            "--format" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| usage_err("--format requires shell or json"))?;
                format = EnvFormat::parse(raw).ok_or_else(|| {
                    usage_err(format!(
                        "unsupported --format `{raw}` (expected shell or json)"
                    ))
                })?;
            }
            "--json" => format = EnvFormat::Json,
            "-h" | "--help" => {
                print_usage();
                return Ok(0);
            }
            val if !val.starts_with('-') && target.is_none() => target = Some(val.to_owned()),
            flag => return Err(usage_err(format!("unknown argument `{flag}` for env"))),
        }
        i += 1;
    }

    let repo_hint = parse_repo_default(repo_flag)?;
    let env = worktree_env(&repo_hint, target.as_deref())?;
    match format {
        EnvFormat::Json => println!("{}", serde_json::to_string_pretty(&env)?),
        EnvFormat::Shell => {
            for (k, v) in env.as_pairs() {
                println!("export {k}={}", shell_quote(&v));
            }
        }
    }
    Ok(0)
}

fn cmd_prune(args: &[String]) -> Result<i32> {
    let mut repo_flag = None;
    let mut opts = PruneOptions::default();
    let mut apply = false;
    let mut stop = false;
    let mut run_teardown = false;
    let mut force = false;
    let mut json_out = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo_flag = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--repo requires a path"))?,
                ));
            }
            "--base" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| usage_err("--base requires a ref"))?;
                opts.base_override = Some(validate_base_flag(raw)?);
            }
            "--apply" => apply = true,
            "--dry-run" => apply = false,
            "--stop" => stop = true,
            "--run-teardown" => run_teardown = true,
            "--force" => force = true,
            "--no-gh" => opts.no_gh = true,
            "--delete-branch" => opts.delete_branch = true,
            "--ttl-hours" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| usage_err("--ttl-hours requires an integer"))?;
                let parsed = raw
                    .parse::<u64>()
                    .map_err(|_| usage_err(format!("invalid --ttl-hours `{raw}`")))?;
                if parsed == 0 || parsed > state::MAX_TRASH_TTL_HOURS {
                    return Err(usage_err(format!(
                        "--ttl-hours must be between 1 and {}",
                        state::MAX_TRASH_TTL_HOURS
                    )));
                }
                opts.ttl_hours = Some(parsed);
            }
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(0);
            }
            flag => return Err(usage_err(format!("unknown flag `{flag}` for prune"))),
        }
        i += 1;
    }

    opts.mode = PruneMode::from_cli_flags(apply, stop, run_teardown, force);
    let repo_hint = parse_repo_default(repo_flag)?;
    let report = prune_worktrees(&repo_hint, &opts)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(if report.error_count > 0 { 1 } else { 0 });
    }

    for item in &report.items {
        let extra = match (&item.trash_id, &item.error) {
            (Some(id), _) => format!(" -> trash:{id}"),
            (_, Some(err)) => format!(" ERROR: {err}"),
            _ => String::new(),
        };
        println!(
            "[{:<11}] {:<28} {:<8} ({}){}",
            item.action,
            truncate(&item.name, 28),
            format_bytes(item.disk_bytes),
            item.reasons.join(", "),
            extra
        );
    }
    if let Some(ref teardown) = report.configured_teardown {
        if report.teardown_enabled {
            println!(
                "\nConfigured [worktree].teardown ({}): {:?} (enabled via --run-teardown)",
                report.base_ref, teardown
            );
        } else {
            println!(
                "\nConfigured [worktree].teardown ({}): {:?} (skipped; pass --run-teardown to execute)",
                report.base_ref, teardown
            );
        }
    }
    if report.dry_run {
        println!(
            "\nDry run: {} worktree(s) eligible ({} reclaimable), {} skipped. Pass --apply to move to {}h trash.",
            report.would_prune_count,
            format_bytes(report.reclaimable_bytes),
            report.skipped_count,
            report.ttl_hours
        );
    } else {
        println!(
            "\nPruned {} worktree(s) ({} moved to {}h trash), {} skipped, {} error(s).",
            report.pruned_count,
            format_bytes(report.reclaimable_bytes),
            report.ttl_hours,
            report.skipped_count,
            report.error_count
        );
    }
    Ok(if report.error_count > 0 { 1 } else { 0 })
}

fn cmd_trash(args: &[String]) -> Result<i32> {
    let mut repo_flag = None;
    let mut json_out = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo_flag = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--repo requires a path"))?,
                ));
            }
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(0);
            }
            flag => return Err(usage_err(format!("unknown flag `{flag}` for trash"))),
        }
        i += 1;
    }

    let repo_hint = parse_repo_default(repo_flag)?;
    let entries = list_trash(&repo_hint)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&entries)?);
        return Ok(0);
    }
    if entries.is_empty() {
        println!("(trash is empty)");
        return Ok(0);
    }
    let now = now_unix();
    println!(
        "{:<36} {:<22} {:<8} {:<12} ORIGINAL_PATH",
        "TRASH_ID", "BRANCH", "SIZE", "EXPIRES"
    );
    for e in &entries {
        let rem = e.expires_at_unix - now;
        let expires = if rem <= 0 {
            "expired".to_owned()
        } else if rem >= 3600 {
            format!("in {}h{}m", rem / 3600, (rem % 3600) / 60)
        } else {
            format!("in {}m", (rem + 59) / 60)
        };
        println!(
            "{:<36} {:<22} {:<8} {:<12} {}",
            truncate(&e.id, 36),
            truncate(e.branch.as_deref().unwrap_or("(detached)"), 22),
            format_bytes(e.disk_bytes),
            expires,
            e.original_path.display()
        );
    }
    Ok(0)
}

fn cmd_restore(args: &[String]) -> Result<i32> {
    let mut repo_flag = None;
    let mut selector = None;
    let mut json_out = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo_flag = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--repo requires a path"))?,
                ));
            }
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(0);
            }
            val if !val.starts_with('-') && selector.is_none() => selector = Some(val.to_owned()),
            flag => return Err(usage_err(format!("unknown argument `{flag}` for restore"))),
        }
        i += 1;
    }

    let sel = selector.ok_or_else(|| usage_err("restore requires <TRASH_ID>"))?;
    if validate_trash_id(&sel).is_err() {
        return Err(usage_err(format!("invalid trash selector `{sel}`")));
    }
    let repo_hint = parse_repo_default(repo_flag)?;
    let report = restore_worktree(&repo_hint, &sel)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "Restored {} -> {} (branch: {}, id: {}, slot: {})",
            report.trash_id,
            report.restored_path.display(),
            report.branch.as_deref().unwrap_or("(detached)"),
            report.worktree_id,
            report.port_slot
        );
    }
    Ok(0)
}

fn cmd_gc(args: &[String]) -> Result<i32> {
    let mut repo_flag = None;
    let mut apply = false;
    let mut all = false;
    let mut ttl_override = None;
    let mut json_out = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo_flag = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--repo requires a path"))?,
                ));
            }
            "--apply" => apply = true,
            "--dry-run" => apply = false,
            "--all" => all = true,
            "--ttl-hours" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| usage_err("--ttl-hours requires an integer"))?;
                let parsed = raw
                    .parse::<u64>()
                    .map_err(|_| usage_err(format!("invalid --ttl-hours `{raw}`")))?;
                if parsed > state::MAX_TRASH_TTL_HOURS {
                    return Err(usage_err(format!(
                        "--ttl-hours must be between 0 and {}",
                        state::MAX_TRASH_TTL_HOURS
                    )));
                }
                ttl_override = Some(parsed);
            }
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(0);
            }
            flag => return Err(usage_err(format!("unknown flag `{flag}` for gc"))),
        }
        i += 1;
    }

    let repo_hint = parse_repo_default(repo_flag)?;
    let report = gc_trash(&repo_hint, apply, all, ttl_override)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(if report.error_count > 0 { 1 } else { 0 });
    }

    for item in &report.items {
        let extra = match &item.error {
            Some(err) => format!(" ERROR: {err}"),
            None => String::new(),
        };
        println!(
            "[{:<12}] {:<36} {:<8}{}",
            item.action,
            truncate(&item.trash_id, 36),
            format_bytes(item.disk_bytes),
            extra
        );
    }
    if report.dry_run {
        println!(
            "Dry run: {} expired trash entry(ies) ({} freeable), {} kept. Pass --apply to delete.",
            report.would_remove_count,
            format_bytes(report.freed_bytes),
            report.kept_count
        );
    } else {
        println!(
            "Removed {} trash entry(ies) ({} freed), {} kept, {} error(s).",
            report.removed_count,
            format_bytes(report.freed_bytes),
            report.kept_count,
            report.error_count
        );
    }
    Ok(if report.error_count > 0 { 1 } else { 0 })
}

fn parse_strict_positive_usize(flag: &str, raw: &str, max: usize) -> Result<usize> {
    if raw.is_empty()
        || !raw.bytes().all(|b| b.is_ascii_digit())
        || (raw.len() > 1 && raw.starts_with('0'))
    {
        return Err(usage_err(format!("invalid {flag} `{raw}`")));
    }
    let val = raw
        .parse::<usize>()
        .map_err(|_| usage_err(format!("invalid {flag} `{raw}`")))?;
    if val == 0 || val > max {
        return Err(usage_err(format!("{flag} must be between 1 and {max}")));
    }
    Ok(val)
}

fn cmd_suggest(args: &[String]) -> Result<i32> {
    let mut repo_flag = None;
    let mut logs_dir = None;
    let mut days = suggest::DEFAULT_SUGGEST_DAYS;
    let mut min_worktrees = suggest::DEFAULT_MIN_WORKTREES;
    let mut limit = suggest::DEFAULT_SUGGEST_LIMIT;
    let mut json_out = false;
    let mut i = 0;

    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo_flag = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--repo requires a path"))?,
                ));
            }
            "--logs-dir" => {
                i += 1;
                logs_dir = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| usage_err("--logs-dir requires a path"))?,
                ));
            }
            "--days" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| usage_err("--days requires an integer"))?;
                days =
                    parse_strict_positive_usize("--days", raw, suggest::MAX_SUGGEST_DAYS as usize)?
                        as u32;
            }
            "--min-worktrees" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| usage_err("--min-worktrees requires an integer"))?;
                min_worktrees = parse_strict_positive_usize(
                    "--min-worktrees",
                    raw,
                    suggest::MAX_MIN_WORKTREES,
                )?;
            }
            "--limit" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| usage_err("--limit requires an integer"))?;
                limit = parse_strict_positive_usize("--limit", raw, suggest::MAX_SUGGEST_LIMIT)?;
            }
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(0);
            }
            flag => return Err(usage_err(format!("unknown flag `{flag}` for suggest"))),
        }
        i += 1;
    }

    let repo_hint = parse_repo_default(repo_flag)?;
    let sources = match logs_dir {
        Some(root) => suggest::SuggestSources::from_root_dir(&root),
        None => suggest::SuggestSources::default_from_env(),
    };
    let report = suggest::suggest_worktree_setup(
        &repo_hint,
        &suggest::SuggestOptions {
            days,
            min_worktrees,
            limit,
            sources,
        },
    )?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(0);
    }

    println!(
        "{}: scanned {} session(s), matched {} across {} distinct worktree(s) (last {}d)",
        report.repo_root.display(),
        report.sessions_scanned,
        report.sessions_matched,
        report.distinct_worktrees_seen,
        report.days
    );
    if report.suggestions.is_empty() {
        println!(
            "No repeated worktree setup friction found (threshold: >= {} worktrees).",
            report.min_worktrees
        );
        return Ok(0);
    }
    println!();
    for (idx, item) in report.suggestions.iter().enumerate() {
        println!(
            "{}. [{}] {} ({} worktrees, {} sessions, x{} | target: {})",
            idx + 1,
            item.confidence.as_str(),
            item.title,
            item.worktree_count,
            item.session_count,
            item.occurrence_count,
            item.target_surface.as_str()
        );
        println!(
            "   worktrees: {} | providers: {}",
            item.worktrees.join(", "),
            item.providers.join(", ")
        );
        if !item.preceding_errors.is_empty() {
            println!("   after:     {}", item.preceding_errors.join(" ; "));
        }
        if !item.recovery_commands.is_empty() {
            println!("   fixed by:  {}", item.recovery_commands.join(" ; "));
        }
        println!(
            "   suggest:   {}",
            item.proposed_snippet.replace('\n', "\n              ")
        );
    }
    Ok(0)
}

fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_owned();
    }
    if max <= 1 {
        return "…".to_owned();
    }
    let mut out: String = s.chars().take(max - 1).collect();
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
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
            "git {:?} failed:\nstdout: {}\nstderr: {}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn init_fixture() -> (tempfile::TempDir, PathBuf) {
        let td = tempfile::tempdir().unwrap();
        let main = td.path().join("main");
        fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-q", "-b", "main"]);
        git(&main, &["config", "commit.gpgsign", "false"]);
        // Detached maintenance can keep a fixture worktree busy after a commit.
        // The prune tests create their own live processes and open files.
        git(&main, &["config", "maintenance.auto", "false"]);
        fs::write(main.join(".gitignore"), "target/\n.env\n").unwrap();
        fs::write(main.join("README.md"), "hello\n").unwrap();
        git(&main, &["add", "."]);
        git(&main, &["commit", "-q", "-m", "chore: initial commit"]);
        (td, main)
    }

    #[test]
    fn prune_restore_and_gc_preserve_ignored_files_and_protect_dirty_or_open() {
        let (td, main) = init_fixture();
        let wt_root = td.path().join(".worktrees");
        fs::create_dir_all(&wt_root).unwrap();

        // 1. Merged (ancestor) clean worktree with ignored files in target/.
        let wt_merged = wt_root.join("feat-merged");
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/merged",
                wt_merged.to_str().unwrap(),
                "main",
            ],
        );
        fs::write(wt_merged.join("merged.txt"), "done\n").unwrap();
        git(&wt_merged, &["add", "merged.txt"]);
        git(&wt_merged, &["commit", "-q", "-m", "feat: merged work"]);
        fs::create_dir_all(wt_merged.join("target")).unwrap();
        fs::write(wt_merged.join("target/artifact.bin"), vec![42u8; 4096]).unwrap();
        fs::write(wt_merged.join(".env"), "PORT=10020\n").unwrap();
        // Fast-forward main to include feat/merged.
        git(&main, &["merge", "-q", "--ff-only", "feat/merged"]);

        // 2. Squash-merged clean worktree (not an ancestor, but patch-equivalent).
        let wt_squash = wt_root.join("feat-squash");
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/squash",
                wt_squash.to_str().unwrap(),
                "main",
            ],
        );
        fs::write(wt_squash.join("squash.txt"), "v1\n").unwrap();
        git(&wt_squash, &["add", "squash.txt"]);
        git(&wt_squash, &["commit", "-q", "-m", "feat: squash part 1"]);
        fs::write(wt_squash.join("squash.txt"), "v2\n").unwrap();
        git(&wt_squash, &["add", "squash.txt"]);
        git(&wt_squash, &["commit", "-q", "-m", "feat: squash part 2"]);
        git(&main, &["merge", "-q", "--squash", "feat/squash"]);
        git(&main, &["commit", "-q", "-m", "feat: squashed landing"]);

        // 3. Merged but dirty worktree -> must be skipped!
        let wt_dirty = wt_root.join("feat-dirty");
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/dirty",
                wt_dirty.to_str().unwrap(),
                "main",
            ],
        );
        fs::write(wt_dirty.join("untracked.txt"), "wip\n").unwrap();

        // 4. Open unmerged worktree -> must be skipped!
        let wt_open = wt_root.join("feat-open");
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/open",
                wt_open.to_str().unwrap(),
                "main",
            ],
        );
        fs::write(wt_open.join("open.txt"), "in progress\n").unwrap();
        git(&wt_open, &["add", "open.txt"]);
        git(&wt_open, &["commit", "-q", "-m", "feat: unmerged"]);

        // Dry-run prune should select feat-merged and feat-squash only.
        let dry = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::default(),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(dry.dry_run);
        assert_eq!(dry.would_prune_count, 2, "dry report: {dry:?}");
        assert!(wt_merged.is_dir());
        assert!(wt_squash.is_dir());

        // Apply prune moves feat-merged and feat-squash into trash, leaving dirty/open untouched.
        let applied = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::safe_apply(),
                no_gh: true,
                ttl_hours: Some(24),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(applied.pruned_count, 2, "applied: {applied:?}");
        assert_eq!(applied.error_count, 0);
        assert!(!wt_merged.exists());
        assert!(!wt_squash.exists());
        assert!(wt_dirty.is_dir());
        assert!(wt_open.is_dir());

        let trashed = list_trash(&main).unwrap();
        assert_eq!(trashed.len(), 2);
        let merged_entry = trashed
            .iter()
            .find(|e| e.worktree_name == "feat-merged")
            .unwrap()
            .clone();

        // Restore feat-merged and verify ignored files + clean git status survive!
        let restored = restore_worktree(&main, &merged_entry.id).unwrap();
        assert_eq!(restored.restored_path, normalize_path(&wt_merged));
        assert!(wt_merged.is_dir());
        assert_eq!(
            fs::read(wt_merged.join("target/artifact.bin"))
                .unwrap()
                .len(),
            4096
        );
        assert_eq!(
            fs::read_to_string(wt_merged.join(".env")).unwrap(),
            "PORT=10020\n"
        );
        assert!(!is_worktree_dirty(&wt_merged).unwrap());

        // GC without --all should keep unexpired feat-squash; with --all --apply removes it.
        let gc_keep = gc_trash(&main, true, false, None).unwrap();
        assert_eq!(gc_keep.removed_count, 0);
        assert_eq!(gc_keep.kept_count, 1);

        let gc_purge = gc_trash(&main, true, true, None).unwrap();
        assert_eq!(gc_purge.removed_count, 1);
        assert_eq!(gc_purge.kept_count, 0);
        assert_eq!(gc_purge.error_count, 0);
        assert!(list_trash(&main).unwrap().is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn prune_skips_active_process_by_default_and_stops_with_flag() {
        let (td, main) = init_fixture();
        let wt_busy = td.path().join(".worktrees/feat-busy");
        fs::create_dir_all(wt_busy.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/busy",
                wt_busy.to_str().unwrap(),
                "main",
            ],
        );

        let mut child = Command::new("sleep")
            .arg("30")
            .current_dir(&wt_busy)
            .spawn()
            .unwrap();

        // Without --stop, busy worktree must be skipped.
        let skipped = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::safe_apply(),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(skipped.pruned_count, 0);
        assert!(wt_busy.is_dir());
        let item = skipped
            .items
            .iter()
            .find(|i| i.name == "feat-busy")
            .unwrap();
        assert!(
            item.reasons
                .iter()
                .any(|r| r.starts_with("active_processes(")),
            "expected active_processes skip reason, got {:?}",
            item.reasons
        );

        // With --stop, sleep is SIGTERM'd and the worktree is cleanly trashed.
        let stopped = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::Apply(PrunePolicy {
                    stop: PruneStopPolicy::Graceful,
                    teardown: PruneTeardownPolicy::Skip,
                }),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        let _ = child.wait();
        assert_eq!(stopped.pruned_count, 1, "stopped: {stopped:?}");
        assert!(!wt_busy.exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn teardown_with_stop_false_never_kills_processes_and_toctou_skips_move() {
        let (td, main) = init_fixture();
        let wt = td.path().join(".worktrees/feat-td");
        fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/td",
                wt.to_str().unwrap(),
                "main",
            ],
        );

        let pid_file = td.path().join("spawned.pid");
        // Teardown spawns a live process inside the worktree while `stop = false`.
        // With `stop = false`, prune must NOT kill it and the pre-move TOCTOU check must skip moving.
        let script = format!(
            "sleep 30 >/dev/null 2>&1 </dev/null & echo $! > '{}'",
            pid_file.display()
        );
        fs::write(
            main.join(".order-up.toml"),
            format!(
                "version = 2\n\n[worktree]\nteardown = [\"sh\", \"-c\", {}]\n",
                serde_json::to_string(&script).unwrap()
            ),
        )
        .unwrap();
        git(&main, &["add", ".order-up.toml"]);
        git(&main, &["commit", "-qm", "add committed teardown config"]);

        let report = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::Apply(PrunePolicy {
                    stop: PruneStopPolicy::SkipActive,
                    teardown: PruneTeardownPolicy::IgnoreFailure,
                }),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();

        let spawned_pid: u32 = fs::read_to_string(&pid_file)
            .expect("teardown ran and wrote pid")
            .trim()
            .parse()
            .unwrap();
        let still_alive = Path::new(&format!("/proc/{spawned_pid}")).exists();
        // Clean up spawned process before assertions.
        unsafe {
            let _ = libc::kill(spawned_pid as libc::pid_t, libc::SIGKILL);
        }

        assert!(
            still_alive,
            "teardown with stop=false must NEVER kill processes (pid {spawned_pid})"
        );
        assert_eq!(report.pruned_count, 0, "report: {report:?}");
        assert!(
            wt.is_dir(),
            "worktree must not be trashed while process lives"
        );
        let item = report.items.iter().find(|i| i.name == "feat-td").unwrap();
        assert_eq!(item.action, PruneAction::Skipped);
        assert!(
            item.reasons
                .iter()
                .any(|r| r.starts_with("active_processes_before_move")),
            "expected pre-move TOCTOU process skip, got {:?}",
            item.reasons
        );
        let sr = item.stop_report.as_ref().unwrap();
        assert!(sr.teardown_ran);
        assert!(sr.signaled_pids.is_empty());
        assert!(sr.force_killed_pids.is_empty());
    }

    #[test]
    fn prune_skips_when_caller_cwd_is_inside_worktree() {
        let (td, main) = init_fixture();
        let wt = td.path().join(".worktrees/feat-cwd");
        fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/cwd",
                wt.to_str().unwrap(),
                "main",
            ],
        );
        let sub = wt.join("nested");
        fs::create_dir_all(&sub).unwrap();
        let caller_cwd = normalize_path(&sub);

        let report = prune_worktrees_with_cwd(
            &main,
            &PruneOptions {
                mode: PruneMode::Apply(PrunePolicy {
                    stop: PruneStopPolicy::Graceful,
                    teardown: PruneTeardownPolicy::Skip,
                }),
                no_gh: true,
                ..Default::default()
            },
            Some(&caller_cwd),
        )
        .unwrap();
        assert_eq!(report.pruned_count, 0);
        assert!(wt.is_dir());
        let item = report.items.iter().find(|i| i.name == "feat-cwd").unwrap();
        assert_eq!(item.action, PruneAction::Skipped);
        assert!(
            item.reasons.iter().any(|r| r == "caller_inside_worktree"),
            "expected caller_inside_worktree, got {:?}",
            item.reasons
        );
    }

    #[test]
    fn prune_skips_when_head_or_lock_changes_during_teardown() {
        let (td, main) = init_fixture();
        let wt = td.path().join(".worktrees/feat-lock-race");
        fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/lock-race",
                wt.to_str().unwrap(),
                "main",
            ],
        );

        let script = format!(
            "git -C '{}' worktree lock '{}'",
            main.display(),
            wt.display()
        );
        fs::write(
            main.join(".order-up.toml"),
            format!(
                "version = 2\n\n[worktree]\nteardown = [\"sh\", \"-c\", {}]\n",
                serde_json::to_string(&script).unwrap()
            ),
        )
        .unwrap();
        git(&main, &["add", ".order-up.toml"]);
        git(
            &main,
            &["commit", "-qm", "add committed lock-race teardown"],
        );

        let report = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::Apply(PrunePolicy {
                    stop: PruneStopPolicy::SkipActive,
                    teardown: PruneTeardownPolicy::Strict,
                }),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(report.pruned_count, 0);
        assert!(wt.is_dir());
        let item = report
            .items
            .iter()
            .find(|i| i.name == "feat-lock-race")
            .unwrap();
        assert_eq!(item.action, PruneAction::Skipped);
        assert!(
            item.reasons.iter().any(|r| r == "locked_before_move"),
            "expected locked_before_move, got {:?}",
            item.reasons
        );
    }

    #[test]
    fn prune_suppresses_teardown_by_default_and_ignores_uncommitted_manifest() {
        let (td, main) = init_fixture();
        let committed_marker = td.path().join("committed.ran");
        let uncommitted_marker = td.path().join("uncommitted.ran");

        let committed_script = format!("printf ran > '{}'", committed_marker.display());
        fs::write(
            main.join(".order-up.toml"),
            format!(
                "version = 2\n\n[worktree]\nteardown = [\"sh\", \"-c\", {}]\n",
                serde_json::to_string(&committed_script).unwrap()
            ),
        )
        .unwrap();
        git(&main, &["add", ".order-up.toml"]);
        git(&main, &["commit", "-qm", "commit teardown hook"]);

        // Mutate working tree manifest without committing; base_ref must still win.
        let uncommitted_script = format!("printf bad > '{}'", uncommitted_marker.display());
        fs::write(
            main.join(".order-up.toml"),
            format!(
                "version = 2\n\n[worktree]\nteardown = [\"sh\", \"-c\", {}]\n",
                serde_json::to_string(&uncommitted_script).unwrap()
            ),
        )
        .unwrap();

        let wt1 = td.path().join(".worktrees/feat-no-optin");
        fs::create_dir_all(wt1.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/no-optin",
                wt1.to_str().unwrap(),
                "main",
            ],
        );

        // 1. Dry-run discloses committed teardown and teardown_enabled=false.
        let dry = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::default(),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!dry.teardown_enabled);
        assert_eq!(
            dry.configured_teardown.as_deref(),
            Some(&["sh".to_owned(), "-c".to_owned(), committed_script.clone()][..])
        );

        // 2. `--apply` without `--run-teardown` prunes without executing any teardown hook.
        let applied = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::safe_apply(),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(applied.pruned_count, 1);
        assert!(
            !committed_marker.exists(),
            "teardown must not run without --run-teardown"
        );
        assert!(
            !uncommitted_marker.exists(),
            "uncommitted teardown must never run"
        );

        // 3. With `--run-teardown`, only the committed base_ref teardown executes, never the dirty edit.
        let wt2 = td.path().join(".worktrees/feat-optin");
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/optin",
                wt2.to_str().unwrap(),
                "main",
            ],
        );
        let opted = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::Apply(PrunePolicy {
                    stop: PruneStopPolicy::SkipActive,
                    teardown: PruneTeardownPolicy::Strict,
                }),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(opted.pruned_count, 1);
        assert!(opted.teardown_enabled);
        assert!(
            committed_marker.exists(),
            "committed teardown must run when --run-teardown is set"
        );
        assert!(
            !uncommitted_marker.exists(),
            "working-tree manifest edit must not override base_ref"
        );
    }

    #[test]
    fn prune_skips_prunable_missing_worktree() {
        let (td, main) = init_fixture();
        let wt = td.path().join(".worktrees/feat-gone");
        fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/gone",
                wt.to_str().unwrap(),
                "main",
            ],
        );
        fs::remove_dir_all(&wt).unwrap();

        let report = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::safe_apply(),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(report.pruned_count, 0);
        assert_eq!(report.error_count, 0);
        let item = report.items.iter().find(|i| i.name == "feat-gone").unwrap();
        assert_eq!(item.action, PruneAction::Skipped);
        assert!(
            item.reasons.iter().any(|r| r == "prunable_missing"),
            "expected prunable_missing, got {:?}",
            item.reasons
        );
    }

    #[test]
    fn prune_skips_in_progress_rebase_and_bisect() {
        let (td, main) = init_fixture();
        let wt_rebase = td.path().join(".worktrees/feat-rebase");
        let wt_bisect = td.path().join(".worktrees/feat-bisect");
        fs::create_dir_all(wt_rebase.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/rebase",
                wt_rebase.to_str().unwrap(),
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
                "feat/bisect",
                wt_bisect.to_str().unwrap(),
                "main",
            ],
        );

        let gd_rebase = git::worktree_git_dir(&wt_rebase).unwrap();
        fs::create_dir_all(gd_rebase.join("rebase-merge")).unwrap();
        let gd_bisect = git::worktree_git_dir(&wt_bisect).unwrap();
        fs::write(gd_bisect.join("BISECT_LOG"), "git bisect start\n").unwrap();

        let report = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::safe_apply(),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(report.pruned_count, 0);
        assert!(wt_rebase.is_dir());
        assert!(wt_bisect.is_dir());

        for name in ["feat-rebase", "feat-bisect"] {
            let item = report.items.iter().find(|i| i.name == name).unwrap();
            assert_eq!(item.action, PruneAction::Skipped);
            assert!(
                item.reasons.iter().any(|r| r == "git_op_in_progress"),
                "expected git_op_in_progress for {name}, got {:?}",
                item.reasons
            );
        }
    }

    #[test]
    fn bare_repo_is_preserved_and_linked_merged_worktree_prunes_and_restores() {
        let td = tempfile::tempdir().unwrap();
        let seed = td.path().join("seed");
        fs::create_dir_all(&seed).unwrap();
        git(&seed, &["init", "-q", "-b", "main"]);
        git(&seed, &["config", "commit.gpgsign", "false"]);
        fs::write(seed.join("README.md"), "bare test\n").unwrap();
        git(&seed, &["add", "."]);
        git(&seed, &["commit", "-q", "-m", "init"]);

        let bare = td.path().join("repo.git");
        git(
            td.path(),
            &[
                "clone",
                "-q",
                "--bare",
                seed.to_str().unwrap(),
                bare.to_str().unwrap(),
            ],
        );

        let wt = td.path().join("wt-from-bare");
        git(
            &bare,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/bare-ok",
                wt.to_str().unwrap(),
                "main",
            ],
        );

        let (_repo, _cfg, list) = list_worktrees(&bare, None, true, false).unwrap();
        let bare_status = list.worktrees.iter().find(|w| w.is_main).unwrap();
        assert!(bare_status.bare, "WorktreeStatus must preserve bare=true");
        assert!(bare_status.skip_reasons.iter().any(|r| r == "bare_repo"));

        let pruned = prune_worktrees(
            &bare,
            &PruneOptions {
                mode: PruneMode::safe_apply(),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(pruned.pruned_count, 1, "pruned: {pruned:?}");
        assert!(bare.is_dir());
        assert!(!wt.exists());

        let trash_id = pruned
            .items
            .iter()
            .find(|i| i.action == PruneAction::Pruned)
            .unwrap()
            .trash_id
            .clone()
            .unwrap();
        let restored = restore_worktree(&bare, &trash_id).unwrap();
        assert_eq!(restored.restored_path, normalize_path(&wt));
        assert!(wt.is_dir());
    }

    #[test]
    fn gc_trash_rejects_ttl_overflow_verifies_manifest_and_persists_remaining() {
        let (td, main) = init_fixture();
        let wt = td.path().join(".worktrees/feat-gc");
        fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/gc",
                wt.to_str().unwrap(),
                "main",
            ],
        );

        let pruned = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::safe_apply(),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(pruned.pruned_count, 1);

        // Reject overflowing / out-of-range `--ttl-hours` (no i64 wraparound).
        assert!(gc_trash(&main, true, false, Some(u64::MAX)).is_err());
        assert!(gc_trash(&main, true, false, Some(state::MAX_TRASH_TTL_HOURS + 1)).is_err());
        assert_eq!(list_trash(&main).unwrap().len(), 1);

        // Inject a tampered entry pointing outside `.order-up-trash` with no manifest.
        let innocent_dir = td.path().join("do-not-delete");
        fs::create_dir_all(&innocent_dir).unwrap();
        fs::write(innocent_dir.join("precious.txt"), "safe").unwrap();

        let (repo, _) = discover_repo_lightweight(&main).unwrap();
        let lock = RepoStateLock::acquire(&repo.git_common_dir).unwrap();
        let mut entries = load_trash_index(&repo.git_common_dir).unwrap();
        let mut bogus = entries[0].clone();
        bogus.id = "bogus-12345678".into();
        bogus.trash_dir = innocent_dir.clone();
        entries.insert(0, bogus);
        save_trash_index(&repo.git_common_dir, &entries, &lock).unwrap();
        drop(lock);

        // Apply GC with ttl=0 (valid!) -> bogus entry errors safely without deleting
        // `innocent_dir`, valid entry IS deleted, and `remaining` is persisted to trash.json.
        let report = gc_trash(&main, true, false, Some(0)).unwrap();
        assert_eq!(report.error_count, 1, "report: {report:?}");
        assert_eq!(report.removed_count, 1, "report: {report:?}");
        assert!(
            innocent_dir.join("precious.txt").is_file(),
            "tampered target dir must NEVER be deleted"
        );
        let remaining = list_trash(&main).unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, "bogus-12345678");
    }

    #[test]
    fn restore_rejects_empty_and_invalid_selectors() {
        let (_td, main) = init_fixture();
        assert!(restore_worktree(&main, "").is_err());
        assert!(restore_worktree(&main, "../escape").is_err());
        assert!(restore_worktree(&main, "-flag").is_err());
        assert!(restore_worktree(&main, "a/b").is_err());
    }

    #[test]
    fn env_respects_order_up_toml_worktree_port_config() {
        let (td, main) = init_fixture();
        fs::write(
            main.join(".order-up.toml"),
            "version = 2\n\n[worktree]\nport_base = 14000\nport_stride = 25\ntrash_ttl_hours = 12\n",
        )
        .unwrap();
        let wt = td.path().join(".worktrees/alpha");
        fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/alpha",
                wt.to_str().unwrap(),
                "main",
            ],
        );

        let e_main = worktree_env(&main, None).unwrap();
        let e_alpha = worktree_env(&main, Some("alpha")).unwrap();
        assert_eq!(e_main.port_slot, 0);
        assert_eq!(e_main.port_base, 14000);
        assert_eq!(e_main.port_offset, 0);
        assert_eq!(e_alpha.port_slot, 1);
        assert_eq!(e_alpha.port_offset, 25);
        assert_eq!(e_alpha.port_base, 14025);
        assert_eq!(e_alpha.worktree_branch, "feat/alpha");
    }

    #[test]
    fn run_cli_exit_codes_and_json_modes() {
        let (td, main) = init_fixture();
        let main_str = main.to_string_lossy().into_owned();
        let missing = td
            .path()
            .join("no-such-repo")
            .to_string_lossy()
            .into_owned();

        let s = |v: &[&str]| -> Vec<String> { v.iter().map(|x| (*x).to_owned()).collect() };

        // Usage errors -> exit code 2
        assert_eq!(run_cli(&s(&[])), 2);
        assert_eq!(run_cli(&s(&["bogus-subcommand"])), 2);
        assert_eq!(run_cli(&s(&["ls", "--unknown-flag"])), 2);
        assert_eq!(run_cli(&s(&["ls", "--base", "-evil"])), 2);
        assert_eq!(run_cli(&s(&["prune", "--ttl-hours", "0"])), 2);
        assert_eq!(run_cli(&s(&["prune", "--ttl-hours", "9999"])), 2);
        assert_eq!(run_cli(&s(&["gc", "--ttl-hours", "9999"])), 2);
        assert_eq!(run_cli(&s(&["restore"])), 2);
        assert_eq!(run_cli(&s(&["restore", ""])), 2);
        assert_eq!(run_cli(&s(&["restore", "../bad"])), 2);
        assert_eq!(run_cli(&s(&["env", "--format", "yaml"])), 2);
        assert_eq!(run_cli(&s(&["suggest", "--days", "0"])), 2);
        assert_eq!(run_cli(&s(&["suggest", "--days", "07"])), 2);
        assert_eq!(run_cli(&s(&["suggest", "--min-worktrees", "0"])), 2);
        assert_eq!(run_cli(&s(&["suggest", "--limit", "999"])), 2);
        assert_eq!(run_cli(&s(&["suggest", "--bogus"])), 2);

        // Help -> exit code 0
        assert_eq!(run_cli(&s(&["--help"])), 0);

        // Runtime error (nonexistent repo) -> exit code 1
        assert_eq!(run_cli(&s(&["ls", "--repo", &missing, "--no-gh"])), 1);

        // Valid JSON invocations -> exit code 0
        let empty_logs = td.path().join("empty-logs");
        fs::create_dir_all(&empty_logs).unwrap();
        let empty_logs_str = empty_logs.to_string_lossy().into_owned();
        assert_eq!(
            run_cli(&s(&["ls", "--repo", &main_str, "--no-gh", "--json"])),
            0
        );
        assert_eq!(run_cli(&s(&["ps", "--repo", &main_str, "--json"])), 0);
        assert_eq!(run_cli(&s(&["env", "--repo", &main_str, "--json"])), 0);
        assert_eq!(run_cli(&s(&["trash", "--repo", &main_str, "--json"])), 0);
        assert_eq!(
            run_cli(&s(&["prune", "--repo", &main_str, "--no-gh", "--json"])),
            0
        );
        assert_eq!(run_cli(&s(&["gc", "--repo", &main_str, "--json"])), 0);
        assert_eq!(
            run_cli(&s(&[
                "suggest",
                "--repo",
                &main_str,
                "--logs-dir",
                &empty_logs_str,
                "--json"
            ])),
            0
        );
    }

    #[test]
    fn trash_single_worktree_rolls_back_rename_and_keeps_branch_on_index_error() {
        let (td, main) = init_fixture();
        let wt = td.path().join(".worktrees/feat-rb");
        fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/rb",
                wt.to_str().unwrap(),
                "main",
            ],
        );
        fs::write(wt.join(".env"), "KEEP=1\n").unwrap();

        // Pre-create `trash.json` as a directory so `save_trash_index` fails with EISDIR
        // AFTER `fs::rename(&wt.path, &dest_wt)` has moved the worktree into trash.
        let trash_json_dir = state::state_dir(&main.join(".git")).join("trash.json");
        fs::create_dir_all(&trash_json_dir).unwrap();

        let report = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::safe_apply(),
                no_gh: true,
                delete_branch: true,
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(report.pruned_count, 0, "report: {report:?}");
        assert_eq!(report.error_count, 1, "report: {report:?}");
        assert!(wt.is_dir(), "worktree must be rolled back to original path");
        assert_eq!(
            fs::read_to_string(wt.join(".env")).unwrap(),
            "KEEP=1\n",
            "ignored files must survive rollback"
        );
        // Branch must NOT have been deleted since `save_trash_index` failed.
        let branch_check = Command::new("git")
            .arg("-C")
            .arg(&main)
            .args(["rev-parse", "--verify", "refs/heads/feat/rb"])
            .output()
            .unwrap();
        assert!(
            branch_check.status.success(),
            "branch must not be deleted when save_trash_index fails"
        );
        // Worktree registration must still be intact in git.
        let wts = list_raw_worktrees(&main).unwrap();
        assert_eq!(wts.len(), 2, "worktrees after rollback: {wts:?}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn prune_with_stop_skips_external_open_fd_process_without_killing_it() {
        let (td, main) = init_fixture();
        let outside = td.path().join("outside");
        let wt = td.path().join(".worktrees/feat-extfd");
        fs::create_dir_all(&outside).unwrap();
        fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feat/extfd",
                wt.to_str().unwrap(),
                "main",
            ],
        );
        let held = wt.join(".env");
        fs::write(&held, "HELD=1\n").unwrap();

        let mut ext = Command::new("sh")
            .args(["-c", &format!("exec 3< '{}'; sleep 30", held.display())])
            .current_dir(&outside)
            .spawn()
            .unwrap();
        let ext_pid = ext.id();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let wt_norm = normalize_path(&wt);
        while std::time::Instant::now() < deadline {
            let procs = inspect_worktree_processes(std::slice::from_ref(&wt_norm))
                .remove(&wt_norm)
                .unwrap_or_default();
            if procs
                .iter()
                .any(|p| p.pid == ext_pid && p.match_kind == "open_fd")
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }

        let report = prune_worktrees(
            &main,
            &PruneOptions {
                mode: PruneMode::Apply(PrunePolicy {
                    stop: PruneStopPolicy::ForceKill,
                    teardown: PruneTeardownPolicy::Skip,
                }),
                no_gh: true,
                ..Default::default()
            },
        )
        .unwrap();

        let still_alive = ext.try_wait().unwrap().is_none();
        let _ = ext.kill();
        let _ = ext.wait();

        assert!(
            still_alive,
            "external open_fd process {ext_pid} must never be killed by prune --stop --force"
        );
        assert_eq!(report.pruned_count, 0, "report: {report:?}");
        assert!(wt.is_dir());
        let item = report
            .items
            .iter()
            .find(|i| i.name == "feat-extfd")
            .unwrap();
        assert_eq!(item.action, PruneAction::Skipped);
        assert!(
            item.reasons
                .iter()
                .any(|r| r.starts_with("external_open_fd(")),
            "expected external_open_fd skip reason, got {:?}",
            item.reasons
        );
    }

    #[test]
    fn rollback_trashed_worktree_preserves_entry_dir_when_rename_back_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let common_dir = tmp.path().join("common");
        fs::create_dir_all(&common_dir).unwrap();
        let wt_path = tmp.path().join("wt-original");
        // Simulate concurrent recreation of wt_path as a non-empty directory so
        // `fs::rename(&dest_wt, &wt_path)` fails with ENOTEMPTY/EEXIST.
        fs::create_dir_all(&wt_path).unwrap();
        fs::write(wt_path.join("concurrent.txt"), "new").unwrap();

        let trash_root = tmp.path().join(".order-up-trash");
        let entry_dir = trash_root.join("wt-original-1700000000-0");
        let dest_wt = entry_dir.join("worktree");
        fs::create_dir_all(&dest_wt).unwrap();
        fs::write(dest_wt.join("precious.txt"), "must survive").unwrap();

        let wt = WorktreeStatus {
            name: "wt-original".into(),
            path: wt_path.clone(),
            is_main: false,
            bare: false,
            branch: Some("feat/rollback".into()),
            head_oid: "1111111111111111111111111111111111111111".into(),
            detached: false,
            locked: false,
            lock_reason: None,
            prunable: false,
            git_op_in_progress: false,
            dirty: false,
            unpushed: false,
            merge_state: MergeState::MergedAncestor,
            disk_bytes: 12,
            worktree_id: "wt-1".into(),
            port_slot: 1,
            port_offset: 100,
            port_base: 10_100,
            processes: Vec::new(),
            ports: Vec::new(),
            prune_eligible: true,
            skip_reasons: Vec::new(),
        };
        let entry = TrashEntry {
            id: "wt-original-1700000000-0".into(),
            repo_common_dir: common_dir.clone(),
            original_path: wt_path.clone(),
            trash_dir: entry_dir.clone(),
            worktree_name: "wt-original".into(),
            branch: Some("feat/rollback".into()),
            head_oid: wt.head_oid.clone(),
            merge_reason: "merged_ancestor".into(),
            trashed_at_unix: 1_700_000_000,
            expires_at_unix: 1_700_086_400,
            disk_bytes: 12,
            worktree_id: "wt-1".into(),
            port_slot: 1,
        };
        write_trash_manifest(&entry).unwrap();

        let lock = RepoStateLock::acquire(&common_dir).unwrap();
        // Case A: commit failed AFTER save_trash_index (prev_entries_saved = Some(vec![])).
        save_trash_index(&common_dir, std::slice::from_ref(&entry), &lock).unwrap();
        let err = rollback_trashed_worktree(
            &common_dir,
            &wt,
            &entry,
            true,
            Some(Vec::new()),
            &lock,
            anyhow::anyhow!("git worktree prune failed"),
        );
        let msg = format!("{err:#}");
        assert!(msg.contains("git worktree prune failed"), "{msg}");
        assert!(msg.contains("rollback rename"), "{msg}");
        assert!(
            dest_wt.join("precious.txt").is_file(),
            "sole copy of worktree must survive failed rollback rename"
        );
        let indexed = load_trash_index(&common_dir).unwrap();
        assert_eq!(indexed.len(), 1);
        assert_eq!(indexed[0].id, entry.id);

        // Case B: commit failed BEFORE save_trash_index (prev_entries_saved = None).
        save_trash_index(&common_dir, &[], &lock).unwrap();
        let _err2 = rollback_trashed_worktree(
            &common_dir,
            &wt,
            &entry,
            true,
            None,
            &lock,
            anyhow::anyhow!("load trash index failed"),
        );
        assert!(dest_wt.join("precious.txt").is_file());
        let indexed2 = load_trash_index(&common_dir).unwrap();
        assert_eq!(
            indexed2.len(),
            1,
            "failed rollback before save_trash_index must still record entry for recovery"
        );
        assert_eq!(indexed2[0].id, entry.id);

        // Case C: when wt_path is clear, rollback succeeds and cleans up entry_dir & index.
        fs::remove_dir_all(&wt_path).unwrap();
        let err3 = rollback_trashed_worktree(
            &common_dir,
            &wt,
            &entry,
            true,
            Some(Vec::new()),
            &lock,
            anyhow::anyhow!("prune failed"),
        );
        assert!(format!("{err3:#}").contains("prune failed"));
        assert!(wt_path.join("precious.txt").is_file());
        assert!(!entry_dir.exists());
        assert!(load_trash_index(&common_dir).unwrap().is_empty());
    }

    #[test]
    fn prune_mode_and_action_enums_round_trip_and_encode_flags() {
        assert_eq!(
            PruneMode::default(),
            PruneMode::DryRun(PrunePolicy {
                stop: PruneStopPolicy::SkipActive,
                teardown: PruneTeardownPolicy::Skip,
            })
        );
        assert!(PruneMode::default().is_dry_run());
        assert!(!PruneMode::safe_apply().is_dry_run());
        assert!(!PruneMode::safe_apply().stop_policy().allows_stop());
        assert!(!PruneMode::safe_apply().teardown_policy().is_enabled());

        let m_teardown_force = PruneMode::from_cli_flags(true, false, true, true);
        assert_eq!(
            m_teardown_force,
            PruneMode::Apply(PrunePolicy {
                stop: PruneStopPolicy::SkipActive,
                teardown: PruneTeardownPolicy::IgnoreFailure,
            })
        );
        assert!(!m_teardown_force.stop_policy().allows_stop());
        assert!(!m_teardown_force.stop_policy().force_kill());
        assert!(m_teardown_force.teardown_policy().ignore_failure());

        let m_stop_force = PruneMode::from_cli_flags(true, true, false, true);
        assert_eq!(
            m_stop_force,
            PruneMode::Apply(PrunePolicy {
                stop: PruneStopPolicy::ForceKill,
                teardown: PruneTeardownPolicy::Skip,
            })
        );
        assert!(m_stop_force.stop_policy().force_kill());
        assert!(!m_stop_force.teardown_policy().is_enabled());

        for (raw, expected) in [
            ("skipped", PruneAction::Skipped),
            ("would_prune", PruneAction::WouldPrune),
            ("pruned", PruneAction::Pruned),
            ("error", PruneAction::Error),
        ] {
            assert_eq!(PruneAction::parse(raw), Some(expected));
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
            let encoded = serde_json::to_string(&expected).unwrap();
            assert_eq!(encoded, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<PruneAction>(&encoded).unwrap(),
                expected
            );
        }
        assert_eq!(PruneAction::parse("deleted"), None);
        assert!(serde_json::from_str::<PruneAction>("\"deleted\"").is_err());

        for (raw, expected) in [
            ("kept", GcAction::Kept),
            ("would_remove", GcAction::WouldRemove),
            ("removed", GcAction::Removed),
            ("error", GcAction::Error),
        ] {
            assert_eq!(GcAction::parse(raw), Some(expected));
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
            let encoded = serde_json::to_string(&expected).unwrap();
            assert_eq!(encoded, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<GcAction>(&encoded).unwrap(),
                expected
            );
        }
        assert_eq!(GcAction::parse("purged"), None);
        assert!(serde_json::from_str::<GcAction>("\"purged\"").is_err());
    }
}
