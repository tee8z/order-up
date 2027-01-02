//! Automated safe worktree pruning and expired trash garbage collection (`LAB-162`).
//!
//! Integrates `order-up-gate::worktree` (`prune_worktrees` and `gc_trash`) into
//! `order-up-controller`:
//! - **Post-merge hook** (`land_queue`): after a PR or batch lands on an enrolled
//!   repository whose local checkout exists on disk, spawns a non-blocking,
//!   single-flight `prune_worktrees` pass (`apply: true, stop: false, force: false`).
//! - **Periodic sweep** (`controller` / `builder_watcher`): runs on a persisted
//!   bounded schedule (default every 6h) or early on builder disk pressure
//!   (bounded by a 30m cooldown) to purge expired trash (`gc_trash`) and safely
//!   trash clean, merged, idle linked worktrees (`prune_worktrees`).
//!
//! Safety invariants enforced unconditionally in automated maintenance:
//! - `apply: true`, `stop: false`, `force: false` — never sends SIGTERM/SIGKILL
//!   to live processes and never bypasses teardown failures.
//! - `gc_trash` runs with `all: false` and `ttl_override_hours: None` — only
//!   permanently deletes entries past their own recorded expiration timestamp.
//! - Never prunes the main worktree, bare repos, locked worktrees, dirty/unpushed/
//!   unmerged branches, worktrees with in-progress git operations, or worktrees
//!   with active processes/open file descriptors (enforced by `order-up-gate`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Result};
use order_up_core::config::{ProjectRegistry, TargetProfile};
use order_up_db::OrderUpWriteDb;
use order_up_gate::worktree::git::discover_repo_lightweight;
use order_up_gate::worktree::state::MAX_TRASH_TTL_HOURS;
use order_up_gate::worktree::{gc_trash, prune_worktrees, PruneMode, PruneOptions};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::builder_watcher::free_disk_bytes;
use crate::config::{expand_tilde, ControllerConfig};

/// SQLite `settings` key storing persisted schedule, backoff, and cumulative counters.
pub const WORKTREE_HYGIENE_SETTING_KEY: &str = "worktree_hygiene_state";

/// Default periodic sweep interval (6 hours).
pub const DEFAULT_PERIODIC_INTERVAL_SECS: u64 = 6 * 3600;
/// Minimum allowed periodic sweep interval (5 minutes).
pub const MIN_PERIODIC_INTERVAL_SECS: u64 = 300;
/// Maximum allowed periodic sweep interval (7 days).
pub const MAX_PERIODIC_INTERVAL_SECS: u64 = 7 * 24 * 3600;
/// Minimum cooldown between disk-pressure-triggered early sweeps (30 minutes).
pub const DEFAULT_DISK_PRESSURE_COOLDOWN_SECS: u64 = 1800;
/// Cadence for cheap `statvfs` disk-pressure probes inside `Controller::run_tick` (5 minutes).
pub const DISK_CHECK_INTERVAL_SECS: u64 = 300;
/// Short retry floor when a periodic sweep skips a repo due to an in-flight hygiene task (5 minutes).
pub const IN_FLIGHT_RETRY_SECS: i64 = 300;
/// Bounded retry backoff schedule on sweep errors: 5m -> 15m -> 30m -> 1h -> 6h.
pub const WORKTREE_HYGIENE_BACKOFF_SECS: [i64; 5] = [300, 900, 1800, 3600, 6 * 3600];

fn default_true() -> bool {
    true
}

fn default_periodic_interval_secs() -> u64 {
    DEFAULT_PERIODIC_INTERVAL_SECS
}

/// Configuration for automated worktree pruning and trash GC in `ControllerConfig`.
///
/// Automated maintenance never kills active processes (`stop: false`, `force: false`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeHygieneConfig {
    /// Master switch for automated worktree hygiene (default `true`).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Trigger non-blocking safe prune on a repo after Land Queue lands a PR/batch (default `true`).
    #[serde(default = "default_true")]
    pub post_merge_prune: bool,
    /// Run periodic expired-trash GC + safe prune sweep across enrolled checkouts (default `true`).
    #[serde(default = "default_true")]
    pub periodic_sweep: bool,
    /// Interval between periodic sweeps in seconds (default 6h = 21600s, clamped 300..=604800).
    #[serde(default = "default_periodic_interval_secs")]
    pub periodic_interval_secs: u64,
    /// Optional retention override in hours for newly trashed worktrees (`None` uses the repo's
    /// `.order-up.toml` `[worktree].trash_ttl_hours` or the 24h default; clamped to `1..=720`).
    #[serde(default)]
    pub trash_ttl_hours: Option<u64>,
    /// Allow querying `gh` CLI for squash-merged PR detection when local refs lag (default `true`).
    #[serde(default = "default_true")]
    pub use_gh: bool,
    /// Delete local branch after safely moving a merged worktree to trash (default `false`).
    #[serde(default)]
    pub delete_branch: bool,
    /// Trigger an early sweep when free disk drops below `min_free_disk_bytes`, bounded by a
    /// 30-minute cooldown (default `true`).
    #[serde(default = "default_true")]
    pub sweep_on_disk_pressure: bool,
    /// Optional explicit local checkout paths keyed by enrolled `target_id` or `owner/repo`
    /// (takes precedence over `ControllerConfig.repositories` for matching targets).
    #[serde(default)]
    pub checkout_paths: BTreeMap<String, PathBuf>,
}

impl Default for WorktreeHygieneConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            post_merge_prune: true,
            periodic_sweep: true,
            periodic_interval_secs: DEFAULT_PERIODIC_INTERVAL_SECS,
            trash_ttl_hours: None,
            use_gh: true,
            delete_branch: false,
            sweep_on_disk_pressure: true,
            checkout_paths: BTreeMap::new(),
        }
    }
}

impl WorktreeHygieneConfig {
    /// Periodic interval clamped to `[MIN_PERIODIC_INTERVAL_SECS, MAX_PERIODIC_INTERVAL_SECS]`.
    pub fn effective_interval_secs(&self) -> u64 {
        self.periodic_interval_secs
            .clamp(MIN_PERIODIC_INTERVAL_SECS, MAX_PERIODIC_INTERVAL_SECS)
    }

    /// Optional trash TTL override clamped to `1..=MAX_TRASH_TTL_HOURS`.
    pub fn effective_ttl_hours(&self) -> Option<u64> {
        self.trash_ttl_hours
            .map(|h| h.clamp(1, MAX_TRASH_TTL_HOURS))
    }

    /// Build safe `order_up_gate::worktree::PruneOptions` with `PruneMode::safe_apply()`
    /// (never stopping active processes, forcing, or executing repo teardown hooks).
    pub fn to_prune_options(&self) -> PruneOptions {
        PruneOptions {
            base_override: None,
            mode: PruneMode::safe_apply(),
            ttl_hours: self.effective_ttl_hours(),
            no_gh: !self.use_gh,
            delete_branch: self.delete_branch,
        }
    }

    /// Validate configured checkout paths (rejecting `..` traversal and relative paths) and expand `~` prefixes.
    pub fn validate_and_expand(&mut self) -> Result<()> {
        let mut expanded = BTreeMap::new();
        for (key, raw_path) in &self.checkout_paths {
            validate_checkout_path(raw_path)?;
            let exp = expand_tilde(raw_path);
            validate_checkout_path(&exp)?;
            if !exp.is_absolute() {
                bail!(
                    "worktree_hygiene checkout path for `{key}` must be an absolute path after `~` expansion"
                );
            }
            expanded.insert(key.clone(), exp);
        }
        self.checkout_paths = expanded;
        self.periodic_interval_secs = self.effective_interval_secs();
        self.trash_ttl_hours = self.effective_ttl_hours();
        Ok(())
    }
}

/// Reason a periodic worktree hygiene sweep was initiated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorktreeSweepTrigger {
    Periodic,
    DiskPressure,
    Manual,
}

impl WorktreeSweepTrigger {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Periodic => "periodic",
            Self::DiskPressure => "disk_pressure",
            Self::Manual => "manual",
        }
    }
}

/// Summary returned by a single worktree hygiene sweep across enrolled local checkouts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorktreeSweepReport {
    pub repos_scanned: usize,
    pub repos_skipped_in_flight: usize,
    pub pruned_count: usize,
    pub prune_skipped_count: usize,
    pub gc_purged_count: usize,
    pub gc_kept_count: usize,
    pub gc_freed_bytes: u64,
    pub error_count: usize,
    pub first_error: Option<String>,
}

/// Persisted scheduler, backoff, and cumulative telemetry counters stored under
/// `settings["worktree_hygiene_state"]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeHygieneState {
    #[serde(default)]
    pub next_sweep_unix: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sweep_unix: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_disk_pressure_sweep_unix: Option<i64>,
    #[serde(default)]
    pub fail_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub pruned_total: u64,
    #[serde(default)]
    pub trash_reclaimed_bytes_total: u64,
    #[serde(default)]
    pub gc_purged_total: u64,
    #[serde(default)]
    pub errors_total: u64,
}

impl WorktreeHygieneState {
    pub fn from_setting(val: Option<Value>) -> Self {
        val.and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default()
    }

    pub fn is_periodic_due(&self, now_unix: i64, interval_secs: u64) -> bool {
        let interval =
            interval_secs.clamp(MIN_PERIODIC_INTERVAL_SECS, MAX_PERIODIC_INTERVAL_SECS) as i64;
        now_unix >= self.next_sweep_unix || self.next_sweep_unix > now_unix.saturating_add(interval)
    }

    pub fn is_disk_pressure_due(&self, now_unix: i64, cooldown_secs: u64) -> bool {
        let cd = cooldown_secs as i64;
        self.last_sweep_unix
            .is_none_or(|prev| now_unix.saturating_sub(prev) >= cd)
            && self
                .last_disk_pressure_sweep_unix
                .is_none_or(|prev| now_unix.saturating_sub(prev) >= cd)
    }

    /// Decide whether a background sweep should launch now (and why).
    pub fn due_trigger(
        &self,
        now_unix: i64,
        cfg: &WorktreeHygieneConfig,
        disk_pressure: bool,
    ) -> Option<WorktreeSweepTrigger> {
        if !cfg.enabled || !cfg.periodic_sweep {
            return None;
        }
        if self.is_periodic_due(now_unix, cfg.effective_interval_secs()) {
            return Some(WorktreeSweepTrigger::Periodic);
        }
        if cfg.sweep_on_disk_pressure
            && disk_pressure
            && self.is_disk_pressure_due(now_unix, DEFAULT_DISK_PRESSURE_COOLDOWN_SECS)
        {
            return Some(WorktreeSweepTrigger::DiskPressure);
        }
        None
    }

    pub fn record_sweep_outcome(
        &mut self,
        now_unix: i64,
        interval_secs: u64,
        trigger: WorktreeSweepTrigger,
        report: &WorktreeSweepReport,
    ) {
        self.pruned_total = self.pruned_total.saturating_add(report.pruned_count as u64);
        self.trash_reclaimed_bytes_total = self
            .trash_reclaimed_bytes_total
            .saturating_add(report.gc_freed_bytes);
        self.gc_purged_total = self
            .gc_purged_total
            .saturating_add(report.gc_purged_count as u64);
        self.errors_total = self.errors_total.saturating_add(report.error_count as u64);
        self.last_sweep_unix = Some(now_unix);
        if trigger == WorktreeSweepTrigger::DiskPressure {
            self.last_disk_pressure_sweep_unix = Some(now_unix);
        }

        let interval =
            interval_secs.clamp(MIN_PERIODIC_INTERVAL_SECS, MAX_PERIODIC_INTERVAL_SECS) as i64;
        if report.error_count == 0 {
            self.fail_count = 0;
            self.last_error = None;
            if report.repos_skipped_in_flight > 0 {
                let retry_delay = IN_FLIGHT_RETRY_SECS.min(interval);
                self.next_sweep_unix = now_unix.saturating_add(retry_delay);
            } else {
                self.next_sweep_unix = now_unix.saturating_add(interval);
            }
        } else {
            let idx = (self.fail_count as usize).min(WORKTREE_HYGIENE_BACKOFF_SECS.len() - 1);
            let delay = WORKTREE_HYGIENE_BACKOFF_SECS[idx].min(interval);
            self.fail_count = self.fail_count.saturating_add(1);
            self.last_error = report.first_error.as_deref().map(sanitize_error);
            self.next_sweep_unix = now_unix.saturating_add(delay);
        }
    }

    /// Increment counters from a post-merge prune or partial cancelled sweep without
    /// perturbing the periodic sweep schedule.
    pub fn record_counter_deltas(
        &mut self,
        pruned: u64,
        gc_purged: u64,
        gc_freed_bytes: u64,
        errors: u64,
        error_msg: Option<&str>,
    ) {
        self.pruned_total = self.pruned_total.saturating_add(pruned);
        self.gc_purged_total = self.gc_purged_total.saturating_add(gc_purged);
        self.trash_reclaimed_bytes_total = self
            .trash_reclaimed_bytes_total
            .saturating_add(gc_freed_bytes);
        self.errors_total = self.errors_total.saturating_add(errors);
        if errors > 0 {
            if let Some(msg) = error_msg {
                self.last_error = Some(sanitize_error(msg));
            }
        }
    }
}

/// Shared runtime state preventing concurrent worktree hygiene mutations on the same
/// canonical repository or shared `git_common_dir` and tracking spawned post-merge tasks
/// for clean cooperative shutdown/draining.
#[derive(Default)]
pub struct WorktreeHygieneRuntime {
    in_flight: Mutex<BTreeSet<PathBuf>>,
    in_flight_common_dirs: Mutex<BTreeSet<PathBuf>>,
    post_merge_tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl WorktreeHygieneRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquire a single-flight lock for `canonical_path`, returning `None` if already active.
    pub fn try_acquire_repo(
        self: &Arc<Self>,
        canonical_path: PathBuf,
    ) -> Option<RepoInFlightGuard> {
        let mut guard = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.insert(canonical_path.clone()) {
            return None;
        }
        Some(RepoInFlightGuard {
            runtime: Arc::clone(self),
            path: canonical_path,
        })
    }

    /// Acquire a single-flight lock for a Git repository's `git_common_dir`, returning `None`
    /// if another hygiene task (including one targeting a sibling linked worktree) is already
    /// operating on the same underlying Git repository.
    pub fn try_acquire_common_dir(
        self: &Arc<Self>,
        git_common_dir: PathBuf,
    ) -> Option<CommonDirInFlightGuard> {
        let key = fs::canonicalize(&git_common_dir).unwrap_or(git_common_dir);
        let mut guard = self
            .in_flight_common_dirs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !guard.insert(key.clone()) {
            return None;
        }
        Some(CommonDirInFlightGuard {
            runtime: Arc::clone(self),
            common_dir: key,
        })
    }

    /// Returns `true` when `git_common_dir` is currently held by an active hygiene task.
    pub fn is_common_dir_in_flight(&self, git_common_dir: &Path) -> bool {
        let key = fs::canonicalize(git_common_dir).unwrap_or_else(|_| git_common_dir.to_path_buf());
        self.in_flight_common_dirs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&key)
    }

    fn register_post_merge_task(&self, handle: JoinHandle<()>) {
        let mut tasks = self
            .post_merge_tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        tasks.retain(|h| !h.is_finished());
        tasks.push(handle);
    }

    /// Await all currently tracked post-merge prune tasks cooperatively without aborting them.
    pub async fn drain_post_merge(&self) {
        loop {
            let handles: Vec<JoinHandle<()>> = {
                let mut tasks = self
                    .post_merge_tasks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *tasks)
            };
            if handles.is_empty() {
                break;
            }
            for handle in handles {
                let _ = handle.await;
            }
        }
    }
}

/// RAII single-flight guard releasing a repository path from [`WorktreeHygieneRuntime`] on drop.
pub struct RepoInFlightGuard {
    runtime: Arc<WorktreeHygieneRuntime>,
    path: PathBuf,
}

impl Drop for RepoInFlightGuard {
    fn drop(&mut self) {
        let mut guard = self
            .runtime
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.path);
    }
}

/// RAII single-flight guard releasing a `git_common_dir` from [`WorktreeHygieneRuntime`] on drop.
pub struct CommonDirInFlightGuard {
    runtime: Arc<WorktreeHygieneRuntime>,
    common_dir: PathBuf,
}

impl Drop for CommonDirInFlightGuard {
    fn drop(&mut self) {
        let mut guard = self
            .runtime
            .in_flight_common_dirs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.common_dir);
    }
}

/// One resolved local checkout belonging to an enrolled repository target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrolledCheckout {
    /// Enrolled target identifier (or config key) used for structured logs without leaking full paths.
    pub label: String,
    pub path: PathBuf,
}

/// Reject checkout paths containing `..` parent traversal components.
pub fn validate_checkout_path(path: &Path) -> Result<()> {
    if path.as_os_str().is_empty() {
        bail!("worktree_hygiene checkout path must not be empty");
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        bail!("worktree_hygiene checkout path must not contain parent directory (`..`) components");
    }
    Ok(())
}

/// Returns `true` when `raw` looks like a remote git URL rather than a local filesystem path.
pub fn looks_like_remote_url(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return true;
    }
    if trimmed.contains("://") || trimmed.starts_with("git@") {
        return true;
    }
    // SCP-like remote syntax: `[user@]host:org/repo.git` (colon before any path separator,
    // excluding Windows single-letter drive prefixes like `C:\...` and relative paths).
    if let Some(colon_idx) = trimmed.find(':') {
        let before_colon = &trimmed[..colon_idx];
        let after_colon = &trimmed[colon_idx + 1..];
        let is_windows_drive = before_colon.len() == 1
            && before_colon.as_bytes()[0].is_ascii_alphabetic()
            && after_colon.starts_with(['\\', '/']);
        if !before_colon.is_empty()
            && !after_colon.is_empty()
            && !before_colon.contains('/')
            && !before_colon.contains('\\')
            && before_colon != "."
            && before_colon != ".."
            && !is_windows_drive
        {
            return true;
        }
    }
    false
}

fn is_non_symlink_file(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .map(|m| !m.file_type().is_symlink() && m.file_type().is_file())
        .unwrap_or(false)
}

fn is_non_symlink_dir(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .map(|m| !m.file_type().is_symlink() && m.file_type().is_dir())
        .unwrap_or(false)
}

/// Returns `true` when `dir` is either a standard working checkout (non-symlink `.git` dir or
/// file) or a bare repository that actually manages linked worktrees or worktree trash.
fn is_hygiene_eligible_git_repo(dir: &Path) -> bool {
    if let Ok(git_meta) = fs::symlink_metadata(dir.join(".git")) {
        let ft = git_meta.file_type();
        return !ft.is_symlink() && (ft.is_dir() || ft.is_file());
    }
    let is_bare_git =
        is_non_symlink_file(&dir.join("HEAD")) && is_non_symlink_dir(&dir.join("objects"));
    is_bare_git
        && (is_non_symlink_dir(&dir.join("worktrees"))
            || is_non_symlink_dir(&dir.join("order-up-worktree")))
}

/// Validate and canonicalize a candidate local git checkout directory, returning `None` if
/// absent, relative, symlinked, unsafe (`..`), or not an eligible git repository.
pub fn resolve_local_git_checkout(raw_path: &Path) -> Option<PathBuf> {
    validate_checkout_path(raw_path).ok()?;
    let expanded = expand_tilde(raw_path);
    validate_checkout_path(&expanded).ok()?;
    if !expanded.is_absolute() {
        return None;
    }
    // Strip trailing slashes and trailing `/.` before `lstat` because on Linux
    // `symlink_metadata("/tmp/link/")` follows the symlink.
    let normalized: PathBuf = expanded.components().collect();
    let meta = fs::symlink_metadata(&normalized).ok()?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return None;
    }
    if !is_hygiene_eligible_git_repo(&normalized) {
        return None;
    }
    fs::canonicalize(&normalized).ok()
}

fn candidate_paths_for_target(
    config: &ControllerConfig,
    target_id: &str,
    profile: &TargetProfile,
) -> Vec<PathBuf> {
    let mut explicit = Vec::new();
    if let Some(p) = config.worktree_hygiene.checkout_paths.get(target_id) {
        explicit.push(p.clone());
    }
    for (k, p) in &config.worktree_hygiene.checkout_paths {
        if k != target_id && k.eq_ignore_ascii_case(&profile.repository) {
            explicit.push(p.clone());
        }
    }
    if !explicit.is_empty() {
        return explicit;
    }
    if let Some(raw) = config.repositories.get(target_id) {
        let trimmed = raw.trim();
        if !looks_like_remote_url(trimmed) {
            return vec![PathBuf::from(trimmed)];
        }
    }
    Vec::new()
}

/// Resolve deduplicated local git checkout path(s) for a single enrolled target.
pub fn resolve_target_checkouts(
    config: &ControllerConfig,
    target_id: &str,
    profile: &TargetProfile,
) -> Vec<EnrolledCheckout> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for raw in candidate_paths_for_target(config, target_id, profile) {
        if let Some(canonical) = resolve_local_git_checkout(&raw) {
            if seen.insert(canonical.clone()) {
                out.push(EnrolledCheckout {
                    label: target_id.to_owned(),
                    path: canonical,
                });
            }
        }
    }
    out
}

/// Resolve deduplicated local git checkouts across all enrolled targets in `registry`
/// (or explicit `checkout_paths` / local `config.repositories` when `registry` is empty).
pub fn resolve_enrolled_checkouts(
    config: &ControllerConfig,
    registry: &ProjectRegistry,
) -> Vec<EnrolledCheckout> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();

    if !registry.targets.is_empty() {
        for (target_id, profile) in &registry.targets {
            for checkout in resolve_target_checkouts(config, target_id, profile) {
                if seen.insert(checkout.path.clone()) {
                    out.push(checkout);
                }
            }
        }
        // Also honor any explicit operator-configured `worktree_hygiene.checkout_paths` entries.
        for (key, raw_path) in &config.worktree_hygiene.checkout_paths {
            if let Some(canonical) = resolve_local_git_checkout(raw_path) {
                if seen.insert(canonical.clone()) {
                    out.push(EnrolledCheckout {
                        label: key.clone(),
                        path: canonical,
                    });
                }
            }
        }
    } else {
        for (key, raw_path) in &config.worktree_hygiene.checkout_paths {
            if let Some(canonical) = resolve_local_git_checkout(raw_path) {
                if seen.insert(canonical.clone()) {
                    out.push(EnrolledCheckout {
                        label: key.clone(),
                        path: canonical,
                    });
                }
            }
        }
        for (key, raw) in &config.repositories {
            let trimmed = raw.trim();
            if !looks_like_remote_url(trimmed) {
                if let Some(canonical) = resolve_local_git_checkout(Path::new(trimmed)) {
                    if seen.insert(canonical.clone()) {
                        out.push(EnrolledCheckout {
                            label: key.clone(),
                            path: canonical,
                        });
                    }
                }
            }
        }
    }

    out
}

/// Returns `true` when `state_dir`'s filesystem free space is below `min_free_disk_bytes`.
pub fn is_disk_pressure(state_dir: &Path, min_free_disk_bytes: u64) -> bool {
    if min_free_disk_bytes == 0 {
        return false;
    }
    free_disk_bytes(state_dir).is_some_and(|free| free < min_free_disk_bytes)
}

pub async fn load_worktree_hygiene_state(db: &OrderUpWriteDb) -> WorktreeHygieneState {
    let stored = db
        .setting_value(WORKTREE_HYGIENE_SETTING_KEY)
        .await
        .ok()
        .flatten();
    WorktreeHygieneState::from_setting(stored)
}

pub async fn persist_sweep_outcome(
    db: &OrderUpWriteDb,
    now_unix: i64,
    interval_secs: u64,
    trigger: WorktreeSweepTrigger,
    report: &WorktreeSweepReport,
) -> Result<WorktreeHygieneState> {
    let report_arc = Arc::new(report.clone());
    let updated = crate::retry_idempotent_write(|| {
        let rep = Arc::clone(&report_arc);
        db.update_setting_atomic(WORKTREE_HYGIENE_SETTING_KEY.to_owned(), move |prev| {
            let mut state = WorktreeHygieneState::from_setting(prev);
            state.record_sweep_outcome(now_unix, interval_secs, trigger, &rep);
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

pub async fn persist_counter_deltas(
    db: &OrderUpWriteDb,
    pruned: u64,
    gc_purged: u64,
    gc_freed_bytes: u64,
    errors: u64,
    error_msg: Option<String>,
) -> Result<WorktreeHygieneState> {
    let err_arc = Arc::new(error_msg);
    let updated = crate::retry_idempotent_write(|| {
        let err_inner = Arc::clone(&err_arc);
        db.update_setting_atomic(WORKTREE_HYGIENE_SETTING_KEY.to_owned(), move |prev| {
            let mut state = WorktreeHygieneState::from_setting(prev);
            state.record_counter_deltas(
                pruned,
                gc_purged,
                gc_freed_bytes,
                errors,
                err_inner.as_deref(),
            );
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

/// Spawn best-effort, non-blocking post-merge worktree pruning for an enrolled target
/// whose PR/batch just landed. Returns the number of background prune tasks spawned.
///
/// Never blocks the caller, never fails the merge record, and never force-kills processes.
pub fn spawn_post_merge_prune(
    config: &ControllerConfig,
    db: Arc<OrderUpWriteDb>,
    runtime: Arc<WorktreeHygieneRuntime>,
    target_id: &str,
    profile: &TargetProfile,
) -> usize {
    if !config.worktree_hygiene.enabled || !config.worktree_hygiene.post_merge_prune {
        return 0;
    }
    let checkouts = resolve_target_checkouts(config, target_id, profile);
    if checkouts.is_empty() {
        return 0;
    }

    let opts = config.worktree_hygiene.to_prune_options();
    let mut spawned = 0usize;

    for checkout in checkouts {
        let Some(guard) = runtime.try_acquire_repo(checkout.path.clone()) else {
            tracing::debug!(
                target = %checkout.label,
                trigger = "post_merge",
                "order-up worktree hygiene: repo already in flight; skipping post-merge prune"
            );
            continue;
        };

        let db_c = Arc::clone(&db);
        let runtime_c = Arc::clone(&runtime);
        let opts_c = opts.clone();
        let label = checkout.label;
        let path = checkout.path;

        let handle = tokio::spawn(async move {
            let join_res = tokio::task::spawn_blocking(move || {
                let _in_flight = guard;
                let _common_guard = match discover_repo_lightweight(&path) {
                    Ok((light, _)) => {
                        match runtime_c.try_acquire_common_dir(light.git_common_dir) {
                            Some(cg) => Some(cg),
                            None => return Ok(None),
                        }
                    }
                    Err(_) => None,
                };
                prune_worktrees(&path, &opts_c).map(Some)
            })
            .await;

            match join_res {
                Ok(Ok(None)) => {
                    tracing::debug!(
                        target = %label,
                        trigger = "post_merge",
                        "order-up worktree hygiene: repo git_common_dir already in flight; skipping post-merge prune"
                    );
                }
                Ok(Ok(Some(report))) => {
                    let first_err = report.items.iter().find_map(|i| i.error.clone());
                    if report.pruned_count > 0 || report.error_count > 0 {
                        tracing::info!(
                            target = %label,
                            trigger = "post_merge",
                            pruned = report.pruned_count,
                            skipped = report.skipped_count,
                            errors = report.error_count,
                            reclaimable_bytes = report.reclaimable_bytes,
                            "order-up worktree hygiene: post-merge prune completed"
                        );
                        if let Err(err) = persist_counter_deltas(
                            &db_c,
                            report.pruned_count as u64,
                            0,
                            0,
                            report.error_count as u64,
                            first_err,
                        )
                        .await
                        {
                            tracing::warn!(
                                target = %label,
                                error = %err,
                                "order-up worktree hygiene: failed to persist post-merge metrics"
                            );
                        }
                    } else {
                        tracing::debug!(
                            target = %label,
                            trigger = "post_merge",
                            skipped = report.skipped_count,
                            "order-up worktree hygiene: post-merge prune found no eligible worktrees"
                        );
                    }
                }
                Ok(Err(err)) => {
                    let msg = sanitize_error(&err.to_string());
                    tracing::warn!(
                        target = %label,
                        trigger = "post_merge",
                        error = %msg,
                        "order-up worktree hygiene: post-merge prune failed"
                    );
                    let _ = persist_counter_deltas(&db_c, 0, 0, 0, 1, Some(msg)).await;
                }
                Err(join_err) => {
                    let msg = sanitize_error(&format!("post-merge prune task failed: {join_err}"));
                    tracing::warn!(
                        target = %label,
                        trigger = "post_merge",
                        error = %msg,
                        "order-up worktree hygiene: post-merge blocking task panicked"
                    );
                    let _ = persist_counter_deltas(&db_c, 0, 0, 0, 1, Some(msg)).await;
                }
            }
        });

        runtime.register_post_merge_task(handle);
        spawned += 1;
    }

    spawned
}

struct SingleRepoSweepOutcome {
    skipped_duplicate: bool,
    skipped_in_flight: bool,
    pruned_count: usize,
    prune_skipped_count: usize,
    gc_purged_count: usize,
    gc_kept_count: usize,
    gc_freed_bytes: u64,
    error_count: usize,
    first_error: Option<String>,
}

fn sweep_single_repo_blocking(
    repo_path: &Path,
    opts: &PruneOptions,
    runtime: &Arc<WorktreeHygieneRuntime>,
    seen_common_dirs: &mut BTreeSet<PathBuf>,
) -> SingleRepoSweepOutcome {
    let mut out = SingleRepoSweepOutcome {
        skipped_duplicate: false,
        skipped_in_flight: false,
        pruned_count: 0,
        prune_skipped_count: 0,
        gc_purged_count: 0,
        gc_kept_count: 0,
        gc_freed_bytes: 0,
        error_count: 0,
        first_error: None,
    };

    let _common_dir_guard = if let Ok((light, _)) = discover_repo_lightweight(repo_path) {
        let common_dir = fs::canonicalize(&light.git_common_dir).unwrap_or(light.git_common_dir);
        if seen_common_dirs.contains(&common_dir) {
            out.skipped_duplicate = true;
            return out;
        }
        let Some(cg) = runtime.try_acquire_common_dir(common_dir.clone()) else {
            out.skipped_in_flight = true;
            return out;
        };
        seen_common_dirs.insert(common_dir);
        Some(cg)
    } else {
        None
    };

    // 1. Purge expired trash entries first (reclaims disk immediately without shortening TTLs).
    match gc_trash(repo_path, true, false, None) {
        Ok(gc) => {
            out.gc_purged_count = gc.removed_count;
            out.gc_kept_count = gc.kept_count;
            out.gc_freed_bytes = gc.freed_bytes;
            out.error_count = out.error_count.saturating_add(gc.error_count);
            if out.first_error.is_none() {
                out.first_error = gc.items.into_iter().find_map(|item| item.error);
            }
        }
        Err(err) => {
            out.error_count = out.error_count.saturating_add(1);
            if out.first_error.is_none() {
                out.first_error = Some(err.to_string());
            }
        }
    }

    // 2. Safely move clean, merged, idle linked worktrees into 24h trash (`stop: false, force: false`).
    match prune_worktrees(repo_path, opts) {
        Ok(pr) => {
            out.pruned_count = pr.pruned_count;
            out.prune_skipped_count = pr.skipped_count;
            out.error_count = out.error_count.saturating_add(pr.error_count);
            if out.first_error.is_none() {
                out.first_error = pr.items.into_iter().find_map(|item| item.error);
            }
        }
        Err(err) => {
            out.error_count = out.error_count.saturating_add(1);
            if out.first_error.is_none() {
                out.first_error = Some(err.to_string());
            }
        }
    }

    out
}

/// Run one complete worktree hygiene sweep (`gc_trash` + safe `prune_worktrees`) across all
/// enrolled local checkouts, persisting counters and schedule state in SQLite.
pub async fn run_hygiene_sweep(
    config: &ControllerConfig,
    registry: &ProjectRegistry,
    db: &OrderUpWriteDb,
    runtime: &Arc<WorktreeHygieneRuntime>,
    trigger: WorktreeSweepTrigger,
    cancel: CancellationToken,
) -> Result<(WorktreeSweepReport, Option<WorktreeHygieneState>)> {
    if !config.worktree_hygiene.enabled {
        return Ok((WorktreeSweepReport::default(), None));
    }
    if trigger != WorktreeSweepTrigger::Manual && !config.worktree_hygiene.periodic_sweep {
        return Ok((WorktreeSweepReport::default(), None));
    }
    if trigger == WorktreeSweepTrigger::DiskPressure
        && !config.worktree_hygiene.sweep_on_disk_pressure
    {
        return Ok((WorktreeSweepReport::default(), None));
    }

    let checkouts = resolve_enrolled_checkouts(config, registry);
    let opts = config.worktree_hygiene.to_prune_options();
    let mut seen_common_dirs = BTreeSet::new();
    let mut report = WorktreeSweepReport::default();

    for checkout in checkouts {
        if cancel.is_cancelled() {
            break;
        }
        let Some(guard) = runtime.try_acquire_repo(checkout.path.clone()) else {
            report.repos_skipped_in_flight += 1;
            continue;
        };

        let path = checkout.path;
        let label = checkout.label;
        let opts_c = opts.clone();
        let runtime_c = Arc::clone(runtime);

        let join_res = tokio::task::spawn_blocking(move || {
            let _in_flight = guard;
            let sub = sweep_single_repo_blocking(&path, &opts_c, &runtime_c, &mut seen_common_dirs);
            (seen_common_dirs, sub)
        })
        .await;

        match join_res {
            Ok((returned_seen, sub)) => {
                seen_common_dirs = returned_seen;
                if sub.skipped_in_flight {
                    report.repos_skipped_in_flight += 1;
                    tracing::debug!(
                        target = %label,
                        trigger = trigger.as_str(),
                        "order-up worktree hygiene: repo git_common_dir already in flight; skipping in sweep"
                    );
                    continue;
                }
                if sub.skipped_duplicate {
                    continue;
                }
                report.repos_scanned += 1;
                report.pruned_count = report.pruned_count.saturating_add(sub.pruned_count);
                report.prune_skipped_count = report
                    .prune_skipped_count
                    .saturating_add(sub.prune_skipped_count);
                report.gc_purged_count = report.gc_purged_count.saturating_add(sub.gc_purged_count);
                report.gc_kept_count = report.gc_kept_count.saturating_add(sub.gc_kept_count);
                report.gc_freed_bytes = report.gc_freed_bytes.saturating_add(sub.gc_freed_bytes);
                report.error_count = report.error_count.saturating_add(sub.error_count);
                if report.first_error.is_none() {
                    report.first_error = sub.first_error;
                }
                if sub.pruned_count > 0 || sub.gc_purged_count > 0 || sub.error_count > 0 {
                    tracing::info!(
                        target = %label,
                        trigger = trigger.as_str(),
                        pruned = sub.pruned_count,
                        prune_skipped = sub.prune_skipped_count,
                        gc_purged = sub.gc_purged_count,
                        gc_kept = sub.gc_kept_count,
                        gc_freed_bytes = sub.gc_freed_bytes,
                        errors = sub.error_count,
                        "order-up worktree hygiene: repo sweep finished"
                    );
                }
            }
            Err(join_err) => {
                report.error_count = report.error_count.saturating_add(1);
                if report.first_error.is_none() {
                    report.first_error = Some(format!("repo sweep task failed: {join_err}"));
                }
                tracing::warn!(
                    target = %label,
                    trigger = trigger.as_str(),
                    error = %join_err,
                    "order-up worktree hygiene: repo sweep task panicked; stopping sweep to preserve partial report"
                );
                break;
            }
        }
    }

    let now_unix = db.now().unix_timestamp();
    let updated_state = if cancel.is_cancelled() {
        if report.pruned_count > 0 || report.gc_purged_count > 0 || report.error_count > 0 {
            persist_counter_deltas(
                db,
                report.pruned_count as u64,
                report.gc_purged_count as u64,
                report.gc_freed_bytes,
                report.error_count as u64,
                report.first_error.clone(),
            )
            .await
            .ok()
        } else {
            None
        }
    } else {
        let interval = config.worktree_hygiene.effective_interval_secs();
        Some(persist_sweep_outcome(db, now_unix, interval, trigger, &report).await?)
    };

    tracing::info!(
        trigger = trigger.as_str(),
        repos_scanned = report.repos_scanned,
        repos_skipped_in_flight = report.repos_skipped_in_flight,
        pruned = report.pruned_count,
        gc_purged = report.gc_purged_count,
        gc_freed_bytes = report.gc_freed_bytes,
        errors = report.error_count,
        cancelled = cancel.is_cancelled(),
        "order-up worktree hygiene: sweep summary"
    );

    Ok((report, updated_state))
}

fn sanitize_error(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c == '\n' || c == '\r' || c.is_control() {
                ' '
            } else {
                c
            }
        })
        .take(256)
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Append low-cardinality Prometheus worktree hygiene metrics to `lines` (no trailing newline)
/// using `prefix` (e.g. `"kitchen_worktree"` for `kitchen.prom` textfile export or
/// `"order_up_worktree"` for `order-up-server` `/metrics`).
pub fn append_prometheus_metrics_with_prefix(
    lines: &mut Vec<String>,
    prefix: &str,
    state: &WorktreeHygieneState,
) {
    lines.push(format!(
        "# HELP {prefix}_pruned_total Total linked worktrees moved to trash by automated worktree hygiene."
    ));
    lines.push(format!("# TYPE {prefix}_pruned_total counter"));
    lines.push(format!("{prefix}_pruned_total {}", state.pruned_total));

    lines.push(format!(
        "# HELP {prefix}_trash_reclaimed_bytes_total Total bytes reclaimed from expired worktree trash by automated GC."
    ));
    lines.push(format!(
        "# TYPE {prefix}_trash_reclaimed_bytes_total counter"
    ));
    lines.push(format!(
        "{prefix}_trash_reclaimed_bytes_total {}",
        state.trash_reclaimed_bytes_total
    ));

    lines.push(format!(
        "# HELP {prefix}_gc_purged_total Total expired worktree trash entries permanently purged by automated GC."
    ));
    lines.push(format!("# TYPE {prefix}_gc_purged_total counter"));
    lines.push(format!(
        "{prefix}_gc_purged_total {}",
        state.gc_purged_total
    ));

    lines.push(format!(
        "# HELP {prefix}_hygiene_errors_total Total errors encountered during automated worktree pruning or trash GC."
    ));
    lines.push(format!("# TYPE {prefix}_hygiene_errors_total counter"));
    lines.push(format!(
        "{prefix}_hygiene_errors_total {}",
        state.errors_total
    ));

    let last_sweep = state.last_sweep_unix.unwrap_or(0).max(0);
    lines.push(format!(
        "# HELP {prefix}_last_sweep_timestamp_seconds Unix timestamp of the last completed periodic worktree hygiene sweep (0 if never run)."
    ));
    lines.push(format!(
        "# TYPE {prefix}_last_sweep_timestamp_seconds gauge"
    ));
    lines.push(format!(
        "{prefix}_last_sweep_timestamp_seconds {last_sweep}"
    ));
}

/// Append low-cardinality Prometheus worktree hygiene metrics with the `kitchen_worktree` prefix
/// for `kitchen.prom` textfile export (no trailing newline).
pub fn append_prometheus_metrics(lines: &mut Vec<String>, state: &WorktreeHygieneState) {
    append_prometheus_metrics_with_prefix(lines, "kitchen_worktree", state);
}

/// Format low-cardinality Prometheus worktree hygiene metrics with the `order_up_worktree` prefix
/// for `order-up-server` `/metrics` (ending with `\n`).
pub fn format_prometheus_metrics(state: &WorktreeHygieneState) -> String {
    let mut lines = Vec::with_capacity(15);
    append_prometheus_metrics_with_prefix(&mut lines, "order_up_worktree", state);
    lines.join("\n") + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    use order_up_gate::worktree::list_trash;
    use order_up_gate::worktree::state::{
        load_trash_index, save_trash_index, write_trash_manifest, RepoStateLock,
    };

    fn git(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .arg("-c")
            .arg("commit.gpgsign=false")
            .arg("-c")
            .arg("core.hooksPath=/dev/null")
            .args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {} failed in {}: {}",
            args.join(" "),
            dir.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn init_isolated_repo_with_worktrees(root: &Path) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
        let origin = root.join("origin.git");
        let main_wt = root.join("repo");

        fs::create_dir_all(&main_wt).unwrap();
        git(&main_wt, &["init", "-b", "main"]);
        git(&main_wt, &["config", "commit.gpgsign", "false"]);
        fs::write(main_wt.join("README.md"), "hello\n").unwrap();
        git(&main_wt, &["add", "."]);
        git(&main_wt, &["commit", "-m", "initial"]);

        // 1. Clean merged linked worktree.
        let wt_merged = root.join("wt-merged");
        git(
            &main_wt,
            &[
                "worktree",
                "add",
                "-b",
                "feat/merged",
                wt_merged.to_str().unwrap(),
                "main",
            ],
        );
        fs::write(wt_merged.join("merged.txt"), "merged payload data\n").unwrap();
        git(&wt_merged, &["add", "."]);
        git(&wt_merged, &["commit", "-m", "merged work"]);
        git(&main_wt, &["merge", "--ff-only", "feat/merged"]);

        // Seed bare `origin` via `git clone --bare` (never pushing to `main`) so `origin/main` exists.
        git(
            root,
            &[
                "clone",
                "--bare",
                main_wt.to_str().unwrap(),
                origin.to_str().unwrap(),
            ],
        );
        git(
            &main_wt,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        git(&main_wt, &["fetch", "origin"]);

        // 2. Dirty merged linked worktree (must be skipped).
        let wt_dirty = root.join("wt-dirty");
        git(
            &main_wt,
            &[
                "worktree",
                "add",
                "-b",
                "feat/dirty",
                wt_dirty.to_str().unwrap(),
                "main",
            ],
        );
        fs::write(wt_dirty.join("untracked.txt"), "do not delete\n").unwrap();

        // 3. Unmerged/unpushed linked worktree (must be skipped).
        let wt_unmerged = root.join("wt-unmerged");
        git(
            &main_wt,
            &[
                "worktree",
                "add",
                "-b",
                "feat/unmerged",
                wt_unmerged.to_str().unwrap(),
                "main",
            ],
        );
        fs::write(wt_unmerged.join("wip.txt"), "unmerged commit\n").unwrap();
        git(&wt_unmerged, &["add", "."]);
        git(&wt_unmerged, &["commit", "-m", "wip"]);

        (main_wt, wt_merged, wt_dirty, wt_unmerged)
    }

    fn make_test_config(state_dir: PathBuf, hygiene: WorktreeHygieneConfig) -> ControllerConfig {
        let raw = serde_json::json!({
            "state": state_dir,
            "owner": "operator",
            "worktree_hygiene": hygiene,
        });
        serde_json::from_value(raw).expect("deserialize test ControllerConfig")
    }

    fn make_test_profile() -> TargetProfile {
        TargetProfile {
            name: "Demo".to_owned(),
            project: "DEMO".to_owned(),
            repository: "example/demo".to_owned(),
            branch: "main".to_owned(),
            status_context: None,
            deployment: "test".to_owned(),
            manifest: None,
            signoff: false,
            merge_method: None,
            merge: Default::default(),
            post_review_comment: false,
            allow_root_agents_md_edits: false,
            auto_open_pr: true,
            policy_review: None,
            required_actions_checks: None,
            dreams: Default::default(),
            areas: Default::default(),
            nightly: Default::default(),
            pr_advance: Default::default(),
            scorers: Default::default(),
            workflow_proposals: Default::default(),
            post_staging_revert: Default::default(),
            data_tier: Default::default(),
        }
    }

    #[test]
    fn config_deserialization_defaults_and_safety_invariants() {
        let minimal = serde_json::json!({
            "state": "/tmp/order-up-test-state",
            "owner": "operator"
        });
        let cfg: ControllerConfig = serde_json::from_value(minimal).unwrap();
        assert!(cfg.worktree_hygiene.enabled);
        assert!(cfg.worktree_hygiene.post_merge_prune);
        assert!(cfg.worktree_hygiene.periodic_sweep);
        assert_eq!(
            cfg.worktree_hygiene.periodic_interval_secs,
            DEFAULT_PERIODIC_INTERVAL_SECS
        );
        assert_eq!(cfg.worktree_hygiene.trash_ttl_hours, None);
        assert!(cfg.worktree_hygiene.use_gh);
        assert!(!cfg.worktree_hygiene.delete_branch);
        assert!(cfg.worktree_hygiene.sweep_on_disk_pressure);
        assert!(cfg.worktree_hygiene.checkout_paths.is_empty());

        let opts = cfg.worktree_hygiene.to_prune_options();
        assert_eq!(opts.mode, PruneMode::safe_apply());
        assert!(!opts.mode.is_dry_run());
        assert!(
            !opts.mode.stop_policy().allows_stop(),
            "automated prune must never SIGTERM processes"
        );
        assert!(
            !opts.mode.stop_policy().force_kill(),
            "automated prune must never SIGKILL processes"
        );
        assert!(!opts.mode.teardown_policy().is_enabled());
        assert!(!opts.delete_branch);
        assert!(!opts.no_gh);

        let custom = serde_json::json!({
            "state": "/tmp/order-up-test-state",
            "owner": "operator",
            "worktree_hygiene": {
                "enabled": false,
                "post_merge_prune": false,
                "periodic_interval_secs": 10,
                "trash_ttl_hours": 48,
                "use_gh": false,
                "delete_branch": true,
                "sweep_on_disk_pressure": false,
                "checkout_paths": {
                    "demo": "/tmp/demo-checkout"
                }
            }
        });
        let mut custom_cfg: ControllerConfig = serde_json::from_value(custom).unwrap();
        assert!(!custom_cfg.worktree_hygiene.enabled);
        assert!(!custom_cfg.worktree_hygiene.post_merge_prune);
        assert_eq!(
            custom_cfg.worktree_hygiene.effective_interval_secs(),
            MIN_PERIODIC_INTERVAL_SECS
        );
        assert_eq!(custom_cfg.worktree_hygiene.effective_ttl_hours(), Some(48));
        assert!(!custom_cfg.worktree_hygiene.use_gh);
        assert!(custom_cfg.worktree_hygiene.delete_branch);
        assert!(!custom_cfg.worktree_hygiene.sweep_on_disk_pressure);
        custom_cfg.worktree_hygiene.validate_and_expand().unwrap();
        let custom_opts = custom_cfg.worktree_hygiene.to_prune_options();
        assert_eq!(custom_opts.mode, PruneMode::safe_apply());
        assert!(!custom_opts.mode.is_dry_run());
        assert!(!custom_opts.mode.stop_policy().allows_stop());
        assert!(!custom_opts.mode.stop_policy().force_kill());
        assert!(!custom_opts.mode.teardown_policy().is_enabled());
        assert!(custom_opts.no_gh);
        assert!(custom_opts.delete_branch);
        assert_eq!(custom_opts.ttl_hours, Some(48));
    }

    #[test]
    fn validate_checkout_path_rejects_parent_traversal() {
        assert!(validate_checkout_path(Path::new("/tmp/safe/repo")).is_ok());
        assert!(validate_checkout_path(Path::new("/tmp/../etc")).is_err());
        assert!(validate_checkout_path(Path::new("")).is_err());
        assert!(looks_like_remote_url("https://github.com/org/repo.git"));
        assert!(looks_like_remote_url("git@github.com:org/repo.git"));
        assert!(looks_like_remote_url("ssh://git@example.com/repo.git"));
        assert!(!looks_like_remote_url("/tmp/local-checkout"));
        assert!(!looks_like_remote_url("~/Projects/orderup"));
    }

    #[test]
    fn schedule_and_disk_pressure_cooldown_rules() {
        let cfg = WorktreeHygieneConfig::default();
        let mut state = WorktreeHygieneState::default();
        let t0 = 1_700_000_000i64;

        // Fresh state is due for periodic sweep immediately.
        assert_eq!(
            state.due_trigger(t0, &cfg, false),
            Some(WorktreeSweepTrigger::Periodic)
        );

        state.record_sweep_outcome(
            t0,
            cfg.effective_interval_secs(),
            WorktreeSweepTrigger::Periodic,
            &WorktreeSweepReport::default(),
        );
        assert_eq!(state.next_sweep_unix, t0 + 6 * 3600);
        // Not due immediately after sweep, even with disk pressure (30m cooldown).
        assert_eq!(state.due_trigger(t0 + 60, &cfg, false), None);
        assert_eq!(state.due_trigger(t0 + 60, &cfg, true), None);
        // After 30m cooldown, disk pressure triggers early sweep.
        assert_eq!(
            state.due_trigger(t0 + DEFAULT_DISK_PRESSURE_COOLDOWN_SECS as i64, &cfg, true),
            Some(WorktreeSweepTrigger::DiskPressure)
        );
        // Without disk pressure, waits until full 6h periodic interval.
        assert_eq!(
            state.due_trigger(t0 + DEFAULT_DISK_PRESSURE_COOLDOWN_SECS as i64, &cfg, false),
            None
        );
        assert_eq!(
            state.due_trigger(t0 + 6 * 3600, &cfg, false),
            Some(WorktreeSweepTrigger::Periodic)
        );
    }

    #[tokio::test]
    async fn post_merge_prune_trashes_clean_merged_worktree_and_skips_dirty_and_unmerged() {
        let tmp = tempfile::tempdir().unwrap();
        let (main_wt, wt_merged, wt_dirty, wt_unmerged) =
            init_isolated_repo_with_worktrees(tmp.path());

        let state_dir = tmp.path().join("state");
        let db_path = state_dir.join("runs.sqlite3");
        let (wdb, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        let db = Arc::new(wdb);

        let mut hygiene = WorktreeHygieneConfig {
            use_gh: false,
            ..Default::default()
        };
        hygiene
            .checkout_paths
            .insert("demo".to_owned(), main_wt.clone());
        let config = make_test_config(state_dir, hygiene);
        let profile = make_test_profile();
        let runtime = Arc::new(WorktreeHygieneRuntime::new());

        let spawned = spawn_post_merge_prune(
            &config,
            Arc::clone(&db),
            Arc::clone(&runtime),
            "demo",
            &profile,
        );
        assert_eq!(spawned, 1);
        runtime.drain_post_merge().await;

        assert!(
            !wt_merged.exists(),
            "clean merged linked worktree should be moved to trash"
        );
        assert!(wt_dirty.exists(), "dirty linked worktree must be preserved");
        assert!(
            wt_unmerged.exists(),
            "unmerged/unpushed linked worktree must be preserved"
        );
        assert!(main_wt.exists(), "main worktree must never be pruned");

        let trashed = list_trash(&main_wt).unwrap();
        assert_eq!(trashed.len(), 1);
        assert_eq!(trashed[0].worktree_name, "wt-merged");

        let persisted = load_worktree_hygiene_state(&db).await;
        assert_eq!(persisted.pruned_total, 1);
        assert_eq!(persisted.gc_purged_total, 0);
        assert_eq!(persisted.errors_total, 0);

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn periodic_sweep_purges_expired_trash_and_keeps_unexpired_trash() {
        let tmp = tempfile::tempdir().unwrap();
        let (main_wt, wt_merged, wt_dirty, wt_unmerged) =
            init_isolated_repo_with_worktrees(tmp.path());

        // Create a second clean merged worktree so we have two trash entries: one expired, one fresh.
        let wt_expired = tmp.path().join("wt-expired");
        git(
            &main_wt,
            &[
                "worktree",
                "add",
                "-b",
                "feat/expired",
                wt_expired.to_str().unwrap(),
                "main",
            ],
        );

        let state_dir = tmp.path().join("state");
        let db_path = state_dir.join("runs.sqlite3");
        let (wdb, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        let db = Arc::new(wdb);

        let mut hygiene = WorktreeHygieneConfig {
            use_gh: false,
            ..Default::default()
        };
        hygiene
            .checkout_paths
            .insert("demo".to_owned(), main_wt.clone());
        let config = make_test_config(state_dir, hygiene);
        let mut registry = ProjectRegistry::default();
        registry
            .targets
            .insert("demo".to_owned(), make_test_profile());
        let runtime = Arc::new(WorktreeHygieneRuntime::new());

        // First sweep: moves both clean merged worktrees into 24h trash; nothing expired yet.
        let (first, _) = run_hygiene_sweep(
            &config,
            &registry,
            &db,
            &runtime,
            WorktreeSweepTrigger::Periodic,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(first.repos_scanned, 1);
        assert_eq!(first.pruned_count, 2);
        assert_eq!(first.gc_purged_count, 0);
        assert_eq!(first.error_count, 0);
        assert!(!wt_merged.exists());
        assert!(!wt_expired.exists());
        assert!(wt_dirty.exists());
        assert!(wt_unmerged.exists());

        // Backdate ONLY the `wt-expired` trash entry's expiration into the past.
        let (light, _) = discover_repo_lightweight(&main_wt).unwrap();
        let expired_trash_dir = {
            let lock = RepoStateLock::acquire(&light.git_common_dir).unwrap();
            let mut entries = load_trash_index(&light.git_common_dir).unwrap();
            assert_eq!(entries.len(), 2);
            let mut expired_dir = None;
            for entry in &mut entries {
                if entry.worktree_name == "wt-expired" {
                    entry.trashed_at_unix = 1_000_000;
                    entry.expires_at_unix = 1_000_000 + 3600;
                    write_trash_manifest(entry).unwrap();
                    expired_dir = Some(entry.trash_dir.clone());
                }
            }
            save_trash_index(&light.git_common_dir, &entries, &lock).unwrap();
            expired_dir.expect("wt-expired trash entry")
        };
        assert!(expired_trash_dir.is_dir());

        // Second sweep: purges the expired trash entry and keeps the unexpired one.
        let (second, updated_state) = run_hygiene_sweep(
            &config,
            &registry,
            &db,
            &runtime,
            WorktreeSweepTrigger::Periodic,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(second.repos_scanned, 1);
        assert_eq!(second.gc_purged_count, 1);
        assert_eq!(second.gc_kept_count, 1);
        assert!(second.gc_freed_bytes > 0);
        assert_eq!(second.pruned_count, 0);
        assert_eq!(second.error_count, 0);
        assert!(
            !expired_trash_dir.exists(),
            "expired trash directory must be deleted"
        );

        let remaining = list_trash(&main_wt).unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].worktree_name, "wt-merged");
        assert!(remaining[0].trash_dir.is_dir());

        let persisted = updated_state.expect("persisted hygiene state");
        assert_eq!(persisted.pruned_total, 2);
        assert_eq!(persisted.gc_purged_total, 1);
        assert_eq!(persisted.trash_reclaimed_bytes_total, second.gc_freed_bytes);
        assert_eq!(persisted.errors_total, 0);
        assert!(persisted.last_sweep_unix.is_some());

        let prom = format_prometheus_metrics(&persisted);
        assert!(prom.contains("order_up_worktree_pruned_total 2"), "{prom}");
        assert!(
            prom.contains(&format!(
                "order_up_worktree_trash_reclaimed_bytes_total {}",
                second.gc_freed_bytes
            )),
            "{prom}"
        );
        assert!(
            prom.contains("order_up_worktree_gc_purged_total 1"),
            "{prom}"
        );
        assert!(
            prom.contains("order_up_worktree_hygiene_errors_total 0"),
            "{prom}"
        );

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn disabled_config_does_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let (main_wt, wt_merged, wt_dirty, wt_unmerged) =
            init_isolated_repo_with_worktrees(tmp.path());

        let state_dir = tmp.path().join("state");
        let db_path = state_dir.join("runs.sqlite3");
        let (wdb, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        let db = Arc::new(wdb);

        let mut hygiene = WorktreeHygieneConfig {
            enabled: false,
            use_gh: false,
            ..Default::default()
        };
        hygiene
            .checkout_paths
            .insert("demo".to_owned(), main_wt.clone());
        let config = make_test_config(state_dir, hygiene);
        let profile = make_test_profile();
        let mut registry = ProjectRegistry::default();
        registry.targets.insert("demo".to_owned(), profile.clone());
        let runtime = Arc::new(WorktreeHygieneRuntime::new());

        let spawned = spawn_post_merge_prune(
            &config,
            Arc::clone(&db),
            Arc::clone(&runtime),
            "demo",
            &profile,
        );
        assert_eq!(spawned, 0);
        runtime.drain_post_merge().await;

        let (sweep_report, persisted) = run_hygiene_sweep(
            &config,
            &registry,
            &db,
            &runtime,
            WorktreeSweepTrigger::Manual,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(sweep_report, WorktreeSweepReport::default());
        assert!(persisted.is_none());

        assert!(wt_merged.exists(), "disabled config must not prune");
        assert!(wt_dirty.exists());
        assert!(wt_unmerged.exists());
        assert!(list_trash(&main_wt).unwrap().is_empty());

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[test]
    fn error_backoff_progression_reset_and_sanitize_error() {
        let mut state = WorktreeHygieneState::default();
        let interval = DEFAULT_PERIODIC_INTERVAL_SECS;
        let base_t = 1_700_000_000i64;

        // Verify sanitization strips newlines/control characters and caps at 256 chars.
        let noisy_err = format!("  bad\nline\r\x07\tpayload {}  ", "z".repeat(320));
        let sanitized = sanitize_error(&noisy_err);
        assert!(sanitized.len() <= 256, "sanitized len={}", sanitized.len());
        assert!(!sanitized.contains('\n'));
        assert!(!sanitized.contains('\r'));
        assert!(!sanitized.chars().any(char::is_control));
        assert!(
            sanitized.starts_with("bad line   payload zzz"),
            "{sanitized}"
        );

        // Walk through every step of WORKTREE_HYGIENE_BACKOFF_SECS plus one extra clamped step.
        let expected_delays = [300i64, 900, 1800, 3600, 6 * 3600, 6 * 3600];
        for (idx, expected_delay) in expected_delays.iter().enumerate() {
            let now = base_t + (idx as i64) * 1000;
            let err_report = WorktreeSweepReport {
                error_count: 1,
                first_error: Some(noisy_err.clone()),
                ..Default::default()
            };
            state.record_sweep_outcome(now, interval, WorktreeSweepTrigger::Periodic, &err_report);
            assert_eq!(state.fail_count, (idx + 1) as u32);
            assert_eq!(state.errors_total, (idx + 1) as u64);
            assert_eq!(state.next_sweep_unix, now + expected_delay);
            assert_eq!(state.last_error.as_deref(), Some(sanitized.as_str()));
        }

        // Backoff delay never exceeds a shorter configured periodic interval.
        let short_interval = 600u64;
        let t_short = base_t + 10_000;
        let err_report = WorktreeSweepReport {
            error_count: 1,
            first_error: Some("transient".to_owned()),
            ..Default::default()
        };
        state.record_sweep_outcome(
            t_short,
            short_interval,
            WorktreeSweepTrigger::Periodic,
            &err_report,
        );
        assert_eq!(state.next_sweep_unix, t_short + short_interval as i64);

        // A clean sweep resets fail_count and last_error while preserving cumulative errors_total.
        let t_ok = base_t + 20_000;
        let ok_report = WorktreeSweepReport::default();
        state.record_sweep_outcome(t_ok, interval, WorktreeSweepTrigger::Periodic, &ok_report);
        assert_eq!(state.fail_count, 0);
        assert!(state.last_error.is_none());
        assert_eq!(state.next_sweep_unix, t_ok + interval as i64);
        assert_eq!(state.errors_total, (expected_delays.len() + 1) as u64);
    }

    #[tokio::test]
    async fn single_flight_exclusion_sibling_dedup_and_in_flight_retry_floor() {
        let tmp = tempfile::tempdir().unwrap();
        let (main_wt, wt_merged, wt_dirty, _wt_unmerged) =
            init_isolated_repo_with_worktrees(tmp.path());

        let runtime = Arc::new(WorktreeHygieneRuntime::new());

        // Basic repo-path and git_common_dir single-flight exclusivity.
        let repo_guard = runtime
            .try_acquire_repo(main_wt.clone())
            .expect("first repo acquire succeeds");
        assert!(runtime.try_acquire_repo(main_wt.clone()).is_none());
        drop(repo_guard);
        assert!(runtime.try_acquire_repo(main_wt.clone()).is_some());

        let (light, _) = discover_repo_lightweight(&main_wt).unwrap();
        let common_guard = runtime
            .try_acquire_common_dir(light.git_common_dir.clone())
            .expect("first common_dir acquire succeeds");
        assert!(runtime.is_common_dir_in_flight(&light.git_common_dir));
        assert!(runtime
            .try_acquire_common_dir(light.git_common_dir.clone())
            .is_none());

        let state_dir = tmp.path().join("state");
        let db_path = state_dir.join("runs.sqlite3");
        let (wdb, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        let db = Arc::new(wdb);

        // Configure the sibling linked worktree (`wt_dirty`) which shares `light.git_common_dir`
        // with `main_wt`. While `common_guard` is held, both post-merge prune and periodic sweep
        // must skip cleanly without mutating the repo or incrementing error counters.
        let mut sibling_only = WorktreeHygieneConfig {
            use_gh: false,
            ..Default::default()
        };
        sibling_only
            .checkout_paths
            .insert("demo".to_owned(), wt_dirty.clone());
        let sibling_cfg = make_test_config(state_dir.clone(), sibling_only);
        let profile = make_test_profile();
        let mut registry = ProjectRegistry::default();
        registry.targets.insert("demo".to_owned(), profile.clone());

        let spawned = spawn_post_merge_prune(
            &sibling_cfg,
            Arc::clone(&db),
            Arc::clone(&runtime),
            "demo",
            &profile,
        );
        assert_eq!(spawned, 1);
        runtime.drain_post_merge().await;
        assert!(
            wt_merged.exists(),
            "post-merge prune on sibling worktree must skip while git_common_dir is in flight"
        );
        let after_pm_skip = load_worktree_hygiene_state(&db).await;
        assert_eq!(after_pm_skip.errors_total, 0);

        let (skipped_report, skipped_state) = run_hygiene_sweep(
            &sibling_cfg,
            &registry,
            &db,
            &runtime,
            WorktreeSweepTrigger::Periodic,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(skipped_report.repos_scanned, 0);
        assert_eq!(skipped_report.repos_skipped_in_flight, 1);
        assert_eq!(skipped_report.error_count, 0);
        assert!(wt_merged.exists());
        let skipped_state = skipped_state.expect("persisted state after in-flight skip");
        assert_eq!(skipped_state.fail_count, 0);
        assert_eq!(skipped_state.errors_total, 0);
        assert!(skipped_state.last_error.is_none());
        assert_eq!(
            skipped_state.next_sweep_unix,
            skipped_state.last_sweep_unix.unwrap() + IN_FLIGHT_RETRY_SECS,
            "in-flight skip must schedule short 300s retry floor instead of 6h wait"
        );

        // Release `common_guard`; now configure BOTH `main_wt` and sibling `wt_dirty` and verify
        // a sweep deduplicates them by `git_common_dir`, scans once, and restores the 6h interval.
        drop(common_guard);
        assert!(!runtime.is_common_dir_in_flight(&light.git_common_dir));

        let mut both_hygiene = WorktreeHygieneConfig {
            use_gh: false,
            ..Default::default()
        };
        both_hygiene
            .checkout_paths
            .insert("demo-main".to_owned(), main_wt.clone());
        both_hygiene
            .checkout_paths
            .insert("demo-sibling".to_owned(), wt_dirty.clone());
        let both_cfg = make_test_config(state_dir, both_hygiene);

        let (dedup_report, dedup_state) = run_hygiene_sweep(
            &both_cfg,
            &registry,
            &db,
            &runtime,
            WorktreeSweepTrigger::Periodic,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(dedup_report.repos_scanned, 1);
        assert_eq!(dedup_report.repos_skipped_in_flight, 0);
        assert_eq!(dedup_report.pruned_count, 1);
        assert_eq!(dedup_report.error_count, 0);
        assert!(!wt_merged.exists());
        let dedup_state = dedup_state.expect("persisted state after dedup sweep");
        assert_eq!(
            dedup_state.next_sweep_unix,
            dedup_state.last_sweep_unix.unwrap() + DEFAULT_PERIODIC_INTERVAL_SECS as i64
        );

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[test]
    fn resolve_local_git_checkout_security_and_eligibility() {
        let tmp = tempfile::tempdir().unwrap();
        let (main_wt, wt_merged, _wt_dirty, _wt_unmerged) =
            init_isolated_repo_with_worktrees(tmp.path());

        let canonical_main = fs::canonicalize(&main_wt).unwrap();
        assert_eq!(
            resolve_local_git_checkout(&main_wt),
            Some(canonical_main.clone())
        );
        // Trailing slash on a real checkout resolves to its canonical path.
        let main_with_slash = PathBuf::from(format!("{}/", main_wt.display()));
        assert_eq!(
            resolve_local_git_checkout(&main_with_slash),
            Some(canonical_main.clone())
        );
        // Linked worktree (`.git` is a regular file, not a symlink) is accepted.
        assert_eq!(
            resolve_local_git_checkout(&wt_merged),
            Some(fs::canonicalize(&wt_merged).unwrap())
        );

        // Relative paths are rejected by both resolve_local_git_checkout and validate_and_expand.
        assert_eq!(resolve_local_git_checkout(Path::new("relative/repo")), None);
        assert_eq!(resolve_local_git_checkout(Path::new("./repo")), None);
        let mut rel_cfg = WorktreeHygieneConfig::default();
        rel_cfg
            .checkout_paths
            .insert("demo".to_owned(), PathBuf::from("relative/repo"));
        assert!(rel_cfg.validate_and_expand().is_err());

        // Missing path and plain non-git directory are rejected.
        assert_eq!(
            resolve_local_git_checkout(&tmp.path().join("does-not-exist")),
            None
        );
        let plain_dir = tmp.path().join("plain-dir");
        fs::create_dir_all(&plain_dir).unwrap();
        assert_eq!(resolve_local_git_checkout(&plain_dir), None);

        // Bare repo without `worktrees` or `order-up-worktree` is rejected; with `worktrees` it is eligible.
        let bare_empty = tmp.path().join("bare-empty.git");
        fs::create_dir_all(&bare_empty).unwrap();
        git(&bare_empty, &["init", "--bare"]);
        assert_eq!(resolve_local_git_checkout(&bare_empty), None);

        fs::create_dir_all(bare_empty.join("worktrees")).unwrap();
        assert_eq!(
            resolve_local_git_checkout(&bare_empty),
            Some(fs::canonicalize(&bare_empty).unwrap())
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            // Direct symlink, trailing-slash symlink, and trailing `/.` symlink must all be rejected.
            let link = tmp.path().join("repo-link");
            symlink(&main_wt, &link).unwrap();
            assert_eq!(resolve_local_git_checkout(&link), None);
            let link_slash = PathBuf::from(format!("{}/", link.display()));
            assert_eq!(
                resolve_local_git_checkout(&link_slash),
                None,
                "trailing-slash symlink must not bypass symlink check"
            );
            let link_dot = PathBuf::from(format!("{}/.", link.display()));
            assert_eq!(
                resolve_local_git_checkout(&link_dot),
                None,
                "trailing `/.` symlink must not bypass symlink check"
            );

            // Directory with a symlinked `.git` must be rejected.
            let fake_repo = tmp.path().join("symlinked-dot-git");
            fs::create_dir_all(&fake_repo).unwrap();
            symlink(main_wt.join(".git"), fake_repo.join(".git")).unwrap();
            assert_eq!(
                resolve_local_git_checkout(&fake_repo),
                None,
                "symlinked `.git` must be rejected"
            );

            // Bare repo with symlinked `worktrees` dir must be rejected.
            let bare_sym = tmp.path().join("bare-sym.git");
            fs::create_dir_all(&bare_sym).unwrap();
            git(&bare_sym, &["init", "--bare"]);
            symlink(&plain_dir, bare_sym.join("worktrees")).unwrap();
            assert_eq!(resolve_local_git_checkout(&bare_sym), None);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn active_process_in_clean_merged_worktree_stays_alive_and_unpruned() {
        struct ChildGuard(std::process::Child);
        impl ChildGuard {
            fn assert_running(&mut self, phase: &str) {
                if let Some(status) = self.0.try_wait().expect("check worktree child status") {
                    panic!("worktree child exited early {phase} ({status})");
                }
            }
        }

        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let (main_wt, wt_merged, _wt_dirty, _wt_unmerged) =
            init_isolated_repo_with_worktrees(tmp.path());

        // The guard holds the pipe open so cat blocks throughout both active checks.
        let mut child_guard = ChildGuard(
            Command::new("cat")
                .stdin(std::process::Stdio::piped())
                .current_dir(&wt_merged)
                .spawn()
                .expect("spawn cat in clean merged worktree"),
        );
        child_guard.assert_running("after spawn");

        let state_dir = tmp.path().join("state");
        let db_path = state_dir.join("runs.sqlite3");
        let (wdb, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        let db = Arc::new(wdb);

        let mut hygiene = WorktreeHygieneConfig {
            use_gh: false,
            ..Default::default()
        };
        hygiene
            .checkout_paths
            .insert("demo".to_owned(), main_wt.clone());
        let config = make_test_config(state_dir, hygiene);
        let profile = make_test_profile();
        let mut registry = ProjectRegistry::default();
        registry.targets.insert("demo".to_owned(), profile.clone());
        let runtime = Arc::new(WorktreeHygieneRuntime::new());

        // 1. Automated post-merge prune (`stop: false, force: false`) must leave process alive and worktree intact.
        let spawned = spawn_post_merge_prune(
            &config,
            Arc::clone(&db),
            Arc::clone(&runtime),
            "demo",
            &profile,
        );
        assert_eq!(spawned, 1);
        runtime.drain_post_merge().await;
        child_guard.assert_running("after post-merge prune");
        assert!(
            wt_merged.is_dir(),
            "clean merged worktree with active process must not be pruned"
        );
        assert!(list_trash(&main_wt).unwrap().is_empty());

        // 2. Automated periodic sweep (`stop: false, force: false`) must also leave process alive and worktree intact.
        let (sweep_active, _) = run_hygiene_sweep(
            &config,
            &registry,
            &db,
            &runtime,
            WorktreeSweepTrigger::Periodic,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        child_guard.assert_running("after periodic sweep");
        assert_eq!(sweep_active.repos_scanned, 1);
        assert_eq!(sweep_active.pruned_count, 0);
        assert_eq!(sweep_active.error_count, 0);
        assert!(sweep_active.prune_skipped_count >= 1);
        assert!(wt_merged.is_dir());
        assert!(list_trash(&main_wt).unwrap().is_empty());

        // 3. Once the process exits, a subsequent sweep prunes the now-idle clean merged worktree.
        drop(child_guard);
        let (sweep_idle, _) = run_hygiene_sweep(
            &config,
            &registry,
            &db,
            &runtime,
            WorktreeSweepTrigger::Manual,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(sweep_idle.pruned_count, 1);
        assert_eq!(sweep_idle.error_count, 0);
        assert!(!wt_merged.exists());

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }
}
