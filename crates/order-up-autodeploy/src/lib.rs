//! Pure-Rust user-space auto-deployer for order up (`order-up-server`, `order-up-board`,
//! and the Paseo `lific-inbox` plugin).
//!
//! Fetches the configured Git branch into a local bare mirror, checks builder
//! reservation and SQLite run quiescence, builds Nix outputs through `lab-gate`,
//! atomically swaps `current-server` / `current-board` symlinks and syncs `plugin/`,
//! restarts the user systemd units, verifies live HTTP health, and rolls back
//! automatically on failure.

pub mod fs_ops;
pub mod git_ops;
pub mod health;

use std::collections::{HashMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
#[cfg(not(unix))]
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use order_up_gate::rollout::RolloutGuard;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::fs_ops::{
    KEEP_GC_ROOTS, atomic_symlink, atomic_write_json, backup_plugin_dir, prune_gc_roots,
    remove_tree, restore_plugin_from_backup, sync_plugin_dir, validate_binary_package,
};
use crate::git_ops::{
    BOARD_INPUT_PATHS, SERVER_INPUT_PATHS, compute_nix_pending, extract_commit_archive,
    fetch_branch, git_commit_exists, git_diff_paths, validate_sha,
};
use crate::health::{
    check_builder_reservation, check_paseo_plugin, check_unit_running, probe_http_ok,
    query_busy_runs, reload_paseo_plugin, resolve_runs_db_path, restart_unit, user_systemd_env,
    wait_until_healthy,
};

const SERVER_BIN_NAMES: &[&str] = &["order-up-server", "orderup-server"];
const BOARD_BIN_NAMES: &[&str] = &["order-up-board", "orderup-board", "builder-board"];

#[derive(Debug, Error)]
pub enum DeployError {
    #[error("waiting: {0}")]
    Wait(String),
    #[error("{0}")]
    Failure(String),
}

#[derive(Debug, Clone)]
pub struct Options {
    pub repo: String,
    pub branch: String,
    pub state_dir: PathBuf,
    pub plugin_dir: Option<PathBuf>,
    pub host_revision_file: PathBuf,
    pub nix_bin: String,
    pub lab_gate_bin: String,
    pub paseo_bin: String,
    pub server_enabled: bool,
    pub server_port: u16,
    pub server_unit: String,
    pub server_build_cmd: Vec<String>,
    pub board_enabled: bool,
    pub board_port: u16,
    pub board_unit: String,
    pub board_build_cmd: Vec<String>,
    pub skip_slot_check: bool,
    pub skip_controller: bool,
    pub no_gate: bool,
    pub build_timeout_secs: u64,
    pub health_timeout_secs: u64,
    pub home: PathBuf,
    pub env: HashMap<String, String>,
}

impl Options {
    pub fn with_defaults(home: PathBuf) -> Self {
        let base_env: HashMap<String, String> = std::env::vars().collect();
        let env = user_systemd_env(&base_env);
        let state_dir = env
            .get("ORDER_UP_AUTODEPLOY_STATE_DIR")
            .or_else(|| env.get("ORDERUP_AUTODEPLOY_STATE_DIR"))
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".local/state/order-up-autodeploy"));
        Self {
            repo: "ssh://git@source.invalid/example/order-up.git".to_string(),
            branch: "main".to_string(),
            state_dir,
            plugin_dir: Some(home.join("repos/paseo-lific-kitchen")),
            host_revision_file: PathBuf::from("/etc/nixos/vendor/order-up-revision"),
            nix_bin: "nix".to_string(),
            lab_gate_bin: "lab-gate".to_string(),
            paseo_bin: "paseo".to_string(),
            server_enabled: false,
            server_port: 8741,
            server_unit: "order-up-server.service".to_string(),
            server_build_cmd: Vec::new(),
            board_enabled: false,
            board_port: 8740,
            board_unit: "order-up-board.service".to_string(),
            board_build_cmd: Vec::new(),
            skip_slot_check: false,
            skip_controller: false,
            no_gate: false,
            build_timeout_secs: 1800,
            health_timeout_secs: 25,
            home,
            env,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DeployedRecord {
    pub revision: String,
    pub time: u64,
    #[serde(default)]
    pub server_path: Option<String>,
    #[serde(default)]
    pub server_enabled: bool,
    #[serde(default)]
    pub board_path: Option<String>,
    #[serde(default)]
    pub board_enabled: bool,
    #[serde(default)]
    pub plugin_dir: Option<String>,
    #[serde(default)]
    pub host_revision: Option<String>,
    #[serde(default)]
    pub nix_pending_files: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttemptRecord {
    pub revision: String,
    pub result: String,
    pub detail: String,
    pub time: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WaitingRecord {
    pub revision: String,
    pub since: u64,
    pub reason: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct State {
    #[serde(default)]
    pub deployed: Option<DeployedRecord>,
    #[serde(default)]
    pub previous: Option<DeployedRecord>,
    #[serde(default)]
    pub last_attempt: Option<AttemptRecord>,
    #[serde(default)]
    pub waiting: Option<WaitingRecord>,
    /// Automatic restart attempts deferred specifically by standalone checks.
    #[serde(default)]
    pub verification_deferrals: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackupMeta {
    revision: Option<String>,
    server_path: Option<String>,
    board_path: Option<String>,
    time: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Deployed,
    Noop,
    Waiting,
    Skipped,
    Failed,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Deployed => "deployed",
            Outcome::Noop => "noop",
            Outcome::Waiting => "waiting",
            Outcome::Skipped => "skipped",
            Outcome::Failed => "failed",
        }
    }
}

pub struct AutoDeployer {
    opts: Options,
    state: State,
}

struct DeploymentLock(fs::File);

impl DeploymentLock {
    fn set_target(&mut self, target: &str) -> std::io::Result<()> {
        self.0.write_all(target.as_bytes())
    }
}

impl Drop for DeploymentLock {
    fn drop(&mut self) {
        // A concurrent fork can keep the open file description alive until exec.
        // End ownership here even when another descriptor still references it.
        let _ = self.0.unlock();
    }
}

impl AutoDeployer {
    pub fn new(opts: Options) -> Result<Self> {
        fs::create_dir_all(&opts.state_dir)
            .with_context(|| format!("create state dir {}", opts.state_dir.display()))?;
        let state = Self::load_state(&opts.state_dir);
        Ok(Self { opts, state })
    }

    fn state_path(&self) -> PathBuf {
        self.opts.state_dir.join("state.json")
    }

    fn mirror_path(&self) -> PathBuf {
        self.opts.state_dir.join("mirror.git")
    }

    fn roots_dir(&self) -> PathBuf {
        self.opts.state_dir.join("roots")
    }

    fn backups_dir(&self) -> PathBuf {
        self.opts.state_dir.join("backups")
    }

    fn current_server_link(&self) -> PathBuf {
        self.opts.state_dir.join("current-server")
    }

    fn previous_server_link(&self) -> PathBuf {
        self.opts.state_dir.join("previous-server")
    }

    fn current_board_link(&self) -> PathBuf {
        self.opts.state_dir.join("current-board")
    }

    fn previous_board_link(&self) -> PathBuf {
        self.opts.state_dir.join("previous-board")
    }

    fn load_state(state_dir: &Path) -> State {
        let path = state_dir.join("state.json");
        let Ok(raw) = fs::read_to_string(&path) else {
            return State::default();
        };
        serde_json::from_str(&raw).unwrap_or_default()
    }

    fn save_state(&self) -> Result<()> {
        atomic_write_json(&self.state_path(), &self.state)
    }

    fn lock_path(&self) -> PathBuf {
        self.opts.state_dir.join("autodeploy.lock")
    }

    fn acquire_lock(&mut self) -> Result<Option<DeploymentLock>> {
        let lock_path = self.lock_path();
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("open {}", lock_path.display()))?;
        match file.try_lock() {
            Ok(()) => {
                file.set_len(0)?;
                // Another process may have finished since this CLI loaded state.
                self.state = Self::load_state(&self.opts.state_dir);
                Ok(Some(DeploymentLock(file)))
            }
            Err(fs::TryLockError::WouldBlock) => Ok(None),
            Err(fs::TryLockError::Error(err)) => Err(err).context("lock deployment"),
        }
    }

    // The lock's contents are meaningful only while a writer owns it. A killed
    // process releases its lock even if it never updated state.json.
    fn active_deployment(&self) -> Option<String> {
        let path = self.lock_path();
        let file = fs::File::open(&path).ok()?;
        if !matches!(file.try_lock_shared(), Err(fs::TryLockError::WouldBlock)) {
            return None;
        }
        let target = fs::read_to_string(path).unwrap_or_default();
        Some(if validate_sha(&target).is_ok() || target == "rollback" {
            target
        } else {
            "busy".into()
        })
    }

    fn cleanup_stale_workdirs(&self) {
        let Ok(entries) = fs::read_dir(&self.opts.state_dir) else {
            return;
        };
        for entry in entries.flatten() {
            if entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.starts_with("work-"))
            {
                let _ = remove_tree(&entry.path());
            }
        }
    }

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    }

    fn log(msg: &str) {
        eprintln!("order-up-autodeploy: {msg}");
    }

    async fn check_builder_slot(&self) -> std::result::Result<(), DeployError> {
        if self.opts.skip_slot_check {
            return Ok(());
        }
        let db = resolve_runs_db_path(&self.opts.home);
        match check_builder_reservation(&db).await {
            Ok(None) => Ok(()),
            Ok(Some(reason)) => Err(DeployError::Wait(format!("builder reserved: {reason}"))),
            Err(err) => Err(DeployError::Wait(format!(
                "cannot verify builder reservation: {err}"
            ))),
        }
    }

    /// Keep the returned guard alive through restart, health and automatic rollback.
    /// A busy controller defers this attempt immediately to the normal timer.
    async fn admit_switchover(
        &mut self,
        force_rollback: bool,
    ) -> std::result::Result<Option<RolloutGuard>, DeployError> {
        let db = resolve_runs_db_path(&self.opts.home);
        let guard = if self.opts.server_enabled {
            let lock = RolloutGuard::switchover(&self.opts.home).map_err(|e| {
                DeployError::Wait(format!("cannot coordinate PR verification: {e}"))
            })?;
            let Some(lock) = lock else {
                self.state.verification_deferrals =
                    self.state.verification_deferrals.saturating_add(1);
                return Err(DeployError::Wait(
                    "standalone PR verification or cleanup in progress".into(),
                ));
            };
            Some(lock)
        } else {
            None
        };
        if self.opts.skip_controller || force_rollback {
            return Ok(guard);
        }
        match query_busy_runs(&db).await {
            Ok(busy) if busy.is_empty() => Ok(guard),
            Ok(busy) => Err(DeployError::Wait(format!(
                "{} active run(s)/land job(s) in progress ({})",
                busy.len(),
                busy.join(", ")
            ))),
            Err(err) => Err(DeployError::Wait(format!(
                "unable to read runs.sqlite3 for quiescence: {err}"
            ))),
        }
    }

    async fn preflight_plugin(&self, work_dir: &Path) -> std::result::Result<(), DeployError> {
        let Some(ref plugin_dir) = self.opts.plugin_dir else {
            return Ok(());
        };
        let src_plugin = work_dir.join("plugin");
        if !src_plugin.is_dir() {
            return Err(DeployError::Failure(
                "commit is missing plugin/ directory".to_string(),
            ));
        }
        let manifest = src_plugin.join("paseo-plugin.json");
        let raw = fs::read_to_string(&manifest)
            .map_err(|e| DeployError::Failure(format!("read plugin/paseo-plugin.json: {e}")))?;
        let parsed: serde_json::Value = serde_json::from_str(&raw)
            .map_err(|e| DeployError::Failure(format!("parse plugin/paseo-plugin.json: {e}")))?;
        if parsed.get("id").and_then(|v| v.as_str()).is_none() {
            return Err(DeployError::Failure(
                "plugin/paseo-plugin.json missing string id".to_string(),
            ));
        }
        check_paseo_plugin(&self.opts.paseo_bin, plugin_dir, &self.opts.env)
            .await
            .map_err(|e| DeployError::Failure(e.to_string()))?;
        Ok(())
    }

    fn needs_build(
        &self,
        enabled: bool,
        current_link: &Path,
        bin_names: &[&str],
        sha: &str,
        input_paths: &[&str],
    ) -> bool {
        if !enabled {
            return false;
        }
        if !current_link.is_symlink() || validate_binary_package(current_link, bin_names).is_none()
        {
            return true;
        }
        let prev_sha = self.state.deployed.as_ref().map(|d| d.revision.as_str());
        let Some(prev_sha) = prev_sha else {
            return true;
        };
        if !git_commit_exists(&self.mirror_path(), prev_sha, &self.opts.env) {
            return true;
        }
        match git_diff_paths(
            &self.mirror_path(),
            prev_sha,
            sha,
            input_paths,
            &self.opts.env,
        ) {
            Some(changed) => !changed.is_empty(),
            None => true,
        }
    }

    fn build_nix_package(
        &self,
        work_dir: &Path,
        sha: &str,
        kind: &str,
        attr: &str,
        bin_names: &[&str],
        custom_cmd: &[String],
    ) -> std::result::Result<PathBuf, DeployError> {
        fs::create_dir_all(self.roots_dir())
            .map_err(|e| DeployError::Failure(format!("create roots dir: {e}")))?;
        let root_link = self.roots_dir().join(format!("{kind}-{sha}"));
        if root_link.is_symlink()
            && let Some(cached) = validate_binary_package(&root_link, bin_names)
        {
            Self::log(&format!(
                "reusing cached {kind} build for {}: {}",
                &sha[..12],
                cached.display()
            ));
            return Ok(cached);
        }

        let gated = custom_cmd.is_empty() && !self.opts.no_gate;
        let cmd_args: Vec<String> = if !custom_cmd.is_empty() {
            custom_cmd
                .iter()
                .map(|arg| {
                    arg.replace("{work}", &work_dir.to_string_lossy())
                        .replace("{sha}", sha)
                        .replace("{out_link}", &root_link.to_string_lossy())
                })
                .collect()
        } else {
            let mut nix_cmd = vec![
                self.opts.nix_bin.clone(),
                "build".to_string(),
                "--no-update-lock-file".to_string(),
                "--out-link".to_string(),
                root_link.to_string_lossy().to_string(),
                "--print-out-paths".to_string(),
                format!("path:{}#{attr}", work_dir.display()),
            ];
            if !gated {
                nix_cmd
            } else {
                let mut gate_args = vec![
                    self.opts.lab_gate_bin.clone(),
                    "--project".to_string(),
                    "example/order-up".to_string(),
                    "--isolated".to_string(),
                    "--memory-gb".to_string(),
                    "4".to_string(),
                    "--jobs".to_string(),
                    "4".to_string(),
                    "--timeout".to_string(),
                    self.opts.build_timeout_secs.to_string(),
                    "--label".to_string(),
                    format!("autodeploy {kind} {}", &sha[..12]),
                    "--".to_string(),
                ];
                gate_args.append(&mut nix_cmd);
                gate_args
            }
        };

        Self::log(&format!("building {kind} ({attr}) for {}", &sha[..12]));
        let (rc, stdout, stderr, timed_out) = run_with_timeout(
            &cmd_args,
            work_dir,
            &self.opts.env,
            // lab-gate starts its own watchdog after admission. Killing the
            // launcher while queued can leave its systemd worker running.
            (!gated).then(|| Duration::from_secs(self.opts.build_timeout_secs)),
        )
        .map_err(|e| DeployError::Wait(format!("{kind} build tool unavailable: {e}")))?;

        if timed_out || (gated && rc == 124) {
            return Err(DeployError::Wait(format!("{kind} build timed out")));
        }
        if rc == 75 {
            let tail = last_lines(&stderr, &stdout, 2);
            return Err(DeployError::Wait(format!(
                "lab-gate temporarily unavailable: {tail}"
            )));
        }
        if rc != 0 {
            let tail = last_lines(&stderr, &stdout, 3);
            return Err(DeployError::Failure(format!("{kind} build failed: {tail}")));
        }

        validate_binary_package(&root_link, bin_names).ok_or_else(|| {
            DeployError::Failure(format!(
                "{kind} build did not produce a valid /nix/store binary at {}",
                root_link.display()
            ))
        })
    }

    async fn verify_live_health(&self) -> std::result::Result<(), DeployError> {
        let timeout = Duration::from_secs(self.opts.health_timeout_secs);
        wait_until_healthy(timeout, || async {
            if self.opts.server_enabled {
                check_unit_running(&self.opts.server_unit, &self.opts.env).await?;
                probe_http_ok(self.opts.server_port, "/ready", Duration::from_secs(3)).await?;
            }
            if self.opts.board_enabled {
                check_unit_running(&self.opts.board_unit, &self.opts.env).await?;
                probe_http_ok(
                    self.opts.board_port,
                    "/api/board.json",
                    Duration::from_secs(3),
                )
                .await?;
            }
            if let Some(ref plugin_dir) = self.opts.plugin_dir {
                check_paseo_plugin(&self.opts.paseo_bin, plugin_dir, &self.opts.env).await?;
            }
            Ok(())
        })
        .await
        .map_err(|e| DeployError::Failure(format!("post-deploy health check failed: {e:#}")))
    }

    fn snapshot_backup(&self, backup_dir: &Path) -> Result<()> {
        remove_tree(backup_dir)?;
        fs::create_dir_all(backup_dir)?;
        if let Some(ref plugin_dir) = self.opts.plugin_dir {
            backup_plugin_dir(plugin_dir, &backup_dir.join("plugin"))?;
        }
        let server_path = validate_binary_package(&self.current_server_link(), SERVER_BIN_NAMES)
            .map(|p| p.to_string_lossy().to_string());
        let board_path = validate_binary_package(&self.current_board_link(), BOARD_BIN_NAMES)
            .map(|p| p.to_string_lossy().to_string());
        let meta = BackupMeta {
            revision: self.state.deployed.as_ref().map(|d| d.revision.clone()),
            server_path,
            board_path,
            time: Self::now_secs(),
        };
        atomic_write_json(&backup_dir.join("meta.json"), &meta)?;
        Ok(())
    }

    async fn restore_from_backup(&self, backup_dir: &Path) -> Result<()> {
        let meta_path = backup_dir.join("meta.json");
        let meta: BackupMeta = serde_json::from_str(
            &fs::read_to_string(&meta_path)
                .with_context(|| format!("read {}", meta_path.display()))?,
        )
        .context("parse backup meta.json")?;

        if let Some(ref plugin_dir) = self.opts.plugin_dir {
            restore_plugin_from_backup(&backup_dir.join("plugin"), plugin_dir)?;
            reload_paseo_plugin(&self.opts.paseo_bin, &self.opts.env).await;
        }

        if let Some(ref sp) = meta.server_path {
            atomic_symlink(Path::new(sp), &self.current_server_link())?;
        } else {
            let _ = fs::remove_file(self.current_server_link());
        }

        if let Some(ref bp) = meta.board_path {
            atomic_symlink(Path::new(bp), &self.current_board_link())?;
        } else {
            let _ = fs::remove_file(self.current_board_link());
        }

        if self.opts.server_enabled {
            restart_unit(&self.opts.server_unit, &self.opts.env).await?;
        }
        if self.opts.board_enabled {
            restart_unit(&self.opts.board_unit, &self.opts.env).await?;
        }
        Ok(())
    }

    async fn apply_release(
        &mut self,
        work_dir: &Path,
        server_path: Option<&Path>,
        board_path: Option<&Path>,
    ) -> std::result::Result<(), DeployError> {
        let _rollout = self.admit_switchover(false).await?;
        let last_good = self.backups_dir().join("last-good");
        let staging_backup = self.backups_dir().join("staging");
        self.snapshot_backup(&staging_backup)
            .map_err(|e| DeployError::Failure(format!("snapshot backup: {e}")))?;

        let apply_result: Result<()> = async {
            if let Some(ref plugin_dir) = self.opts.plugin_dir {
                sync_plugin_dir(&work_dir.join("plugin"), plugin_dir)?;
                reload_paseo_plugin(&self.opts.paseo_bin, &self.opts.env).await;
            }
            if let Some(sp) = server_path {
                if let Some(prev) =
                    validate_binary_package(&self.current_server_link(), SERVER_BIN_NAMES)
                {
                    let _ = atomic_symlink(&prev, &self.previous_server_link());
                }
                atomic_symlink(sp, &self.current_server_link())?;
            }
            if let Some(bp) = board_path {
                if let Some(prev) =
                    validate_binary_package(&self.current_board_link(), BOARD_BIN_NAMES)
                {
                    let _ = atomic_symlink(&prev, &self.previous_board_link());
                }
                atomic_symlink(bp, &self.current_board_link())?;
            }
            if self.opts.server_enabled {
                restart_unit(&self.opts.server_unit, &self.opts.env).await?;
            }
            if self.opts.board_enabled {
                restart_unit(&self.opts.board_unit, &self.opts.env).await?;
            }
            Ok(())
        }
        .await;

        let health_res = match apply_result {
            Ok(()) => self.verify_live_health().await,
            Err(err) => Err(DeployError::Failure(err.to_string())),
        };

        if let Err(err) = health_res {
            Self::log(&format!(
                "deploy failed ({err}); rolling back to previous generation"
            ));
            if let Err(rb_err) = self.restore_from_backup(&staging_backup).await {
                return Err(DeployError::Failure(format!(
                    "{err}; rollback also failed: {rb_err}"
                )));
            }
            return Err(err);
        }

        // Promote staging backup to last-good for future manual rollbacks.
        let _ = remove_tree(&last_good);
        let _ = fs::rename(&staging_backup, &last_good);
        Ok(())
    }

    fn record_waiting(&mut self, sha: &str, reason: &str) -> Result<()> {
        let since = self
            .state
            .waiting
            .as_ref()
            .filter(|w| w.revision == sha)
            .map(|w| w.since)
            .unwrap_or_else(Self::now_secs);
        self.state.waiting = Some(WaitingRecord {
            revision: sha.to_string(),
            since,
            reason: reason.to_string(),
        });
        self.save_state()?;
        Self::log(&format!("waiting for {}: {reason}", &sha[..12]));
        Ok(())
    }

    pub async fn deploy_commit(&mut self, sha: &str, force: bool) -> Result<Outcome> {
        let lock = self
            .acquire_lock()?
            .context("another deployment is active")?;
        self.deploy_locked(lock, sha, force).await
    }

    async fn deploy_locked(
        &mut self,
        mut lock: DeploymentLock,
        sha: &str,
        force: bool,
    ) -> Result<Outcome> {
        validate_sha(sha)?;
        lock.set_target(sha)?;
        let (host_rev, nix_pending) = compute_nix_pending(
            &self.mirror_path(),
            &self.opts.host_revision_file,
            sha,
            &self.opts.env,
        );

        if !force
            && let Some(ref mut deployed) = self.state.deployed
            && deployed.revision == sha
        {
            let changed = deployed.host_revision != host_rev
                || deployed.nix_pending_files != nix_pending
                || self.state.waiting.is_some();
            if changed {
                deployed.host_revision = host_rev;
                deployed.nix_pending_files = nix_pending;
                self.state.waiting = None;
                self.save_state()?;
            }
            return Ok(Outcome::Noop);
        }

        if !force
            && let Some(ref last) = self.state.last_attempt
            && last.revision == sha
            && matches!(last.result.as_str(), "failed" | "rolled_back")
        {
            return Ok(Outcome::Skipped);
        }

        self.cleanup_stale_workdirs();

        let step: std::result::Result<(Option<PathBuf>, Option<PathBuf>), DeployError> = async {
            self.check_builder_slot().await?;
            let tmp = tempfile::Builder::new()
                .prefix("work-")
                .tempdir_in(&self.opts.state_dir)
                .map_err(|e| DeployError::Failure(format!("create workdir: {e}")))?;
            extract_commit_archive(&self.mirror_path(), sha, tmp.path(), &self.opts.env)
                .map_err(|e| DeployError::Failure(format!("extract commit: {e}")))?;
            self.preflight_plugin(tmp.path()).await?;

            let server_path = if self.opts.server_enabled {
                if self.needs_build(
                    true,
                    &self.current_server_link(),
                    SERVER_BIN_NAMES,
                    sha,
                    SERVER_INPUT_PATHS,
                ) {
                    Some(self.build_nix_package(
                        tmp.path(),
                        sha,
                        "server",
                        "order-up-server",
                        SERVER_BIN_NAMES,
                        &self.opts.server_build_cmd,
                    )?)
                } else {
                    let existing =
                        validate_binary_package(&self.current_server_link(), SERVER_BIN_NAMES);
                    if let Some(ref p) = existing {
                        Self::log(&format!("server inputs unchanged; reusing {}", p.display()));
                    }
                    existing
                }
            } else {
                None
            };

            let board_path = if self.opts.board_enabled {
                if self.needs_build(
                    true,
                    &self.current_board_link(),
                    BOARD_BIN_NAMES,
                    sha,
                    BOARD_INPUT_PATHS,
                ) {
                    Some(self.build_nix_package(
                        tmp.path(),
                        sha,
                        "board",
                        "order-up-board",
                        BOARD_BIN_NAMES,
                        &self.opts.board_build_cmd,
                    )?)
                } else {
                    let existing =
                        validate_binary_package(&self.current_board_link(), BOARD_BIN_NAMES);
                    if let Some(ref p) = existing {
                        Self::log(&format!("board inputs unchanged; reusing {}", p.display()));
                    }
                    existing
                }
            } else {
                None
            };

            self.apply_release(tmp.path(), server_path.as_deref(), board_path.as_deref())
                .await?;
            Ok((server_path, board_path))
        }
        .await;

        let (server_path, board_path) = match step {
            Ok(paths) => paths,
            Err(DeployError::Wait(reason)) => {
                self.record_waiting(sha, &reason)?;
                return Ok(Outcome::Waiting);
            }
            Err(DeployError::Failure(detail)) => {
                self.state.last_attempt = Some(AttemptRecord {
                    revision: sha.to_string(),
                    result: "failed".to_string(),
                    detail: detail.clone(),
                    time: Self::now_secs(),
                });
                self.state.waiting = None;
                self.save_state()?;
                Self::log(&format!("failed {}: {detail}", &sha[..12]));
                return Ok(Outcome::Failed);
            }
        };

        let now = Self::now_secs();
        if let Some(prev) = self.state.deployed.take() {
            self.state.previous = Some(prev);
        }
        self.state.deployed = Some(DeployedRecord {
            revision: sha.to_string(),
            time: now,
            server_path: server_path
                .as_ref()
                .map(|p| p.to_string_lossy().to_string()),
            server_enabled: self.opts.server_enabled,
            board_path: board_path.as_ref().map(|p| p.to_string_lossy().to_string()),
            board_enabled: self.opts.board_enabled,
            plugin_dir: self
                .opts
                .plugin_dir
                .as_ref()
                .map(|p| p.to_string_lossy().to_string()),
            host_revision: host_rev.clone(),
            nix_pending_files: nix_pending.clone(),
        });
        self.state.last_attempt = Some(AttemptRecord {
            revision: sha.to_string(),
            result: "deployed".to_string(),
            detail: "ok".to_string(),
            time: now,
        });
        self.state.waiting = None;
        self.save_state()?;

        let keep_server: Vec<PathBuf> = [self.current_server_link(), self.previous_server_link()]
            .into_iter()
            .filter_map(|p| fs::canonicalize(p).ok())
            .collect();
        let _ = prune_gc_roots(&self.roots_dir(), "server-", &keep_server, KEEP_GC_ROOTS);
        let keep_board: Vec<PathBuf> = [self.current_board_link(), self.previous_board_link()]
            .into_iter()
            .filter_map(|p| fs::canonicalize(p).ok())
            .collect();
        let _ = prune_gc_roots(&self.roots_dir(), "board-", &keep_board, KEEP_GC_ROOTS);

        Self::log(&format!("deployed {}", &sha[..12]));
        if !nix_pending.is_empty() {
            let short = host_rev
                .as_deref()
                .map(|h| &h[..12.min(h.len())])
                .unwrap_or("unknown");
            Self::log(&format!(
                "NOTICE: nix/ changed since host revision {short} ({}); bump order-up in host-flake and activate host",
                nix_pending.join(", ")
            ));
        }
        Ok(Outcome::Deployed)
    }

    pub async fn run_pass(&mut self) -> Result<Outcome> {
        let Some(lock) = self.acquire_lock()? else {
            Self::log("waiting: another deployment is active");
            return Ok(Outcome::Waiting);
        };
        let sha = match fetch_branch(
            &self.mirror_path(),
            &self.opts.repo,
            &self.opts.branch,
            &self.opts.env,
        ) {
            Ok(sha) => sha,
            Err(err) => {
                Self::log(&format!("waiting: {err}"));
                return Ok(Outcome::Waiting);
            }
        };
        self.deploy_locked(lock, &sha, false).await
    }

    pub async fn retry(&mut self) -> Result<Outcome> {
        let lock = self
            .acquire_lock()?
            .context("another deployment is active")?;
        let sha = fetch_branch(
            &self.mirror_path(),
            &self.opts.repo,
            &self.opts.branch,
            &self.opts.env,
        )?;
        self.deploy_locked(lock, &sha, true).await
    }

    pub async fn rollback(&mut self, force: bool) -> Result<()> {
        let mut lock = self
            .acquire_lock()?
            .context("another deployment is active")?;
        lock.set_target("rollback")?;
        let last_good = self.backups_dir().join("last-good");
        if !last_good.join("meta.json").is_file() {
            bail!("no previous generation available to roll back to");
        }
        let _rollout = self
            .admit_switchover(force)
            .await
            .context("rollback deferred")?;
        let rolled_rev = self
            .state
            .deployed
            .as_ref()
            .map(|d| d.revision.clone())
            .unwrap_or_default();
        self.restore_from_backup(&last_good).await?;
        self.verify_live_health()
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;

        let now = Self::now_secs();
        self.state.deployed = self.state.previous.take();
        self.state.last_attempt = Some(AttemptRecord {
            revision: rolled_rev,
            result: "rolled_back".to_string(),
            detail: "manual rollback".to_string(),
            time: now,
        });
        self.state.waiting = None;
        self.save_state()?;
        Self::log("rollback complete");
        Ok(())
    }

    pub fn status_value(&self) -> serde_json::Value {
        let current_server = validate_binary_package(&self.current_server_link(), SERVER_BIN_NAMES)
            .map(|p| p.to_string_lossy().to_string());
        let current_board = validate_binary_package(&self.current_board_link(), BOARD_BIN_NAMES)
            .map(|p| p.to_string_lossy().to_string());
        let rollback_available = self.backups_dir().join("last-good/meta.json").is_file();
        let active = self.active_deployment();
        serde_json::json!({
            "repo": self.opts.repo,
            "branch": self.opts.branch,
            "deployed": self.state.deployed,
            "previous": self.state.previous,
            "last_attempt": self.state.last_attempt,
            "waiting": self.state.waiting.as_ref().filter(|_| active.is_none()),
            "verification_deferrals": self.state.verification_deferrals,
            "waiting_secs": self.state.waiting.as_ref().filter(|_| active.is_none())
                .map(|waiting| Self::now_secs().saturating_sub(waiting.since)),
            "active": active,
            "current_server": current_server,
            "current_board": current_board,
            "rollback_available": rollback_available,
        })
    }

    pub fn format_status(&self, as_json: bool) -> Result<String> {
        let val = self.status_value();
        if as_json {
            return Ok(serde_json::to_string_pretty(&val)?);
        }
        let mut out = String::new();
        out.push_str(&format!(
            "repo: {} ({})\n",
            self.opts.repo, self.opts.branch
        ));
        if let Some(ref d) = self.state.deployed {
            out.push_str(&format!(
                "deployed: {}\n",
                &d.revision[..12.min(d.revision.len())]
            ));
            if !d.nix_pending_files.is_empty() {
                out.push_str(&format!(
                    "nix_pending: {}\n",
                    d.nix_pending_files.join(", ")
                ));
            }
        } else {
            out.push_str("deployed: none\n");
        }
        if let Some(active) = val["active"].as_str() {
            out.push_str(&format!("active: {active}\n"));
        } else if let Some(ref w) = self.state.waiting {
            out.push_str(&format!(
                "waiting: {} ({}s, {})\n",
                &w.revision[..12.min(w.revision.len())],
                Self::now_secs().saturating_sub(w.since),
                w.reason
            ));
        }
        if let Some(ref a) = self.state.last_attempt {
            out.push_str(&format!(
                "last_attempt: {} {} ({})\n",
                &a.revision[..12.min(a.revision.len())],
                a.result,
                a.detail
            ));
        }
        out.push_str(&format!(
            "rollback_available: {}\n",
            self.backups_dir().join("last-good/meta.json").is_file()
        ));
        Ok(out)
    }
}

const MAX_CAPTURED_TAIL_LINES: usize = 64;
const MAX_CAPTURED_LINE_BYTES: usize = 4096;

struct TailLineBuffer {
    lines: VecDeque<String>,
    current: Vec<u8>,
    max_lines: usize,
    max_line_bytes: usize,
}

impl TailLineBuffer {
    fn new(max_lines: usize, max_line_bytes: usize) -> Self {
        Self {
            lines: VecDeque::new(),
            current: Vec::new(),
            max_lines,
            max_line_bytes,
        }
    }

    fn flush_line(&mut self) {
        if self.current.is_empty() {
            return;
        }
        let text = String::from_utf8_lossy(&self.current);
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            if self.lines.len() >= self.max_lines {
                self.lines.pop_front();
            }
            self.lines.push_back(trimmed.to_owned());
        }
        self.current.clear();
    }

    fn push_bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            if b == b'\n' {
                self.flush_line();
            } else if self.current.len() < self.max_line_bytes {
                self.current.push(b);
            }
        }
    }

    fn finish(mut self) -> String {
        self.flush_line();
        let mut out = String::new();
        for (idx, line) in self.lines.into_iter().enumerate() {
            if idx > 0 {
                out.push('\n');
            }
            out.push_str(&line);
        }
        out
    }
}

#[cfg(unix)]
fn set_nonblocking(fd: std::os::fd::RawFd) -> std::io::Result<()> {
    // SAFETY: `fd` is an open pipe descriptor owned by the caller.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: setting `O_NONBLOCK` preserves existing flags on our owned pipe fd.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
const MAX_PIPE_READS_PER_ITER: usize = 8;

/// Read up to `MAX_PIPE_READS_PER_ITER` chunks from a non-blocking pipe so continuous
/// output on one stream cannot starve the other pipe, exit detection, or deadlines.
/// Returns `true` when the read budget was exhausted and more bytes may be ready now.
#[cfg(unix)]
fn drain_nonblocking_pipe(pipe: &mut Option<impl Read>, out: &mut TailLineBuffer) -> bool {
    let mut buf = [0u8; 8192];
    let mut reads = 0usize;
    while reads < MAX_PIPE_READS_PER_ITER {
        let Some(reader) = pipe.as_mut() else {
            return false;
        };
        match reader.read(&mut buf) {
            Ok(0) => {
                *pipe = None;
                return false;
            }
            Ok(n) => {
                out.push_bytes(&buf[..n]);
                reads += 1;
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => return false,
            Err(_) => {
                *pipe = None;
                return false;
            }
        }
    }
    pipe.is_some()
}

#[cfg(unix)]
fn child_has_exited_unreaped(pid: u32) -> std::io::Result<bool> {
    loop {
        // SAFETY: `siginfo_t` is plain C data; zero-initializing before `waitid`
        // lets us distinguish "not exited" (`si_pid == 0`) from exited while
        // `WNOWAIT` keeps the child unreaped so its PID/PGID cannot be reused.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if rc == 0 {
            // SAFETY: `waitid` succeeded and populated `si_pid` (0 if still running).
            return Ok(unsafe { info.si_pid() } != 0);
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

#[cfg(unix)]
fn kill_process_group(pgid: libc::pid_t) {
    if pgid > 1 {
        // SAFETY: the child was placed in its own process group (`process_group(0)`)
        // and has NOT been reaped yet, so `pgid` is still reserved by the kernel.
        unsafe {
            libc::killpg(pgid, libc::SIGKILL);
        }
    }
}

/// Ensures any post-spawn error or panic terminates the isolated process group
/// while its PGID is still reserved and reaps the launcher child.
#[cfg(unix)]
struct ChildProcessGroupGuard {
    child: std::process::Child,
    pgid: libc::pid_t,
    reaped: bool,
}

#[cfg(unix)]
impl ChildProcessGroupGuard {
    fn new(child: std::process::Child) -> Self {
        let pgid = child.id() as libc::pid_t;
        Self {
            child,
            pgid,
            reaped: false,
        }
    }

    fn reap(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.reaped = true;
        self.child.wait()
    }

    fn disarm(&mut self) {
        self.reaped = true;
    }
}

#[cfg(unix)]
impl Drop for ChildProcessGroupGuard {
    fn drop(&mut self) {
        if !self.reaped {
            kill_process_group(self.pgid);
            let _ = self.child.kill();
            let _ = self.child.wait();
            self.reaped = true;
        }
    }
}

#[cfg(unix)]
fn run_with_timeout(
    argv: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    timeout: Option<Duration>,
) -> Result<(i32, String, String, bool)> {
    let Some((prog, args)) = argv.split_first() else {
        bail!("empty build command");
    };
    let mut cmd = Command::new(prog);
    cmd.args(args)
        .current_dir(cwd)
        .envs(env)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let mut guard =
        ChildProcessGroupGuard::new(cmd.spawn().with_context(|| format!("spawn {prog}"))?);
    let child_pid = guard.child.id();
    let child_pgid = guard.pgid;

    // Declared after `guard` so Rust drops both pipes BEFORE `guard` on any early `?`
    // return, closing read descriptors before killing and reaping the process group.
    let mut stdout = guard.child.stdout.take();
    let mut stderr = guard.child.stderr.take();
    if let Some(ref pipe) = stdout {
        set_nonblocking(pipe.as_raw_fd()).context("set stdout nonblocking")?;
    }
    if let Some(ref pipe) = stderr {
        set_nonblocking(pipe.as_raw_fd()).context("set stderr nonblocking")?;
    }

    let mut stdout_buf = TailLineBuffer::new(MAX_CAPTURED_TAIL_LINES, MAX_CAPTURED_LINE_BYTES);
    let mut stderr_buf = TailLineBuffer::new(MAX_CAPTURED_TAIL_LINES, MAX_CAPTURED_LINE_BYTES);
    let deadline = timeout.map(|t| Instant::now() + t);
    let mut child_exited = false;
    let mut timed_out = false;
    let mut kill_grace_deadline: Option<Instant> = None;

    // Single-threaded non-blocking poll loop: drains >64 KiB pipes with a bounded
    // per-iteration read budget (so continuous output cannot starve stderr or
    // deadlines) and uses `waitid(WNOWAIT)` so the launcher PID/PGID stays reserved
    // until after the final `killpg`.
    loop {
        let stdout_more = drain_nonblocking_pipe(&mut stdout, &mut stdout_buf);
        let stderr_more = drain_nonblocking_pipe(&mut stderr, &mut stderr_buf);

        if !child_exited {
            child_exited = match child_has_exited_unreaped(child_pid) {
                Ok(exited) => exited,
                Err(err) => {
                    if err.raw_os_error() == Some(libc::ECHILD) {
                        // Child is no longer owned (already reaped, e.g. under ignored
                        // SIGCHLD), so its PID/PGID is no longer reserved — disarm
                        // before returning so Drop cannot signal a reused PGID.
                        guard.disarm();
                    }
                    return Err(err.into());
                }
            };
        }
        if child_exited && stdout.is_none() && stderr.is_none() {
            break;
        }

        let now = Instant::now();
        if !timed_out && deadline.is_some_and(|dl| now >= dl) {
            timed_out = true;
            kill_process_group(child_pgid);
            if !child_exited {
                let _ = guard.child.kill();
            }
            kill_grace_deadline = Some(now + Duration::from_millis(200));
            continue;
        }
        if let Some(grace_dl) = kill_grace_deadline
            && ((stdout.is_none() && stderr.is_none()) || now >= grace_dl)
        {
            break;
        }
        if stdout_more || stderr_more {
            continue;
        }

        let max_slice = Duration::from_millis(50);
        let wait_dur = if let Some(grace_dl) = kill_grace_deadline {
            Some(grace_dl.saturating_duration_since(now).min(max_slice))
        } else if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(now);
            Some(if child_exited {
                rem
            } else {
                rem.min(max_slice)
            })
        } else if child_exited {
            None
        } else {
            Some(max_slice)
        };

        let mut pollfds = [
            libc::pollfd {
                fd: -1,
                events: 0,
                revents: 0,
            },
            libc::pollfd {
                fd: -1,
                events: 0,
                revents: 0,
            },
        ];
        let mut nfds = 0usize;
        if let Some(ref pipe) = stdout {
            pollfds[nfds] = libc::pollfd {
                fd: pipe.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            nfds += 1;
        }
        if let Some(ref pipe) = stderr {
            pollfds[nfds] = libc::pollfd {
                fd: pipe.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            nfds += 1;
        }
        if nfds == 0 {
            order_up_gate::wait_for_child_exit(
                [child_pid],
                wait_dur.unwrap_or(Duration::from_millis(50)),
            );
        } else {
            let timeout_ms = match wait_dur {
                Some(d) => d.as_millis().min(i32::MAX as u128) as libc::c_int,
                None => -1,
            };
            // SAFETY: `pollfds[..nfds]` contains valid open pipe fds owned here.
            let _ = unsafe { libc::poll(pollfds.as_mut_ptr(), nfds as libc::nfds_t, timeout_ms) };
        }
    }

    // Close pipe read ends before reaping so no descriptor lingers.
    drop(stdout);
    drop(stderr);

    // Reap the launcher only after the last possible `killpg(child_pgid, SIGKILL)`.
    if timed_out && !child_exited {
        let _ = guard.child.kill();
    }
    let status = guard.reap()?;
    Ok((
        status.code().unwrap_or(1),
        stdout_buf.finish(),
        stderr_buf.finish(),
        timed_out,
    ))
}

#[cfg(not(unix))]
fn spawn_tail_line_drainer<R: Read + Send + 'static>(pipe: R) -> mpsc::Receiver<String> {
    let (tx, rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut reader = pipe;
        let mut tail = TailLineBuffer::new(MAX_CAPTURED_TAIL_LINES, MAX_CAPTURED_LINE_BYTES);
        let mut buf = [0u8; 8192];
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => tail.push_bytes(&buf[..n]),
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        let _ = tx.try_send(tail.finish());
    });
    rx
}

#[cfg(not(unix))]
fn run_with_timeout(
    argv: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    timeout: Option<Duration>,
) -> Result<(i32, String, String, bool)> {
    let Some((prog, args)) = argv.split_first() else {
        bail!("empty build command");
    };
    let mut cmd = Command::new(prog);
    cmd.args(args)
        .current_dir(cwd)
        .envs(env)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().with_context(|| format!("spawn {prog}"))?;
    let stdout_rx = child.stdout.take().map(spawn_tail_line_drainer);
    let stderr_rx = child.stderr.take().map(spawn_tail_line_drainer);
    let deadline = timeout.map(|t| Instant::now() + t);
    let mut timed_out = false;
    let status = if let Some(deadline) = deadline {
        loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            let now = Instant::now();
            if now >= deadline {
                let _ = child.kill();
                timed_out = true;
                break child.wait()?;
            }
            order_up_gate::wait_for_child_exit(
                [child.id()],
                deadline.saturating_duration_since(now),
            );
        }
    } else {
        child.wait()?
    };
    let collect = |rx: Option<mpsc::Receiver<String>>, timed_out: &mut bool| -> String {
        let Some(rx) = rx else {
            return String::new();
        };
        if *timed_out {
            rx.recv_timeout(Duration::from_millis(200))
                .unwrap_or_default()
        } else if let Some(dl) = deadline {
            match rx.recv_timeout(dl.saturating_duration_since(Instant::now())) {
                Ok(s) => s,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    *timed_out = true;
                    String::new()
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => String::new(),
            }
        } else {
            rx.recv().unwrap_or_default()
        }
    };
    let stdout = collect(stdout_rx, &mut timed_out);
    let stderr = collect(stderr_rx, &mut timed_out);
    Ok((status.code().unwrap_or(1), stdout, stderr, timed_out))
}

fn last_lines(stderr: &str, stdout: &str, max_lines: usize) -> String {
    let src = if !stderr.trim().is_empty() {
        stderr
    } else {
        stdout
    };
    let lines: Vec<&str> = src
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    let start = lines.len().saturating_sub(max_lines);
    lines[start..].join(" | ")
}

#[cfg(test)]
mod rollout_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args([
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.test")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.test")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    #[tokio::test]
    async fn overlapping_timer_defers_before_fetch_and_reports_live_target() {
        let tmp = tempfile::tempdir().unwrap();
        let mut opts = Options::with_defaults(tmp.path().into());
        opts.state_dir = tmp.path().join("state");
        opts.repo = tmp.path().join("missing").display().to_string();
        let mut owner = AutoDeployer::new(opts.clone()).unwrap();
        let mut lock = owner.acquire_lock().unwrap().unwrap();
        owner
            .record_waiting(&"a".repeat(40), "old blocker")
            .unwrap();
        let target = "b".repeat(40);
        lock.set_target(&target).unwrap();
        let mut timer = AutoDeployer::new(opts).unwrap();
        assert_eq!(timer.run_pass().await.unwrap(), Outcome::Waiting);
        assert!(!timer.mirror_path().exists());
        assert_eq!(timer.status_value()["active"], target);
        assert!(timer.status_value()["waiting"].is_null());
        let text = timer.format_status(false).unwrap();
        assert!(text.contains(&target));
        assert!(!text.contains("old blocker"));
        assert!(timer.retry().await.is_err());
        // Model a forked sibling holding a copy across the owner's return.
        let inherited = lock.0.try_clone().unwrap();
        drop(lock);
        assert!(timer.status_value()["active"].is_null());
        assert_eq!(timer.status_value()["waiting"]["reason"], "old blocker");
        assert!(timer.acquire_lock().unwrap().is_some());
        drop(inherited);
    }

    #[test]
    fn admission_wait_does_not_consume_build_timeout() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let gate = tmp.path().join("gate");
        fs::write(
            &gate,
            r#"#!/bin/sh
case " $* " in
  *" --timeout 1 "*) ;;
  *) exit 2 ;;
esac
sleep 1.2 || exit 3
echo "queue full" >&2
exit 75
"#,
        )
        .unwrap();
        fs::set_permissions(&gate, fs::Permissions::from_mode(0o700)).unwrap();
        let mut opts = Options::with_defaults(tmp.path().into());
        opts.state_dir = tmp.path().join("state");
        opts.lab_gate_bin = gate.display().to_string();
        opts.build_timeout_secs = 1;
        let deployer = AutoDeployer::new(opts).unwrap();
        let build = || {
            deployer.build_nix_package(
                tmp.path(),
                &"a".repeat(40),
                "server",
                "order-up-server",
                SERVER_BIN_NAMES,
                &[],
            )
        };
        assert!(matches!(build(), Err(DeployError::Wait(msg)) if msg.contains("queue full")));
        fs::write(&gate, "#!/bin/sh\nexit 124\n").unwrap();
        assert!(matches!(build(), Err(DeployError::Wait(msg)) if msg == "server build timed out"));
        fs::write(&gate, "#!/bin/sh\nexit 1\n").unwrap();
        assert!(matches!(build(), Err(DeployError::Failure(_))));
    }

    #[test]
    fn direct_command_keeps_its_local_timeout() {
        let (_, _, _, timed_out) = run_with_timeout(
            &["sleep".into(), "10".into()],
            Path::new("."),
            &HashMap::new(),
            Some(Duration::ZERO),
        )
        .unwrap();
        assert!(timed_out);
    }

    #[test]
    fn run_with_timeout_drains_over_128kib_stdout_and_stderr_without_deadlock() {
        let script = r#"
s="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
s="$s$s$s$s$s$s$s$s"
i=0
while [ "$i" -lt 300 ]; do
  printf 'out-%03d-%s\n' "$i" "$s"
  printf 'err-%03d-%s\n' "$i" "$s" >&2
  i=$((i + 1))
done
"#;
        let (rc, stdout, stderr, timed_out) = run_with_timeout(
            &["/bin/sh".into(), "-c".into(), script.into()],
            Path::new("."),
            &HashMap::new(),
            Some(Duration::from_secs(10)),
        )
        .unwrap();
        assert_eq!(rc, 0);
        assert!(!timed_out);
        assert_eq!(stdout.lines().count(), MAX_CAPTURED_TAIL_LINES);
        assert_eq!(stderr.lines().count(), MAX_CAPTURED_TAIL_LINES);
        assert!(stdout.contains("out-299-"), "missing stdout tail: {stdout}");
        assert!(!stdout.contains("out-000-"), "early stdout was not evicted");
        assert!(stderr.contains("err-299-"), "missing stderr tail: {stderr}");
        assert!(!stderr.contains("err-000-"), "early stderr was not evicted");
    }

    #[tokio::test]
    async fn end_to_end_deploy_noop_nix_pending_and_rollback() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        fs::create_dir_all(&origin).unwrap();
        fs::create_dir_all(&work).unwrap();
        git(&origin, &["init", "-q", "--bare", "-b", "main"]);
        git(&work, &["init", "-q", "-b", "main"]);
        git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );

        fs::create_dir_all(work.join("plugin")).unwrap();
        fs::create_dir_all(work.join("nix")).unwrap();
        fs::write(
            work.join("plugin/paseo-plugin.json"),
            r#"{"id":"lific-inbox"}"#,
        )
        .unwrap();
        fs::write(work.join("plugin/index.client.tsx"), "v1").unwrap();
        fs::write(work.join("nix/order-up-server.nix"), "# v1").unwrap();
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "-q", "-m", "v1"]);
        git(&work, &["push", "-q", "origin", "main"]);
        let sha1 = git(&work, &["rev-parse", "HEAD"]);

        fs::write(work.join("plugin/index.client.tsx"), "v2").unwrap();
        fs::write(work.join("nix/order-up-server.nix"), "# v2").unwrap();
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "-q", "-m", "v2"]);
        git(&work, &["push", "-q", "origin", "main"]);
        let sha2 = git(&work, &["rev-parse", "HEAD"]);

        let plugin_dir = tmp.path().join("live-plugin");
        fs::create_dir_all(plugin_dir.join("node_modules/keep")).unwrap();
        fs::write(plugin_dir.join("node_modules/keep/index.js"), "ok").unwrap();
        fs::write(
            plugin_dir.join("paseo-plugin.json"),
            r#"{"id":"lific-inbox"}"#,
        )
        .unwrap();
        fs::write(plugin_dir.join("index.client.tsx"), "v0").unwrap();

        let host_rev = tmp.path().join("host-rev");
        fs::write(&host_rev, &sha1).unwrap();

        let mut opts = Options::with_defaults(tmp.path().to_path_buf());
        opts.repo = origin.to_string_lossy().to_string();
        opts.branch = "main".to_string();
        opts.state_dir = tmp.path().join("state");
        opts.plugin_dir = Some(plugin_dir.clone());
        opts.host_revision_file = host_rev;
        opts.paseo_bin = "/nonexistent/paseo".to_string();
        opts.skip_slot_check = true;
        opts.skip_controller = true;

        let mut deployer = AutoDeployer::new(opts).unwrap();
        assert_eq!(deployer.run_pass().await.unwrap(), Outcome::Deployed);
        assert_eq!(
            fs::read_to_string(plugin_dir.join("index.client.tsx")).unwrap(),
            "v2"
        );
        assert_eq!(
            fs::read_to_string(plugin_dir.join("node_modules/keep/index.js")).unwrap(),
            "ok"
        );

        let status = deployer.status_value();
        assert_eq!(status["deployed"]["revision"], sha2);
        assert_eq!(
            status["deployed"]["nix_pending_files"],
            serde_json::json!(["nix/order-up-server.nix"])
        );
        assert_eq!(status["rollback_available"], true);

        // Idempotent second pass.
        assert_eq!(deployer.run_pass().await.unwrap(), Outcome::Noop);

        // Rollback restores v0 and subsequent run skips sha2.
        deployer.rollback(false).await.unwrap();
        assert_eq!(
            fs::read_to_string(plugin_dir.join("index.client.tsx")).unwrap(),
            "v0"
        );
        assert_eq!(deployer.run_pass().await.unwrap(), Outcome::Skipped);
    }

    #[tokio::test]
    async fn check_quiescent_waits_for_active_land_queue_then_proceeds() {
        use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

        let tmp = tempfile::tempdir().unwrap();
        let db_path = resolve_runs_db_path(tmp.path());
        fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        let opts_db = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new()
            .connect_with(opts_db)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE land_queue (
                id INTEGER PRIMARY KEY,
                repository TEXT NOT NULL,
                pr_number INTEGER NOT NULL,
                state TEXT NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO land_queue (id, repository, pr_number, state) \
             VALUES (7, 'example/order-up', 156, 'verifying')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let mut opts = Options::with_defaults(tmp.path().to_path_buf());
        opts.state_dir = tmp.path().join("state");
        opts.skip_controller = false;
        let mut deployer = AutoDeployer::new(opts).unwrap();

        match deployer.admit_switchover(false).await {
            Err(DeployError::Wait(msg)) => {
                assert!(
                    msg.contains("land-queue:7(example/order-up#156:verifying)"),
                    "unexpected wait message: {msg}"
                );
            }
            other => panic!("expected Wait error, got {other:?}"),
        }

        // Moving to waiting_checks unblocks deploy.
        let opts_db = SqliteConnectOptions::new().filename(&db_path);
        let pool = SqlitePoolOptions::new()
            .connect_with(opts_db)
            .await
            .unwrap();
        sqlx::query("UPDATE land_queue SET state = 'waiting_checks' WHERE id = 7")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;

        assert!(deployer.admit_switchover(false).await.is_ok());
    }

    #[tokio::test]
    async fn verify_live_health_failure_preserves_timeout_and_prior_probe_error() {
        use std::os::unix::fs::PermissionsExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let tmp = tempfile::tempdir().unwrap();
        let bin_dir = tmp.path().join("bin");
        fs::create_dir_all(&bin_dir).unwrap();
        let fake_systemctl = bin_dir.join("systemctl");
        fs::write(
            &fake_systemctl,
            "#!/bin/sh\nprintf 'active\\nrunning\\n4242\\n'\n",
        )
        .unwrap();
        fs::set_permissions(&fake_systemctl, fs::Permissions::from_mode(0o755)).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server_task = tokio::spawn(async move {
            // Attempt 1: return 503 immediately.
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut req = [0u8; 512];
                let _ = sock.read(&mut req).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                    .await;
                let _ = sock.shutdown().await;
            }
            // Attempt 2: accept and stall until the overall health deadline elapses.
            if let Ok((_sock, _)) = listener.accept().await {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });

        let mut opts = Options::with_defaults(tmp.path().to_path_buf());
        opts.state_dir = tmp.path().join("state");
        opts.server_enabled = true;
        opts.board_enabled = false;
        opts.plugin_dir = None;
        opts.server_port = port;
        opts.health_timeout_secs = 1;
        let orig_path = std::env::var("PATH").unwrap_or_default();
        opts.env.insert(
            "PATH".to_string(),
            format!("{}:{orig_path}", bin_dir.display()),
        );
        let deployer = AutoDeployer::new(opts).unwrap();

        let err = deployer
            .verify_live_health()
            .await
            .expect_err("stalling second attempt must fail health verification");
        server_task.abort();
        match err {
            DeployError::Failure(msg) => {
                assert!(
                    msg.contains("timed out"),
                    "expected timeout diagnostic in DeployError, got: {msg}"
                );
                assert!(
                    msg.contains("HTTP 503"),
                    "expected prior HTTP 503 failure in DeployError error chain, got: {msg}"
                );
            }
            other => panic!("expected DeployError::Failure, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn run_with_timeout_enforces_deadline_when_descendant_holds_pipes_open() {
        let tmp = tempfile::tempdir().unwrap();
        let argv = vec![
            "sh".to_string(),
            "-c".to_string(),
            "echo launcher-done; sleep 30 & exit 0".to_string(),
        ];
        let start = Instant::now();
        let (_code, _stdout, _stderr, timed_out) = run_with_timeout(
            &argv,
            tmp.path(),
            &HashMap::new(),
            Some(Duration::from_millis(250)),
        )
        .unwrap();
        assert!(
            timed_out,
            "deadline must still fire when a descendant keeps pipes open past parent exit"
        );
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "run_with_timeout hung waiting on descendant pipe EOF: {:?}",
            start.elapsed()
        );
    }

    #[cfg(unix)]
    #[test]
    fn run_with_timeout_does_not_starve_deadline_under_continuous_output() {
        let tmp = tempfile::tempdir().unwrap();
        let argv = vec![
            "sh".to_string(),
            "-c".to_string(),
            "while :; do printf 'flood-stdout\\n'; done".to_string(),
        ];
        let start = Instant::now();
        let (_code, stdout, _stderr, timed_out) = run_with_timeout(
            &argv,
            tmp.path(),
            &HashMap::new(),
            Some(Duration::from_millis(200)),
        )
        .unwrap();
        assert!(
            timed_out,
            "continuous stdout flood must not starve the build timeout"
        );
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "continuous stdout flood delayed timeout enforcement: {:?}",
            start.elapsed()
        );
        assert!(stdout.contains("flood-stdout"));
    }
}
