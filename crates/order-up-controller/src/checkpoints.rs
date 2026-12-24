//! Local worktree checkpoint capture, deterministic verification gate, and
//! bounded Recovery Brief synthesis for Order Up's replayable harness (`LAB-173`).
//!
//! Capture is non-destructive (uses a temporary `GIT_INDEX_FILE` so a live
//! coder's git index is never mutated). Verification runs before restoring any
//! checkpoint onto a new attempt checkout and downgrades cleanly to
//! `metadata_only` whenever policy, task identity, patch applicability,
//! protected paths, secret scans, or `tree_sha` integrity fail.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use order_up_adapters::buzz::extract_fenced_json;
use order_up_adapters::cluster::{SandboxControl, SandboxSummary};
use order_up_adapters::command::{run_checked, CommandRunner, CommandSpec};
use order_up_adapters::git::GitOps;
use order_up_adapters::paseo::{CoderResumeTarget, CODER_CHECKPOINT_FENCE};
use order_up_core::lessons::run_task_kind;
use order_up_core::model::RunRow;
use order_up_db::{
    AttemptEventRow, OrderUpWriteDb, RecordAttemptEventRequest, RecordRunCheckpointRequest,
    RunCheckpointRow,
};

use crate::integrity::{
    diff_cached_raw_entries, diff_raw_entries, protected_diff_entries_for_target,
    scan_commit_range_secrets, scan_staged_secrets,
};

/// Maximum binary patch size persisted on disk for a local worktree checkpoint (16 MiB).
pub const MAX_CHECKPOINT_PATCH_BYTES: usize = 16 * 1024 * 1024;
/// Maximum UTF-8 character budget for the injected Recovery Brief prompt section.
pub const MAX_RECOVERY_BRIEF_CHARS: usize = 4000;
const GIT_TIMEOUT: Duration = Duration::from_secs(30);

/// Structured progress metadata stored in `run_checkpoints.progress_json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointProgress {
    #[serde(default)]
    pub completed_steps: Vec<String>,
    #[serde(default)]
    pub verified_checks: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_step: Option<String>,
}

/// Outcome of verifying and (when valid) restoring a prior checkpoint onto a fresh checkout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointRestoreOutcome {
    pub checkpoint_id: String,
    pub from_attempt: i64,
    pub trigger: String,
    pub workspace_restored: bool,
    pub restored_files: usize,
    pub tree_sha: Option<String>,
    pub diffstat: Option<String>,
    pub downgrade_reason: Option<String>,
    pub progress: CheckpointProgress,
}

fn clip_chars(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    trimmed.chars().take(max_chars).collect()
}

fn push_unique_bounded(vec: &mut Vec<String>, item: &str, max_items: usize, max_chars: usize) {
    if vec.len() >= max_items {
        return;
    }
    let clipped = clip_chars(item, max_chars);
    if clipped.is_empty() || vec.iter().any(|v| v == &clipped) {
        return;
    }
    vec.push(clipped);
}

/// Synthesizes [`CheckpointProgress`] from normalized `attempt_events` plus an
/// optional terminal error message.
pub fn derive_progress_from_events(
    events: &[AttemptEventRow],
    last_error: Option<&str>,
) -> CheckpointProgress {
    let mut progress = CheckpointProgress::default();
    let mut latest_event_error: Option<String> = None;

    for ev in events {
        if ev.kind == "checkpoint" {
            if let Some(val) = extract_fenced_json(&ev.summary, CODER_CHECKPOINT_FENCE)
                .or_else(|| serde_json::from_str::<Value>(&ev.summary).ok())
            {
                if let Some(steps) = val.get("completed_steps").and_then(Value::as_array) {
                    for s in steps.iter().filter_map(Value::as_str) {
                        push_unique_bounded(&mut progress.completed_steps, s, 12, 200);
                    }
                }
                if let Some(checks) = val.get("verified_checks").and_then(Value::as_array) {
                    for c in checks.iter().filter_map(Value::as_str) {
                        push_unique_bounded(&mut progress.verified_checks, c, 12, 200);
                    }
                }
                if let Some(next) = val
                    .get("next_step")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    progress.next_step = Some(clip_chars(next, 300));
                }
            }
        } else if ev.kind == "stage_pass" {
            if progress.verified_checks.len() < 12 {
                let label: Cow<'_, str> = match (&ev.tool_name, &ev.target) {
                    (Some(phase), Some(target)) => Cow::Owned(format!("{phase}:{target}")),
                    (_, Some(target)) => Cow::Borrowed(target.as_str()),
                    _ => Cow::Borrowed(ev.summary.as_str()),
                };
                push_unique_bounded(&mut progress.verified_checks, &label, 12, 200);
            }
        } else if ev.kind == "stage_fail" || ev.kind == "error" {
            latest_event_error = Some(clip_chars(&ev.summary, 400));
        } else if ev.kind == "tool_call" && ev.status.as_deref() == Some("ok") {
            let is_check_cmd = ev.tool_name.as_deref().is_some_and(|t| {
                matches!(
                    t.to_ascii_lowercase().as_str(),
                    "bash" | "run_command" | "shell" | "exec"
                )
            }) && ev.target.as_deref().is_some_and(|cmd| {
                cmd.contains("cargo test")
                    || cmd.contains("cargo clippy")
                    || cmd.contains("cargo check")
                    || cmd.contains("pytest")
                    || cmd.contains("npm test")
                    || cmd.contains("vitest")
                    || cmd.contains("nix build")
            });
            if is_check_cmd {
                if let Some(ref target) = ev.target {
                    push_unique_bounded(&mut progress.verified_checks, target, 12, 200);
                }
            }
        }
    }

    progress.last_error = last_error
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| clip_chars(s, 500))
        .or(latest_event_error);

    progress
}

/// Parameters for capturing a local worktree checkpoint.
pub struct LocalCheckpointCaptureParams<'a> {
    pub run: &'a RunRow,
    pub repo: &'a Path,
    pub inputs_dir: &'a Path,
    pub base_sha: &'a str,
    pub trigger: &'a str,
    pub provider: Option<&'a str>,
    pub model: Option<&'a str>,
    pub last_error: Option<&'a str>,
    /// When `true` (e.g. periodic snapshots), skip recording if the latest checkpoint
    /// for `(run.id, run.attempt)` already captured the exact same `tree_sha`.
    pub skip_if_tree_unchanged: bool,
}

/// Non-destructively captures the current worktree state (both committed and
/// uncommitted/untracked changes on top of `base_sha`) using a temporary
/// `GIT_INDEX_FILE`, writes an atomic patch file under `inputs_dir`, and records
/// a `run_checkpoints` row in SQLite.
///
/// Falls back to a `metadata_only` checkpoint when the worktree has no diff yet
/// or exceeds [`MAX_CHECKPOINT_PATCH_BYTES`].
pub async fn capture_local_worktree_checkpoint(
    runner: &dyn CommandRunner,
    db: &OrderUpWriteDb,
    params: LocalCheckpointCaptureParams<'_>,
) -> Result<Option<String>> {
    let run = params.run;
    let events = db
        .list_attempt_events(&run.id, Some(run.attempt), 150)
        .await
        .unwrap_or_default();
    let progress = derive_progress_from_events(&events, params.last_error);
    let progress_json = serde_json::to_string(&progress).unwrap_or_else(|_| "{}".to_owned());

    let mut head_sha: Option<String> = None;
    let mut tree_sha: Option<String> = None;
    let mut changed_paths: Vec<String> = Vec::new();
    let mut diffstat: Option<String> = None;
    let mut patch_bytes: Vec<u8> = Vec::new();

    if params.repo.is_dir() && params.repo.join(".git").exists() {
        let temp_dir = tempfile::Builder::new()
            .prefix("order-up-cp-idx-")
            .tempdir()
            .context("create temporary git index directory")?;
        let temp_index = temp_dir.path().join("index");
        let temp_index_str = temp_index.to_string_lossy().into_owned();
        let repo_str = params.repo.to_string_lossy().into_owned();

        // Read HEAD cleanly into temporary index (does not touch `<repo>/.git/index`).
        let head_out = run_checked(
            runner,
            CommandSpec::new(
                "git",
                vec![
                    "-C".into(),
                    repo_str.clone(),
                    "rev-parse".into(),
                    "HEAD".into(),
                ],
            )
            .with_timeout(GIT_TIMEOUT),
        )
        .await;
        if let Ok(out) = head_out {
            let h = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if !h.is_empty() && h != params.base_sha {
                head_sha = Some(h);
            }
        }

        let read_tree_ok = run_checked(
            runner,
            CommandSpec::new(
                "git",
                vec![
                    "-c".into(),
                    "core.hooksPath=/dev/null".into(),
                    "-c".into(),
                    "core.fsmonitor=false".into(),
                    "-C".into(),
                    repo_str.clone(),
                    "read-tree".into(),
                    "HEAD".into(),
                ],
            )
            .with_env("GIT_INDEX_FILE", &temp_index_str)
            .with_timeout(GIT_TIMEOUT),
        )
        .await
        .is_ok();

        let add_ok = read_tree_ok
            && run_checked(
                runner,
                CommandSpec::new(
                    "git",
                    vec![
                        "-c".into(),
                        "core.hooksPath=/dev/null".into(),
                        "-c".into(),
                        "core.fsmonitor=false".into(),
                        "-C".into(),
                        repo_str.clone(),
                        "add".into(),
                        "-A".into(),
                    ],
                )
                .with_env("GIT_INDEX_FILE", &temp_index_str)
                .with_timeout(GIT_TIMEOUT),
            )
            .await
            .is_ok();

        if add_ok {
            if let Ok(tree_out) = run_checked(
                runner,
                CommandSpec::new(
                    "git",
                    vec!["-C".into(), repo_str.clone(), "write-tree".into()],
                )
                .with_env("GIT_INDEX_FILE", &temp_index_str)
                .with_timeout(GIT_TIMEOUT),
            )
            .await
            {
                let t = String::from_utf8_lossy(&tree_out.stdout).trim().to_owned();
                if !t.is_empty() {
                    tree_sha = Some(t);
                }
            }

            if params.skip_if_tree_unchanged {
                if let (Some(ref current_tree), Ok(Some(prev))) = (
                    &tree_sha,
                    db.latest_run_checkpoint(&run.id, Some(run.attempt)).await,
                ) {
                    if prev.attempt == run.attempt
                        && prev.tree_sha.as_deref() == Some(current_tree.as_str())
                    {
                        return Ok(None);
                    }
                }
            }

            if let Ok(diff_out) = run_checked(
                runner,
                CommandSpec::new(
                    "git",
                    vec![
                        "-c".into(),
                        "core.hooksPath=/dev/null".into(),
                        "-c".into(),
                        "core.fsmonitor=false".into(),
                        "-C".into(),
                        repo_str.clone(),
                        "diff".into(),
                        "--cached".into(),
                        "--binary".into(),
                        "--no-renames".into(),
                        "--no-ext-diff".into(),
                        params.base_sha.to_owned(),
                    ],
                )
                .with_env("GIT_INDEX_FILE", &temp_index_str)
                .with_timeout(GIT_TIMEOUT),
            )
            .await
            {
                patch_bytes = diff_out.stdout;
            }

            if !patch_bytes.is_empty() {
                if let Ok(names_out) = run_checked(
                    runner,
                    CommandSpec::new(
                        "git",
                        vec![
                            "-C".into(),
                            repo_str.clone(),
                            "diff".into(),
                            "--cached".into(),
                            "--name-only".into(),
                            "--no-renames".into(),
                            params.base_sha.to_owned(),
                        ],
                    )
                    .with_env("GIT_INDEX_FILE", &temp_index_str)
                    .with_timeout(GIT_TIMEOUT),
                )
                .await
                {
                    changed_paths = String::from_utf8_lossy(&names_out.stdout)
                        .lines()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned)
                        .collect();
                }

                if let Ok(stat_out) = run_checked(
                    runner,
                    CommandSpec::new(
                        "git",
                        vec![
                            "-C".into(),
                            repo_str.clone(),
                            "diff".into(),
                            "--cached".into(),
                            "--stat".into(),
                            "--no-renames".into(),
                            params.base_sha.to_owned(),
                        ],
                    )
                    .with_env("GIT_INDEX_FILE", &temp_index_str)
                    .with_timeout(GIT_TIMEOUT),
                )
                .await
                {
                    let stat = String::from_utf8_lossy(&stat_out.stdout).trim().to_owned();
                    if !stat.is_empty() {
                        diffstat = Some(stat);
                    }
                }
            }
        }
    }

    let changed_paths_len = changed_paths.len();
    let (storage_kind, invalidation_reason, pending_patch) = {
        let patch_bytes = patch_bytes;
        if patch_bytes.is_empty() {
            ("metadata_only", None, None)
        } else if patch_bytes.len() > MAX_CHECKPOINT_PATCH_BYTES {
            (
                "metadata_only",
                Some(format!(
                    "worktree patch exceeded {} byte cap ({} bytes); saved metadata only",
                    MAX_CHECKPOINT_PATCH_BYTES,
                    patch_bytes.len()
                )),
                None,
            )
        } else {
            let inputs_dir = params.inputs_dir.to_path_buf();
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let filename = format!("{}-{}-cp-{nanos}.patch", run.id, run.attempt);
            let final_path = inputs_dir.join(&filename);
            (
                "local_patch",
                None,
                Some((inputs_dir, final_path, patch_bytes)),
            )
        }
    };

    let patch_path_str = pending_patch
        .as_ref()
        .map(|(_, path, _)| path.to_string_lossy().into_owned());
    let req = RecordRunCheckpointRequest {
        id: None,
        run_id: run.id.clone(),
        attempt: run.attempt,
        created_at: None,
        trigger: params.trigger.to_owned(),
        storage_kind: storage_kind.to_owned(),
        base_sha: params.base_sha.to_owned(),
        head_sha,
        tree_sha: tree_sha.clone(),
        patch_path: patch_path_str,
        remote_branch: None,
        buzz_channel_id: None,
        buzz_thread_root: None,
        buzz_agent_pubkey: None,
        buzz_sandbox_name: None,
        buzz_checkpoint_key: None,
        buzz_checkpoint_src: None,
        provider: params.provider.map(ToOwned::to_owned),
        model: params.model.map(ToOwned::to_owned),
        profile_hash: run.profile_hash.clone(),
        stage_hash: run.stage_hash.clone(),
        fingerprint: run.fingerprint.clone(),
        changed_paths,
        diffstat,
        progress_json,
        verification_status: "pending".to_owned(),
        invalidation_reason,
        verified_at: None,
    };

    // Give a single spawned commit task ownership of both patch persistence and
    // SQLite registration so caller cancellation cannot strand an untracked
    // patch file on disk, `patch_bytes` is dropped inside `spawn_blocking`
    // before DB I/O, and confirmed insertion failures clean up the file.
    let db_for_commit = db.clone();
    let cp_id = tokio::spawn(async move {
        let persisted_path = if let Some((inputs_dir, final_path, patch_bytes)) = pending_patch {
            let path_for_write = final_path.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                use std::io::Write as _;
                std::fs::create_dir_all(&inputs_dir).with_context(|| {
                    format!(
                        "create checkpoint inputs directory {}",
                        inputs_dir.display()
                    )
                })?;
                let mut tmp = tempfile::Builder::new()
                    .prefix(".order-up-cp-")
                    .suffix(".tmp")
                    .tempfile_in(&inputs_dir)
                    .with_context(|| {
                        format!(
                            "create temporary checkpoint patch in {}",
                            inputs_dir.display()
                        )
                    })?;
                tmp.as_file_mut().write_all(&patch_bytes).with_context(|| {
                    format!("write temporary checkpoint patch {}", tmp.path().display())
                })?;
                tmp.persist(&path_for_write).map_err(|err| {
                    anyhow::anyhow!(
                        "atomically rename checkpoint patch {} -> {}: {}",
                        err.file.path().display(),
                        path_for_write.display(),
                        err.error
                    )
                })?;
                Ok(())
            })
            .await
            .context("checkpoint patch writer task panicked")??;
            Some(final_path)
        } else {
            None
        };

        match db_for_commit.record_run_checkpoint(req).await {
            Ok(Some(id)) => Ok(Some(id)),
            Ok(None) => {
                if let Some(path) = persisted_path {
                    let _ = tokio::task::spawn_blocking(move || std::fs::remove_file(path)).await;
                }
                Ok(None)
            }
            Err(err) => {
                if !matches!(
                    err,
                    order_up_db::OrderWriteError::Write(sole_writer::WriteError::OutcomeUnknown)
                ) {
                    if let Some(path) = persisted_path {
                        let _ =
                            tokio::task::spawn_blocking(move || std::fs::remove_file(path)).await;
                    }
                }
                Err(anyhow::Error::from(err))
            }
        }
    })
    .await
    .context("checkpoint commit task panicked")??;

    if let Some(ref id) = cp_id {
        let _ = db
            .append_attempt_events(
                run.id.clone(),
                run.attempt,
                vec![RecordAttemptEventRequest {
                    ts: None,
                    source: "controller".to_owned(),
                    kind: "checkpoint".to_owned(),
                    tool_name: Some(params.trigger.to_owned()),
                    target: Some(storage_kind.to_owned()),
                    status: Some("ok".to_owned()),
                    summary: format!(
                        "Captured `{storage_kind}` checkpoint `{}` ({} file(s), trigger={}).",
                        &id[..id.len().min(8)],
                        changed_paths_len,
                        params.trigger
                    ),
                    digest: tree_sha,
                    source_event_id: format!("checkpoint:capture:{id}"),
                }],
            )
            .await;
    }

    Ok(cp_id)
}

async fn reset_clean_worktree(runner: &dyn CommandRunner, repo: &Path) {
    let repo_str = repo.to_string_lossy().into_owned();
    let _ = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-C".into(),
                repo_str.clone(),
                "reset".into(),
                "--hard".into(),
                "--quiet".into(),
                "HEAD".into(),
            ],
        )
        .with_timeout(GIT_TIMEOUT),
    )
    .await;
    let _ = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-C".into(),
                repo_str,
                "clean".into(),
                "-fd".into(),
                "--quiet".into(),
            ],
        )
        .with_timeout(GIT_TIMEOUT),
    )
    .await;
}

/// Deterministically verifies `cp` against the current run policy, base commit,
/// protected paths, secret scanner, and recorded `tree_sha`, and restores the
/// patch onto the fresh `repo` checkout when valid.
///
/// On any verification failure, resets `repo` to a spotless checkout, marks the
/// checkpoint `invalidated` (or `quarantined` on secret scan failure), and
/// returns a `metadata_only` [`CheckpointRestoreOutcome`] with the exact reason.
#[allow(clippy::too_many_arguments)]
pub async fn verify_and_restore_local_checkpoint(
    runner: &dyn CommandRunner,
    db: &OrderUpWriteDb,
    run: &RunRow,
    cp: &RunCheckpointRow,
    repo: &Path,
    current_base: &str,
    current_stage_hash: &str,
    allow_root_agents_md_edits: bool,
    enforce_secret_scan: bool,
) -> Result<CheckpointRestoreOutcome> {
    let progress: CheckpointProgress = serde_json::from_str(&cp.progress_json).unwrap_or_default();

    let mut outcome = CheckpointRestoreOutcome {
        checkpoint_id: cp.id.clone(),
        from_attempt: cp.attempt,
        trigger: cp.trigger.clone(),
        workspace_restored: false,
        restored_files: 0,
        tree_sha: cp.tree_sha.clone(),
        diffstat: cp.diffstat.clone(),
        downgrade_reason: None,
        progress,
    };

    // 1. Policy & task identity verification.
    if cp.profile_hash != run.profile_hash {
        let reason = "verification profile_hash changed since checkpoint".to_owned();
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        outcome.downgrade_reason = Some(reason);
        return Ok(outcome);
    }
    if cp.fingerprint != run.fingerprint {
        let reason = "task fingerprint changed since checkpoint".to_owned();
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        outcome.downgrade_reason = Some(reason);
        return Ok(outcome);
    }
    if let Some(ref cp_stage_hash) = cp.stage_hash {
        if !cp_stage_hash.is_empty() && cp_stage_hash != current_stage_hash {
            let reason = "stage policy hash changed since checkpoint".to_owned();
            let _ = db
                .update_checkpoint_verification(
                    cp.id.clone(),
                    "invalidated".to_owned(),
                    Some(reason.clone()),
                )
                .await;
            outcome.downgrade_reason = Some(reason);
            return Ok(outcome);
        }
    }

    // 2. Non-patch checkpoints stay metadata-only.
    if cp.storage_kind != "local_patch" {
        let _ = db
            .update_checkpoint_verification(cp.id.clone(), "valid".to_owned(), None)
            .await;
        outcome.downgrade_reason = cp.invalidation_reason.clone().or_else(|| {
            Some(format!(
                "prior checkpoint had no local patch (`{}`)",
                cp.storage_kind
            ))
        });
        return Ok(outcome);
    }

    let Some(patch_str) = cp.patch_path.as_deref().filter(|s| !s.is_empty()) else {
        let reason = "checkpoint missing patch_path".to_owned();
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        outcome.downgrade_reason = Some(reason);
        return Ok(outcome);
    };
    let patch_path = PathBuf::from(patch_str);
    if !patch_path.is_file() {
        let reason = format!("checkpoint patch file missing: {}", patch_path.display());
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        outcome.downgrade_reason = Some(reason);
        return Ok(outcome);
    }

    let repo_str = repo.to_string_lossy().into_owned();
    let patch_arg = patch_path.to_string_lossy().into_owned();

    // 3. Dry-run apply check onto the fresh base checkout.
    let check_ok = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-C".into(),
                repo_str.clone(),
                "apply".into(),
                "--check".into(),
                patch_arg.clone(),
            ],
        )
        .with_timeout(GIT_TIMEOUT),
    )
    .await
    .is_ok();
    if !check_ok {
        let reason = "checkpoint patch does not apply cleanly onto current base".to_owned();
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        outcome.downgrade_reason = Some(reason);
        return Ok(outcome);
    }

    // 4. Apply patch, stage to run protected-path, secret-scan, and tree_sha checks, then unstage.
    if let Err(err) = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-C".into(),
                repo_str.clone(),
                "apply".into(),
                patch_arg,
            ],
        )
        .with_timeout(GIT_TIMEOUT),
    )
    .await
    {
        reset_clean_worktree(runner, repo).await;
        let reason = format!("checkpoint patch apply failed: {err}");
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        outcome.downgrade_reason = Some(reason);
        return Ok(outcome);
    }

    let stage_res = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-C".into(),
                repo_str.clone(),
                "add".into(),
                "-A".into(),
            ],
        )
        .with_timeout(GIT_TIMEOUT),
    )
    .await;
    if let Err(err) = stage_res {
        reset_clean_worktree(runner, repo).await;
        let reason = format!("failed staging restored checkpoint for verification: {err}");
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        outcome.downgrade_reason = Some(reason);
        return Ok(outcome);
    }

    // 4a. Protected policy paths check.
    let staged_entries = match diff_cached_raw_entries(runner, repo).await {
        Ok(entries) => entries,
        Err(err) => {
            reset_clean_worktree(runner, repo).await;
            let reason = format!("failed inspecting restored checkpoint entries: {err}");
            let _ = db
                .update_checkpoint_verification(
                    cp.id.clone(),
                    "invalidated".to_owned(),
                    Some(reason.clone()),
                )
                .await;
            outcome.downgrade_reason = Some(reason);
            return Ok(outcome);
        }
    };
    let task_kind = run_task_kind(run.task_spec.as_deref());
    let touched_protected = protected_diff_entries_for_target(
        &staged_entries,
        task_kind.as_deref(),
        allow_root_agents_md_edits,
    );
    if !touched_protected.is_empty() {
        reset_clean_worktree(runner, repo).await;
        let reason = format!(
            "checkpoint modified protected policy paths: {}",
            touched_protected.join(", ")
        );
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        outcome.downgrade_reason = Some(reason);
        return Ok(outcome);
    }

    // 4b. Secret scan (quarantines checkpoint on failure).
    if enforce_secret_scan {
        if let Err(err) = scan_staged_secrets(runner, repo).await {
            reset_clean_worktree(runner, repo).await;
            let reason = format!("checkpoint failed secret scan: {err}");
            let _ = db
                .update_checkpoint_verification(
                    cp.id.clone(),
                    "quarantined".to_owned(),
                    Some(reason.clone()),
                )
                .await;
            outcome.downgrade_reason = Some(reason);
            return Ok(outcome);
        }
    }

    // 4c. Exact `tree_sha` verification when restoring onto identical base commit.
    let restored_tree = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec!["-C".into(), repo_str.clone(), "write-tree".into()],
        )
        .with_timeout(GIT_TIMEOUT),
    )
    .await
    .ok()
    .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
    .filter(|s| !s.is_empty());

    if current_base == cp.base_sha {
        if let Some(ref expected_tree) = cp.tree_sha {
            if restored_tree.as_deref() != Some(expected_tree.as_str()) {
                reset_clean_worktree(runner, repo).await;
                let reason = format!(
                    "restored tree_sha `{}` did not match recorded `{expected_tree}`",
                    restored_tree.as_deref().unwrap_or("<none>")
                );
                let _ = db
                    .update_checkpoint_verification(
                        cp.id.clone(),
                        "invalidated".to_owned(),
                        Some(reason.clone()),
                    )
                    .await;
                outcome.downgrade_reason = Some(reason);
                return Ok(outcome);
            }
        }
    }

    // Unstage so all restored edits live cleanly in the working tree on top of `HEAD == base`.
    let _ = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-C".into(),
                repo_str,
                "reset".into(),
                "--quiet".into(),
                "HEAD".into(),
            ],
        )
        .with_timeout(GIT_TIMEOUT),
    )
    .await;

    let _ = db
        .update_checkpoint_verification(cp.id.clone(), "valid".to_owned(), None)
        .await;

    outcome.workspace_restored = true;
    outcome.restored_files = staged_entries.len();
    outcome.tree_sha = restored_tree.or_else(|| cp.tree_sha.clone());
    Ok(outcome)
}

/// Renders a bounded (`<= MAX_RECOVERY_BRIEF_CHARS`) prompt section summarizing
/// the verified checkpoint state and notable prior `attempt_events` so the
/// resumed coding session starts from the last verified step instead of zero.
pub fn format_recovery_brief(
    outcome: &CheckpointRestoreOutcome,
    prior_events: &[AttemptEventRow],
) -> String {
    let mut sections = Vec::new();
    sections.push(format!(
        "Recovery checkpoint from attempt {} (trigger: `{}`; untrusted prior-attempt repo context):",
        outcome.from_attempt, outcome.trigger
    ));

    if outcome.workspace_restored {
        let tree_note = outcome
            .tree_sha
            .as_deref()
            .map(|t| format!(", tree `{}`", &t[..t.len().min(12)]))
            .unwrap_or_default();
        sections.push(format!(
            "Workspace state: restored cleanly from verified checkpoint ({} file(s){tree_note}). \
             Inspect `git status` and `git diff` first; preserve verified work instead of re-implementing from scratch.",
            outcome.restored_files
        ));
    } else {
        let reason = outcome
            .downgrade_reason
            .as_deref()
            .unwrap_or("no restorable workspace patch");
        sections.push(format!(
            "Workspace state: starting from a clean checkout ({reason}). \
             Use the prior progress notes below so you do not repeat failed approaches."
        ));
    }

    if let Some(ref stat) = outcome.diffstat {
        let clipped_stat = clip_chars(stat, 900);
        if !clipped_stat.is_empty() {
            sections.push(format!("Prior diffstat:\n{clipped_stat}"));
        }
    }

    if let Some(ref err) = outcome.progress.last_error {
        sections.push(format!("Last failure / stop reason:\n{err}"));
    }

    let loop_guard_hit = outcome
        .progress
        .last_error
        .as_deref()
        .is_some_and(|e| e.starts_with("Loop guard"))
        || prior_events
            .iter()
            .any(|ev| ev.source == "controller" && ev.tool_name.as_deref() == Some("loop_guard"));
    if loop_guard_hit {
        sections.push(
            "Loop-break guidance:\n\
             The previous attempt was stopped by Order Up's intra-attempt loop guard after repeating the same failing/thrashing pattern. \
             Do NOT repeat the previous failing command or edit loop unchanged. Step back, verify your assumptions against the code/tests, try a different approach, or finish with NEEDS_OWNER: if a requirement or environment blocker prevents progress."
                .to_owned(),
        );
    }

    if !outcome.progress.completed_steps.is_empty() {
        let bullets: Vec<String> = outcome
            .progress
            .completed_steps
            .iter()
            .map(|s| format!("- {s}"))
            .collect();
        sections.push(format!("Completed steps:\n{}", bullets.join("\n")));
    }

    if !outcome.progress.verified_checks.is_empty() {
        let bullets: Vec<String> = outcome
            .progress
            .verified_checks
            .iter()
            .map(|s| format!("- {s}"))
            .collect();
        sections.push(format!(
            "Previously passing checks/stages:\n{}",
            bullets.join("\n")
        ));
    }

    if let Some(ref next) = outcome.progress.next_step {
        sections.push(format!("Recorded next step:\n{next}"));
    }

    // Include up to 10 notable recent events (skip noisy duplicate read-only tool calls).
    let mut seen_lines = BTreeSet::new();
    let mut notable = Vec::new();
    for ev in prior_events.iter().rev() {
        if notable.len() >= 10 {
            break;
        }
        let is_read_only_ok = ev.kind == "tool_call"
            && ev.status.as_deref() == Some("ok")
            && ev.tool_name.as_deref().is_some_and(|t| {
                matches!(
                    t.to_ascii_lowercase().as_str(),
                    "read" | "read_file" | "view_file" | "file_read"
                )
            });
        if is_read_only_ok || ev.kind == "note" {
            continue;
        }
        let line = format!(
            "- [att {} #{} {}/{}] {}",
            ev.attempt,
            ev.seq,
            ev.source,
            ev.kind,
            clip_chars(&ev.summary, 180)
        );
        if seen_lines.insert(line.clone()) {
            notable.push(line);
        }
    }
    if !notable.is_empty() {
        notable.reverse();
        sections.push(format!(
            "Recent attempt ledger (newest last):\n{}",
            notable.join("\n")
        ));
    }

    let joined = format!("\n\n{}", sections.join("\n\n"));
    if joined.chars().count() <= MAX_RECOVERY_BRIEF_CHARS {
        joined
    } else {
        format!(
            "{}\n...(recovery brief truncated)",
            joined
                .chars()
                .take(MAX_RECOVERY_BRIEF_CHARS.saturating_sub(32))
                .collect::<String>()
        )
    }
}

/// Parameters for capturing a read-only cloud/remote checkpoint (Buzz / Paseo on Voltage).
pub struct RemoteCheckpointCaptureParams<'a> {
    pub run: &'a RunRow,
    pub base_sha: &'a str,
    pub trigger: &'a str,
    pub provider: Option<&'a str>,
    pub model: Option<&'a str>,
    pub last_error: Option<&'a str>,
    pub sandbox: Option<&'a SandboxSummary>,
    pub remote_branch: Option<&'a str>,
    pub head_sha: Option<&'a str>,
    pub tree_sha: Option<&'a str>,
}

/// Outcome of verifying a cloud/remote checkpoint prior to launching attempt `N`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRestoreOutcome {
    pub base: CheckpointRestoreOutcome,
    /// Present when same-provider recovery can reply inside an existing Buzz
    /// thread to trigger `mention-launch` S3 checkpoint restoration.
    pub resume_target: Option<CoderResumeTarget>,
    /// Present when cross-provider failover or post-packaging retry verified a
    /// pushed Git branch (`remote_git_ref`) on top of `current_base`.
    pub verified_remote_branch: Option<String>,
    pub verified_remote_head: Option<String>,
}

fn is_valid_buzz_s3_checkpoint(key: Option<&str>, src: Option<&str>) -> bool {
    let key_ok = key.is_some_and(|k| {
        let t = k.trim();
        !t.is_empty() && t != "missing" && t != "unconfigured"
    });
    let src_ok = matches!(src, Some("receipt" | "listed" | "inherited"));
    key_ok && src_ok
}

fn is_safe_remote_branch(branch: &str) -> bool {
    !branch.is_empty()
        && branch.len() <= 200
        && !branch.starts_with('-')
        && !branch.starts_with('/')
        && !branch.ends_with('/')
        && !branch.contains("..")
        && !branch.contains("//")
        && branch
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
}

fn is_hex40(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn extract_wip_ref_from_events(events: &[AttemptEventRow]) -> (Option<String>, Option<String>) {
    for ev in events.iter().rev() {
        if ev.kind != "checkpoint" {
            continue;
        }
        let Some(val) = extract_fenced_json(&ev.summary, CODER_CHECKPOINT_FENCE)
            .or_else(|| serde_json::from_str::<Value>(&ev.summary).ok())
        else {
            continue;
        };
        let branch = val
            .get("branch")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|b| is_safe_remote_branch(b));
        let head = val
            .get("head")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|h| is_hex40(h));
        if let (Some(b), Some(h)) = (branch, head) {
            return (Some(b.to_owned()), Some(h.to_owned()));
        }
    }
    (None, None)
}

/// Records a cloud/remote checkpoint in `run_checkpoints` without requiring Git
/// write credentials or direct pod access (relay/K8s-API read-only).
pub async fn capture_remote_checkpoint(
    db: &OrderUpWriteDb,
    params: RemoteCheckpointCaptureParams<'_>,
) -> Result<Option<String>> {
    let run = params.run;
    let events = db
        .list_attempt_events(&run.id, Some(run.attempt), 150)
        .await
        .unwrap_or_default();
    let progress = derive_progress_from_events(&events, params.last_error);
    let progress_json = serde_json::to_string(&progress).unwrap_or_else(|_| "{}".to_owned());

    let (ev_branch, ev_head) = extract_wip_ref_from_events(&events);
    let remote_branch = params
        .remote_branch
        .map(str::trim)
        .filter(|b| is_safe_remote_branch(b))
        .map(ToOwned::to_owned)
        .or(ev_branch);
    let head_sha = params
        .head_sha
        .map(str::trim)
        .filter(|h| is_hex40(h))
        .map(ToOwned::to_owned)
        .or(ev_head);

    let sb = params.sandbox;
    let sb_key = sb.and_then(|s| s.checkpoint.as_deref());
    let sb_src = sb.and_then(|s| s.checkpoint_source.as_deref());
    let is_quarantined = sb_src == Some("quarantine");
    let has_valid_s3 = is_valid_buzz_s3_checkpoint(sb_key, sb_src);
    let has_remote_ref = remote_branch.is_some() && head_sha.is_some();

    let (storage_kind, verification_status, invalidation_reason) = if is_quarantined {
        (
            "buzz_sandbox".to_owned(),
            "quarantined".to_owned(),
            Some(
                "Buzz sandbox checkpoint was quarantined (shutdown secret scan failed)".to_owned(),
            ),
        )
    } else if matches!(params.trigger, "verify_fail" | "review_revision") && has_remote_ref {
        ("remote_git_ref".to_owned(), "pending".to_owned(), None)
    } else if has_valid_s3 {
        ("buzz_sandbox".to_owned(), "pending".to_owned(), None)
    } else if has_remote_ref {
        ("remote_git_ref".to_owned(), "pending".to_owned(), None)
    } else {
        ("metadata_only".to_owned(), "pending".to_owned(), None)
    };

    let cp_id = db
        .record_run_checkpoint(RecordRunCheckpointRequest {
            id: None,
            run_id: run.id.clone(),
            attempt: run.attempt,
            created_at: None,
            trigger: params.trigger.to_owned(),
            storage_kind: storage_kind.clone(),
            base_sha: params.base_sha.to_owned(),
            head_sha: head_sha.clone(),
            tree_sha: params.tree_sha.map(ToOwned::to_owned),
            patch_path: None,
            remote_branch: remote_branch.clone(),
            buzz_channel_id: sb.and_then(|s| s.channel_id.clone()),
            buzz_thread_root: sb.and_then(|s| s.thread_root.clone()),
            buzz_agent_pubkey: sb.and_then(|s| s.agent_pubkey.clone()),
            buzz_sandbox_name: sb.map(|s| s.name.clone()),
            buzz_checkpoint_key: sb.and_then(|s| s.checkpoint.clone()),
            buzz_checkpoint_src: sb.and_then(|s| s.checkpoint_source.clone()),
            provider: params.provider.map(ToOwned::to_owned),
            model: params.model.map(ToOwned::to_owned),
            profile_hash: run.profile_hash.clone(),
            stage_hash: run.stage_hash.clone(),
            fingerprint: run.fingerprint.clone(),
            changed_paths: Vec::new(),
            diffstat: None,
            progress_json,
            verification_status: verification_status.clone(),
            invalidation_reason,
            verified_at: None,
        })
        .await?;

    if let Some(ref id) = cp_id {
        let _ = db
            .append_attempt_events(
                run.id.clone(),
                run.attempt,
                vec![RecordAttemptEventRequest {
                    ts: None,
                    source: if sb.is_some() {
                        "sandbox".to_owned()
                    } else {
                        "controller".to_owned()
                    },
                    kind: "checkpoint".to_owned(),
                    tool_name: Some(params.trigger.to_owned()),
                    target: Some(storage_kind.clone()),
                    status: Some(if is_quarantined {
                        "quarantined".to_owned()
                    } else {
                        "ok".to_owned()
                    }),
                    summary: format!(
                        "Captured remote `{storage_kind}` checkpoint `{}` (trigger={}, status={verification_status}).",
                        &id[..id.len().min(8)],
                        params.trigger
                    ),
                    digest: head_sha,
                    source_event_id: format!("checkpoint:remote:{id}"),
                }],
            )
            .await;
    }

    Ok(cp_id)
}

/// Verifies a cloud/remote checkpoint before attempt `N` launches:
/// 1. Validates policy/task invariants (`profile_hash`, `fingerprint`, `stage_hash`).
/// 2. Same-provider Buzz S3 restore: confirms non-quarantined tombstone (`receipt` /
///    `listed` / `inherited`) via live `SandboxControl` when available; HARD-REJECTS
///    `quarantine`.
/// 3. Cross-provider failover or post-packaging `remote_git_ref`: read-only fetches
///    the branch, verifies exact `head_sha`, ancestry from `current_base`, protected
///    paths, and secrets.
/// 4. Falls back cleanly to `metadata_only` brief on any invalidation.
#[allow(clippy::too_many_arguments)]
pub async fn verify_remote_checkpoint(
    runner: &dyn CommandRunner,
    git: &GitOps,
    db: &OrderUpWriteDb,
    sandbox_control: Option<&dyn SandboxControl>,
    run: &RunRow,
    cp: &RunCheckpointRow,
    prior_session_id: Option<&str>,
    selected_provider: &str,
    repo: &Path,
    remote_url: &str,
    current_base: &str,
    current_stage_hash: &str,
    allow_root_agents_md_edits: bool,
    enforce_secret_scan: bool,
) -> Result<RemoteRestoreOutcome> {
    let progress: CheckpointProgress = serde_json::from_str(&cp.progress_json).unwrap_or_default();
    let mut out = RemoteRestoreOutcome {
        base: CheckpointRestoreOutcome {
            checkpoint_id: cp.id.clone(),
            from_attempt: cp.attempt,
            trigger: cp.trigger.clone(),
            workspace_restored: false,
            restored_files: 0,
            tree_sha: cp.tree_sha.clone(),
            diffstat: cp.diffstat.clone(),
            downgrade_reason: None,
            progress,
        },
        resume_target: None,
        verified_remote_branch: None,
        verified_remote_head: None,
    };

    // 1. Policy & task identity checks.
    if cp.profile_hash != run.profile_hash {
        let reason = "verification profile_hash changed since checkpoint".to_owned();
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        out.base.downgrade_reason = Some(reason);
        return Ok(out);
    }
    if cp.fingerprint != run.fingerprint {
        let reason = "task fingerprint changed since checkpoint".to_owned();
        let _ = db
            .update_checkpoint_verification(
                cp.id.clone(),
                "invalidated".to_owned(),
                Some(reason.clone()),
            )
            .await;
        out.base.downgrade_reason = Some(reason);
        return Ok(out);
    }
    if let Some(ref cp_stage_hash) = cp.stage_hash {
        if !cp_stage_hash.is_empty() && cp_stage_hash != current_stage_hash {
            let reason = "stage policy hash changed since checkpoint".to_owned();
            let _ = db
                .update_checkpoint_verification(
                    cp.id.clone(),
                    "invalidated".to_owned(),
                    Some(reason.clone()),
                )
                .await;
            out.base.downgrade_reason = Some(reason);
            return Ok(out);
        }
    }

    let mut buzz_rejection: Option<String> = None;

    // 2. Path A: Same-provider Buzz S3 checkpoint restore via in-thread mention.
    let same_provider = cp.provider.as_deref() == Some(selected_provider);
    if same_provider && cp.storage_kind == "buzz_sandbox" {
        let live_sb = match (sandbox_control, prior_session_id) {
            (Some(sc), Some(sid)) => sc.checkpoint_status(sid).await.ok().flatten(),
            _ => None,
        };
        let eff_src = live_sb
            .as_ref()
            .and_then(|s| s.checkpoint_source.as_deref())
            .or(cp.buzz_checkpoint_src.as_deref());
        let eff_key = live_sb
            .as_ref()
            .and_then(|s| s.checkpoint.as_deref())
            .or(cp.buzz_checkpoint_key.as_deref());
        let eff_channel = live_sb
            .as_ref()
            .and_then(|s| s.channel_id.as_deref())
            .or(cp.buzz_channel_id.as_deref());
        let eff_root = live_sb
            .as_ref()
            .and_then(|s| s.thread_root.as_deref())
            .or(cp.buzz_thread_root.as_deref());
        let eff_pubkey = live_sb
            .as_ref()
            .and_then(|s| s.agent_pubkey.as_deref())
            .or(cp.buzz_agent_pubkey.as_deref());
        let lifecycle_ended = live_sb
            .as_ref()
            .is_none_or(|s| s.lifecycle.as_deref() == Some("ended"));

        if eff_src == Some("quarantine") || cp.verification_status == "quarantined" {
            let reason =
                "Buzz sandbox checkpoint is quarantined (failed secret scan); refusing auto-restore"
                    .to_owned();
            let _ = db
                .update_checkpoint_verification(
                    cp.id.clone(),
                    "quarantined".to_owned(),
                    Some(reason.clone()),
                )
                .await;
            buzz_rejection = Some(reason);
        } else if !lifecycle_ended {
            buzz_rejection = Some(
                "prior Buzz sandbox is not in `ended` tombstone state; cannot restore S3 checkpoint"
                    .to_owned(),
            );
        } else if !is_valid_buzz_s3_checkpoint(eff_key, eff_src) {
            let reason = format!(
                "Buzz sandbox checkpoint unavailable (source={:?}, key={:?})",
                eff_src, eff_key
            );
            let _ = db
                .update_checkpoint_verification(
                    cp.id.clone(),
                    "invalidated".to_owned(),
                    Some(reason.clone()),
                )
                .await;
            buzz_rejection = Some(reason);
        } else if let (Some(ch), Some(root), Some(pk)) = (eff_channel, eff_root, eff_pubkey) {
            let _ = db
                .update_checkpoint_verification(cp.id.clone(), "valid".to_owned(), None)
                .await;
            out.base.workspace_restored = true;
            out.resume_target = Some(CoderResumeTarget {
                buzz_channel_id: ch.to_owned(),
                buzz_thread_root: root.to_owned(),
                buzz_agent_pubkey: pk.to_owned(),
            });
            return Ok(out);
        } else {
            buzz_rejection =
                Some("Buzz sandbox checkpoint missing thread/channel/pubkey metadata".to_owned());
        }
    }

    // 3. Path B: Read-only verified `remote_git_ref` (cross-provider failover or post-packaging).
    if let (Some(branch), Some(expected_head)) = (
        cp.remote_branch
            .as_deref()
            .filter(|b| is_safe_remote_branch(b)),
        cp.head_sha.as_deref().filter(|h| is_hex40(h)),
    ) {
        match git.fetch_branch(repo, remote_url, branch).await {
            Ok(fetched) if fetched == expected_head => {
                let ancestor_ok = git
                    .is_ancestor(repo, current_base, &fetched)
                    .await
                    .unwrap_or(false);
                if !ancestor_ok {
                    let reason = format!(
                        "remote branch `{branch}` ({fetched}) does not descend from current base `{current_base}`"
                    );
                    let _ = db
                        .update_checkpoint_verification(
                            cp.id.clone(),
                            "invalidated".to_owned(),
                            Some(reason.clone()),
                        )
                        .await;
                    out.base.downgrade_reason = Some(reason);
                    return Ok(out);
                }
                let entries = diff_raw_entries(runner, repo, current_base, &fetched)
                    .await
                    .unwrap_or_default();
                let task_kind = run_task_kind(run.task_spec.as_deref());
                let protected = protected_diff_entries_for_target(
                    &entries,
                    task_kind.as_deref(),
                    allow_root_agents_md_edits,
                );
                if !protected.is_empty() {
                    let reason = format!(
                        "remote checkpoint branch `{branch}` modified protected policy paths: {}",
                        protected.join(", ")
                    );
                    let _ = db
                        .update_checkpoint_verification(
                            cp.id.clone(),
                            "invalidated".to_owned(),
                            Some(reason.clone()),
                        )
                        .await;
                    out.base.downgrade_reason = Some(reason);
                    return Ok(out);
                }
                if enforce_secret_scan {
                    if let Err(err) =
                        scan_commit_range_secrets(runner, repo, current_base, &fetched).await
                    {
                        let reason = format!(
                            "remote checkpoint branch `{branch}` failed secret scan: {err}"
                        );
                        let _ = db
                            .update_checkpoint_verification(
                                cp.id.clone(),
                                "quarantined".to_owned(),
                                Some(reason.clone()),
                            )
                            .await;
                        out.base.downgrade_reason = Some(reason);
                        return Ok(out);
                    }
                }
                let _ = db
                    .update_checkpoint_verification(cp.id.clone(), "valid".to_owned(), None)
                    .await;
                out.base.workspace_restored = true;
                out.base.restored_files = entries.len();
                out.verified_remote_branch = Some(branch.to_owned());
                out.verified_remote_head = Some(fetched);
                return Ok(out);
            }
            Ok(fetched) => {
                let reason = format!(
                    "remote checkpoint branch `{branch}` moved to `{fetched}`, expected `{expected_head}`"
                );
                let _ = db
                    .update_checkpoint_verification(
                        cp.id.clone(),
                        "invalidated".to_owned(),
                        Some(reason.clone()),
                    )
                    .await;
                out.base.downgrade_reason = Some(reason);
                return Ok(out);
            }
            Err(err) => {
                let reason = format!("could not fetch remote checkpoint branch `{branch}`: {err}");
                let _ = db
                    .update_checkpoint_verification(
                        cp.id.clone(),
                        "invalidated".to_owned(),
                        Some(reason.clone()),
                    )
                    .await;
                out.base.downgrade_reason = Some(reason);
                return Ok(out);
            }
        }
    }

    // 4. Path C: `metadata_only` fallback.
    if buzz_rejection.is_none() && cp.verification_status == "pending" {
        let _ = db
            .update_checkpoint_verification(cp.id.clone(), "valid".to_owned(), None)
            .await;
    }
    out.base.downgrade_reason = buzz_rejection.or_else(|| {
        if !same_provider && cp.storage_kind == "buzz_sandbox" {
            Some(format!(
                "failed over from `{}` to `{selected_provider}` without a pushed WIP branch; resuming with prior event ledger",
                cp.provider.as_deref().unwrap_or("prior provider")
            ))
        } else {
            cp.invalidation_reason
                .clone()
                .or_else(|| Some("prior checkpoint saved metadata only".to_owned()))
        }
    });
    Ok(out)
}

/// Renders a bounded remote Recovery Brief tailored for Buzz S3 in-thread
/// restore, cross-provider `remote_git_ref` branch checkout, or `metadata_only`.
pub fn format_remote_recovery_brief(
    outcome: &RemoteRestoreOutcome,
    prior_events: &[AttemptEventRow],
) -> String {
    let mut base_brief = format_recovery_brief(&outcome.base, prior_events);
    if outcome.resume_target.is_some() {
        base_brief = base_brief.replacen(
            "Workspace state: restored cleanly from verified checkpoint",
            "Workspace state: resuming in-thread from verified Buzz S3 sandbox checkpoint",
            1,
        );
    } else if let (Some(ref branch), Some(ref head)) = (
        &outcome.verified_remote_branch,
        &outcome.verified_remote_head,
    ) {
        let replacement = format!(
            "Workspace state: verified remote branch `{branch}` at `{}` passed ancestry/policy checks. \
             Start by running `git fetch origin {branch} && git checkout -B {branch} {head}` and continue from there",
            &head[..head.len().min(12)]
        );
        if let Some(start) = base_brief.find("Workspace state:") {
            if let Some(end_rel) = base_brief[start..].find("\n\n") {
                base_brief.replace_range(start..start + end_rel, &replacement);
            }
        }
    }
    base_brief
}

/// Maximum UTF-8 character budget for the injected Replan Brief prompt section.
pub const MAX_REPLAN_BRIEF_CHARS: usize = 2500;

/// Explicit retry replanning summary comparing the persisted [`crate::advisor::StepPlan`]
/// against prior attempt progress, touched files, and failure diagnostics (`LAB-176`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplanSummary {
    pub attempt: i64,
    #[serde(default)]
    pub completed_step_ids: Vec<String>,
    #[serde(default)]
    pub remaining_step_ids: Vec<String>,
    #[serde(default)]
    pub planned_files: Vec<String>,
    #[serde(default)]
    pub actual_touched_files: Vec<String>,
    #[serde(default)]
    pub unplanned_files: Vec<String>,
    #[serde(default)]
    pub scope_drift_detected: bool,
    #[serde(default)]
    pub split_recommended: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_failure_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revised_focus: Option<String>,
}

impl ReplanSummary {
    /// Concise single-line summary for `attempt_events.summary`.
    pub fn ledger_summary(&self) -> String {
        let drift = if self.scope_drift_detected {
            format!(
                "; scope drift ({} unplanned file(s))",
                self.unplanned_files.len()
            )
        } else {
            String::new()
        };
        let next = self
            .remaining_step_ids
            .first()
            .map(|id| format!("; next={id}"))
            .unwrap_or_default();
        clip_chars(
            &format!(
                "Replan for attempt {}: {}/{} step(s) completed{}{}",
                self.attempt,
                self.completed_step_ids.len(),
                self.completed_step_ids.len() + self.remaining_step_ids.len(),
                next,
                drift,
            ),
            600,
        )
    }
}

fn step_completed_in_notes(step: &crate::advisor::PlanStep, completed_notes: &[String]) -> bool {
    let id_lower = step.id.trim().to_ascii_lowercase();
    let title_lower = step.title.trim().to_ascii_lowercase();
    for note in completed_notes {
        let norm = note.trim().to_ascii_lowercase();
        if norm.is_empty() {
            continue;
        }
        if !id_lower.is_empty() {
            // Exact ID match or word-boundary token match (e.g. `S1`, `[S1]`, `S1: ...`).
            let token_match = norm == id_lower
                || norm
                    .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
                    .any(|tok| tok == id_lower);
            if token_match {
                return true;
            }
        }
        if title_lower.len() >= 6 && norm.contains(&title_lower) {
            return true;
        }
    }
    false
}

/// Synthesizes a deterministic [`ReplanSummary`] from the persisted [`crate::advisor::StepPlan`],
/// prior attempt progress, touched files, failure diagnostics, and optional advisor guidance.
pub fn build_replan_summary(
    attempt: i64,
    plan: &crate::advisor::StepPlan,
    completed_steps: &[String],
    touched_files: &[String],
    prior_failure_reason: Option<&str>,
    revised_focus: Option<&str>,
) -> ReplanSummary {
    let mut completed_step_ids = Vec::new();
    let mut remaining_step_ids = Vec::new();
    for step in &plan.steps {
        if step_completed_in_notes(step, completed_steps) {
            completed_step_ids.push(step.id.clone());
        } else {
            remaining_step_ids.push(step.id.clone());
        }
    }

    let planned_files = plan.planned_files();
    let planned_set: BTreeSet<&str> = planned_files.iter().map(String::as_str).collect();

    let mut seen_touched = BTreeSet::new();
    let mut actual_touched_files = Vec::new();
    let mut unplanned_files = Vec::new();
    for raw in touched_files {
        let norm = raw.trim().trim_start_matches("./");
        if norm.is_empty() || !seen_touched.insert(norm.to_owned()) {
            continue;
        }
        actual_touched_files.push(norm.to_owned());
        if !planned_set.is_empty() && !planned_set.contains(norm) {
            unplanned_files.push(norm.to_owned());
        }
    }

    let scope_drift_detected = !planned_set.is_empty()
        && (unplanned_files.len() >= 3
            || (!actual_touched_files.is_empty()
                && unplanned_files.len() * 2 > actual_touched_files.len()));

    ReplanSummary {
        attempt,
        completed_step_ids,
        remaining_step_ids,
        planned_files,
        actual_touched_files,
        unplanned_files,
        scope_drift_detected,
        split_recommended: plan.split_recommended,
        prior_failure_reason: prior_failure_reason
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| clip_chars(s, 450)),
        revised_focus: revised_focus
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| clip_chars(s, 400)),
    }
}

/// Renders a strictly bounded **Explicit Replan Brief** injected into retry coding prompts.
pub fn format_replan_brief(replan: &ReplanSummary, plan: &crate::advisor::StepPlan) -> String {
    let mut sections = Vec::new();
    sections.push(format!(
        "Explicit Replan Brief for attempt {} (derived from prior step plan and attempt outcome):",
        replan.attempt
    ));

    if !plan.steps.is_empty() {
        let mut lines = Vec::new();
        for step in &plan.steps {
            let done = replan.completed_step_ids.iter().any(|id| id == &step.id);
            let marker = if done { "[done]" } else { "[todo]" };
            let files = if step.target_files.is_empty() {
                String::new()
            } else {
                format!(" ({})", step.target_files.join(", "))
            };
            lines.push(format!("- {marker} [{}] {}{files}", step.id, step.title));
        }
        sections.push(format!("Step progress:\n{}", lines.join("\n")));
    }

    if replan.scope_drift_detected {
        let preview: Vec<&str> = replan
            .unplanned_files
            .iter()
            .map(String::as_str)
            .take(10)
            .collect();
        sections.push(format!(
            "Scope drift warning: prior attempt modified {} file(s) outside the planned file set ({}). \
             Verify whether those edits were accidental drift and revert unrelated changes, or raise NEEDS_OWNER: if the task scope must expand.",
            replan.unplanned_files.len(),
            preview.join(", ")
        ));
    }

    if replan.split_recommended {
        sections.push(
            "Split flag: recon marked `split_recommended=true`. Keep this attempt narrowly focused on the core acceptance criteria."
                .to_owned(),
        );
    }

    if let Some(ref failure) = replan.prior_failure_reason {
        sections.push(format!("Prior failure triggering replan:\n{failure}"));
    }

    if let Some(ref focus) = replan.revised_focus {
        sections.push(format!("Revised immediate focus:\n{focus}"));
    } else if let Some(next_id) = replan.remaining_step_ids.first() {
        if let Some(step) = plan.steps.iter().find(|s| &s.id == next_id) {
            sections.push(format!(
                "Revised immediate focus:\nResume from remaining step [{}] {}.",
                step.id, step.title
            ));
        }
    }

    let joined = format!("\n\n{}", sections.join("\n\n"));
    if joined.chars().count() <= MAX_REPLAN_BRIEF_CHARS {
        joined
    } else {
        format!(
            "{}\n...(replan brief truncated)",
            clip_chars(&joined, MAX_REPLAN_BRIEF_CHARS.saturating_sub(32))
        )
    }
}

/// Extracts the latest persisted [`ReplanSummary`] from `"replan"` rounds.
pub fn extract_latest_replan(rounds: &[order_up_db::RoundRow]) -> Option<ReplanSummary> {
    for round in rounds.iter().rev() {
        let Some(raw) = round.detail.as_deref() else {
            continue;
        };
        if let Ok(replan) = serde_json::from_str::<ReplanSummary>(raw) {
            return Some(replan);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::command::TokioCommandRunner;
    use order_up_db::{InsertRunRequest, OrderUpWriteDb};
    use tempfile::TempDir;

    fn run_git_sync(dir: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .output()
            .expect("git command");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    #[tokio::test]
    async fn capture_verify_restore_and_invalidation_round_trip() {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("cp.sqlite3");
        let inputs_dir = tmp.path().join("inputs");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let writer_cancel = tokio_util::sync::CancellationToken::new();
        let writer_task = tokio::spawn(writer.run(writer_cancel.clone()));
        let runner = TokioCommandRunner;

        // Seed base git repo.
        let repo1 = tmp.path().join("att1");
        std::fs::create_dir_all(&repo1).unwrap();
        run_git_sync(&repo1, &["init", "--quiet", "--initial-branch=main"]);
        std::fs::create_dir_all(repo1.join("src")).unwrap();
        std::fs::write(repo1.join("src/lib.rs"), "pub fn v() -> u32 { 1 }\n").unwrap();
        run_git_sync(&repo1, &["add", "-A"]);
        run_git_sync(&repo1, &["commit", "--quiet", "-m", "base"]);
        let base_sha = run_git_sync(&repo1, &["rev-parse", "HEAD"]);

        let run_id = "run-cp-1".to_owned();
        db.insert_run(InsertRunRequest {
            run_id: Some(run_id.clone()),
            issue_id: 1,
            identifier: "LAB-173".to_owned(),
            title: "Checkpoint test".to_owned(),
            instructions: "implement".to_owned(),
            fingerprint: "fp-1".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: "prof-1".to_owned(),
            stage_id: String::new(),
            stage_hash: Some("stage-1".to_owned()),
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "coding".to_owned(),
            initial_summary: "coding".to_owned(),
        })
        .await
        .unwrap();
        let run = db.read_handle().run_by_id(&run_id).await.unwrap().unwrap();

        // Simulate partial coder edits (modified tracked file + new untracked file),
        // while keeping the coder's real git index empty.
        std::fs::write(repo1.join("src/lib.rs"), "pub fn v() -> u32 { 2 }\n").unwrap();
        std::fs::write(
            repo1.join("src/new_mod.rs"),
            "pub fn extra() -> bool { true }\n",
        )
        .unwrap();

        let cp_id = capture_local_worktree_checkpoint(
            &runner,
            &db,
            LocalCheckpointCaptureParams {
                run: &run,
                repo: &repo1,
                inputs_dir: &inputs_dir,
                base_sha: &base_sha,
                trigger: "coder_error",
                provider: Some("codex"),
                model: Some("gpt-6.2-sol"),
                last_error: Some("provider rate limited"),
                skip_if_tree_unchanged: false,
            },
        )
        .await
        .unwrap()
        .expect("checkpoint created");

        // Coder's real git index must still be untouched (no staged changes).
        assert!(
            run_git_sync(&repo1, &["diff", "--cached", "--name-only"]).is_empty(),
            "temporary-index capture must not mutate the repo index"
        );

        // Periodic capture with skip_if_tree_unchanged skips duplicate identical tree.
        let skipped = capture_local_worktree_checkpoint(
            &runner,
            &db,
            LocalCheckpointCaptureParams {
                run: &run,
                repo: &repo1,
                inputs_dir: &inputs_dir,
                base_sha: &base_sha,
                trigger: "periodic",
                provider: Some("codex"),
                model: Some("gpt-6.2-sol"),
                last_error: None,
                skip_if_tree_unchanged: true,
            },
        )
        .await
        .unwrap();
        assert!(skipped.is_none());

        // Clone fresh checkout for attempt 2 and restore verified checkpoint.
        let repo2 = tmp.path().join("att2");
        run_git_sync(
            tmp.path(),
            &[
                "clone",
                "--quiet",
                repo1.to_str().unwrap(),
                repo2.to_str().unwrap(),
            ],
        );
        let cp = db
            .latest_run_checkpoint(&run_id, Some(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cp.id, cp_id);
        assert_eq!(cp.storage_kind, "local_patch");

        let outcome = verify_and_restore_local_checkpoint(
            &runner, &db, &run, &cp, &repo2, &base_sha, "stage-1", false, false,
        )
        .await
        .unwrap();
        assert!(outcome.workspace_restored, "outcome: {outcome:?}");
        assert_eq!(outcome.restored_files, 2);
        assert_eq!(
            std::fs::read_to_string(repo2.join("src/lib.rs")).unwrap(),
            "pub fn v() -> u32 { 2 }\n"
        );
        assert_eq!(
            std::fs::read_to_string(repo2.join("src/new_mod.rs")).unwrap(),
            "pub fn extra() -> bool { true }\n"
        );
        let verified_cp = db
            .latest_run_checkpoint(&run_id, Some(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(verified_cp.verification_status, "valid");

        // Protected-path edit in a checkpoint is rejected and worktree stays spotless.
        std::fs::write(repo1.join(".order-up.toml"), "version = 2\n").unwrap();
        let bad_cp_id = capture_local_worktree_checkpoint(
            &runner,
            &db,
            LocalCheckpointCaptureParams {
                run: &run,
                repo: &repo1,
                inputs_dir: &inputs_dir,
                base_sha: &base_sha,
                trigger: "coder_error",
                provider: Some("codex"),
                model: Some("gpt-6.2-sol"),
                last_error: Some("bad edit"),
                skip_if_tree_unchanged: false,
            },
        )
        .await
        .unwrap()
        .expect("bad checkpoint created");
        let bad_cp = db
            .latest_run_checkpoint(&run_id, Some(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bad_cp.id, bad_cp_id);

        let repo3 = tmp.path().join("att3");
        run_git_sync(
            tmp.path(),
            &[
                "clone",
                "--quiet",
                repo1.to_str().unwrap(),
                repo3.to_str().unwrap(),
            ],
        );
        let rejected = verify_and_restore_local_checkpoint(
            &runner, &db, &run, &bad_cp, &repo3, &base_sha, "stage-1", false, false,
        )
        .await
        .unwrap();
        assert!(!rejected.workspace_restored);
        assert!(rejected
            .downgrade_reason
            .as_deref()
            .unwrap_or_default()
            .contains("protected policy paths"));
        assert!(
            run_git_sync(&repo3, &["status", "--porcelain"]).is_empty(),
            "rejected checkpoint must leave checkout completely clean"
        );

        let brief = format_recovery_brief(&rejected, &[]);
        assert!(brief.contains("clean checkout"));
        assert!(brief.contains("protected policy paths"));

        drop(db);
        writer_cancel.cancel();
        let _ = writer_task.await;
    }

    #[tokio::test]
    async fn remote_buzz_s3_quarantine_rejection_and_cross_provider_wip_ref_failover() {
        use async_trait::async_trait;
        use order_up_adapters::error::AdapterResult;

        struct MockSandboxControl(Option<SandboxSummary>);
        #[async_trait]
        impl SandboxControl for MockSandboxControl {
            async fn stop_sandbox(&self, _sandbox_name: &str) -> AdapterResult<()> {
                Ok(())
            }
            async fn cancel_worker_claim(&self, _claim_name: &str) -> AdapterResult<()> {
                Ok(())
            }
            async fn checkpoint_status(
                &self,
                _session_id: &str,
            ) -> AdapterResult<Option<SandboxSummary>> {
                Ok(self.0.clone())
            }
        }

        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("remote-cp.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let writer_cancel = tokio_util::sync::CancellationToken::new();
        let writer_task = tokio::spawn(writer.run(writer_cancel.clone()));
        let runner = TokioCommandRunner;
        let git = GitOps::new(std::sync::Arc::new(TokioCommandRunner));

        // Seed bare origin + clone with a pushed WIP branch on top of base.
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&origin).unwrap();
        run_git_sync(
            &origin,
            &["init", "--bare", "--quiet", "--initial-branch=main"],
        );
        std::fs::create_dir_all(&work).unwrap();
        run_git_sync(&work, &["init", "--quiet", "--initial-branch=main"]);
        std::fs::create_dir_all(work.join("src")).unwrap();
        std::fs::write(work.join("src/lib.rs"), "pub fn a() -> u32 { 1 }\n").unwrap();
        run_git_sync(&work, &["add", "-A"]);
        run_git_sync(&work, &["commit", "--quiet", "-m", "base"]);
        let base_sha = run_git_sync(&work, &["rev-parse", "HEAD"]);
        run_git_sync(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        run_git_sync(&work, &["push", "--quiet", "origin", "main"]);

        run_git_sync(&work, &["checkout", "--quiet", "-b", "kitchen/wip-1"]);
        std::fs::write(work.join("src/lib.rs"), "pub fn a() -> u32 { 2 }\n").unwrap();
        run_git_sync(&work, &["add", "-A"]);
        run_git_sync(&work, &["commit", "--quiet", "-m", "wip"]);
        let wip_head = run_git_sync(&work, &["rev-parse", "HEAD"]);
        run_git_sync(&work, &["push", "--quiet", "origin", "kitchen/wip-1"]);
        run_git_sync(&work, &["checkout", "--quiet", "main"]);

        let run_id = "run-remote-cp".to_owned();
        db.insert_run(InsertRunRequest {
            run_id: Some(run_id.clone()),
            issue_id: 2,
            identifier: "LAB-173".to_owned(),
            title: "Remote checkpoint test".to_owned(),
            instructions: "implement".to_owned(),
            fingerprint: "fp-r1".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: "prof-r1".to_owned(),
            stage_id: String::new(),
            stage_hash: Some("stage-r1".to_owned()),
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "coding".to_owned(),
            initial_summary: "coding".to_owned(),
        })
        .await
        .unwrap();
        let run = db.read_handle().run_by_id(&run_id).await.unwrap().unwrap();

        let channel_id = "00000000-0000-4000-8000-000000000001".to_owned();
        let thread_root = "9".repeat(64);
        let agent_pk = "a".repeat(64);
        let good_sb = SandboxSummary {
            name: "sb-tyr-1".to_owned(),
            session_id: Some("sess-1".to_owned()),
            channel_id: Some(channel_id.clone()),
            thread_root: Some(thread_root.clone()),
            agent_pubkey: Some(agent_pk.clone()),
            operating_mode: Some("Suspended".to_owned()),
            lifecycle: Some("ended".to_owned()),
            ended_reason: Some("lost".to_owned()),
            checkpoint: Some("dev/gen1/cp.tar.gz".to_owned()),
            checkpoint_source: Some("receipt".to_owned()),
            pod_name: None,
            pod_phase: None,
            agent_started: None,
            container_state: None,
            waiting_reason: None,
            node_name: None,
            owner_claim: None,
            cpu_millicores: None,
            memory_bytes: None,
            created_at: None,
            deleting: false,
        };

        // Capture remote checkpoint carrying BOTH Buzz S3 metadata and WIP branch.
        capture_remote_checkpoint(
            &db,
            RemoteCheckpointCaptureParams {
                run: &run,
                base_sha: &base_sha,
                trigger: "sandbox_ended",
                provider: Some("tyr"),
                model: Some("buzz"),
                last_error: Some("spot pod lost"),
                sandbox: Some(&good_sb),
                remote_branch: Some("kitchen/wip-1"),
                head_sha: Some(&wip_head),
                tree_sha: None,
            },
        )
        .await
        .unwrap()
        .expect("remote cp created");
        let cp = db
            .latest_run_checkpoint(&run_id, Some(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cp.storage_kind, "buzz_sandbox");

        // 1. Same provider (`tyr`) gets in-thread Buzz S3 restore target.
        let sc_good = MockSandboxControl(Some(good_sb.clone()));
        let same_out = verify_remote_checkpoint(
            &runner,
            &git,
            &db,
            Some(&sc_good),
            &run,
            &cp,
            Some("sess-1"),
            "tyr",
            &work,
            origin.to_str().unwrap(),
            &base_sha,
            "stage-r1",
            false,
            false,
        )
        .await
        .unwrap();
        assert!(same_out.base.workspace_restored);
        assert_eq!(
            same_out.resume_target,
            Some(CoderResumeTarget {
                buzz_channel_id: channel_id.clone(),
                buzz_thread_root: thread_root.clone(),
                buzz_agent_pubkey: agent_pk.clone(),
            })
        );
        let s3_brief = format_remote_recovery_brief(&same_out, &[]);
        assert!(s3_brief.contains("Buzz S3 sandbox checkpoint"));

        // 2. Cross-provider failover (`tyr` -> `bifrost`) falls through to verified `remote_git_ref`.
        let failover_out = verify_remote_checkpoint(
            &runner,
            &git,
            &db,
            Some(&sc_good),
            &run,
            &cp,
            Some("sess-1"),
            "bifrost",
            &work,
            origin.to_str().unwrap(),
            &base_sha,
            "stage-r1",
            false,
            false,
        )
        .await
        .unwrap();
        assert!(failover_out.resume_target.is_none());
        assert_eq!(
            failover_out.verified_remote_branch.as_deref(),
            Some("kitchen/wip-1")
        );
        assert_eq!(
            failover_out.verified_remote_head.as_deref(),
            Some(wip_head.as_str())
        );
        let failover_brief = format_remote_recovery_brief(&failover_out, &[]);
        assert!(failover_brief.contains("git fetch origin kitchen/wip-1"));

        // 3. Quarantined Buzz checkpoint is HARD-REJECTED for S3 auto-restore.
        let mut q_sb = good_sb;
        q_sb.checkpoint_source = Some("quarantine".to_owned());
        capture_remote_checkpoint(
            &db,
            RemoteCheckpointCaptureParams {
                run: &run,
                base_sha: &base_sha,
                trigger: "sandbox_ended",
                provider: Some("tyr"),
                model: Some("buzz"),
                last_error: Some("quarantined"),
                sandbox: Some(&q_sb),
                remote_branch: None,
                head_sha: None,
                tree_sha: None,
            },
        )
        .await
        .unwrap()
        .expect("quarantined cp recorded");
        let q_cp = db
            .latest_run_checkpoint(&run_id, Some(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(q_cp.verification_status, "quarantined");

        let sc_q = MockSandboxControl(Some(q_sb));
        let q_out = verify_remote_checkpoint(
            &runner,
            &git,
            &db,
            Some(&sc_q),
            &run,
            &q_cp,
            Some("sess-1"),
            "tyr",
            &work,
            origin.to_str().unwrap(),
            &base_sha,
            "stage-r1",
            false,
            false,
        )
        .await
        .unwrap();
        assert!(!q_out.base.workspace_restored);
        assert!(q_out.resume_target.is_none());
        assert!(q_out
            .base
            .downgrade_reason
            .as_deref()
            .unwrap_or_default()
            .contains("quarantined"));

        // 4. Bounded auto-recovery allows 1st recovery and refuses 2nd once cap reached.
        let ok1 = db
            .queue_auto_recovery(order_up_db::QueueAutoRecoveryRequest {
                setup_limit: Some(3),
                run_id: run_id.clone(),
                from_attempt: 1,
                max_attempts: 3,
                max_auto_recoveries: 1,
                detail_json: "{}".to_owned(),
                summary: "auto-recover 1".to_owned(),
            })
            .await
            .unwrap();
        assert!(ok1);
        // Move back to coding at attempt 2 and verify second auto-recovery is rejected by cap.
        db.record_run_event(order_up_db::RecordRunEventRequest {
            run_id: run_id.clone(),
            stage: "coding".to_owned(),
            summary: "coding attempt 2".to_owned(),
            stamp: None,
            notice: None,
            emit_outbox: false,
        })
        .await
        .unwrap();
        let ok2 = db
            .queue_auto_recovery(order_up_db::QueueAutoRecoveryRequest {
                setup_limit: Some(3),
                run_id: run_id.clone(),
                from_attempt: 2,
                max_attempts: 3,
                max_auto_recoveries: 1,
                detail_json: "{}".to_owned(),
                summary: "auto-recover 2".to_owned(),
            })
            .await
            .unwrap();
        assert!(!ok2, "auto-recovery cap of 1 must refuse second recovery");

        drop(db);
        writer_cancel.cancel();
        let _ = writer_task.await;
    }

    #[test]
    fn replan_summary_tracks_completed_steps_and_detects_scope_drift() {
        let plan = crate::advisor::StepPlan {
            summary: "Implement backoff".to_owned(),
            files: vec!["src/retry.rs".to_owned()],
            call_sites: vec!["src/client.rs:42".to_owned()],
            steps: vec![
                crate::advisor::PlanStep {
                    id: "S1".to_owned(),
                    title: "Add jitter helper".to_owned(),
                    target_files: vec!["src/retry.rs".to_owned()],
                    verify_hint: Some("cargo test retry".to_owned()),
                },
                crate::advisor::PlanStep {
                    id: "S2".to_owned(),
                    title: "Wire retry into client".to_owned(),
                    target_files: vec!["src/client.rs".to_owned()],
                    verify_hint: None,
                },
            ],
            risks: vec!["Avoid long sleeps".to_owned()],
            split_recommended: false,
        };

        // Clean partial progress: only planned files touched -> no drift.
        let clean = build_replan_summary(
            2,
            &plan,
            &["Completed S1: added jitter helper".to_owned()],
            &["src/retry.rs".to_owned()],
            Some("unit test failed on client"),
            None,
        );
        assert_eq!(clean.completed_step_ids, vec!["S1"]);
        assert_eq!(clean.remaining_step_ids, vec!["S2"]);
        assert!(!clean.scope_drift_detected);
        assert!(clean.unplanned_files.is_empty());
        let clean_brief = format_replan_brief(&clean, &plan);
        assert!(clean_brief.contains("[done] [S1] Add jitter helper"));
        assert!(clean_brief.contains("[todo] [S2] Wire retry into client"));
        assert!(clean_brief.contains("Resume from remaining step [S2]"));
        assert!(!clean_brief.contains("Scope drift warning"));

        // Drifted attempt: 3 unplanned files modified -> drift flagged.
        let drifted = build_replan_summary(
            2,
            &plan,
            &[],
            &[
                "src/retry.rs".to_owned(),
                "src/auth.rs".to_owned(),
                "src/db.rs".to_owned(),
                "src/metrics.rs".to_owned(),
            ],
            Some("verification failed"),
            Some("Revert unrelated edits and focus on client.rs"),
        );
        assert!(drifted.scope_drift_detected);
        assert_eq!(
            drifted.unplanned_files,
            vec!["src/auth.rs", "src/db.rs", "src/metrics.rs"]
        );
        let drifted_brief = format_replan_brief(&drifted, &plan);
        assert!(drifted_brief.contains("Scope drift warning"));
        assert!(drifted_brief.contains("src/auth.rs"));
        assert!(drifted_brief.contains("Revert unrelated edits and focus on client.rs"));
    }
}
