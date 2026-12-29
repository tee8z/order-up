//! Local Line Cook sessions. Only a bounded collector patch crosses back into
//! the controller repository. Never run controller Git in a published checkout.
use anyhow::{ensure, Context, Result};
use order_up_adapters::paseo::{CookLauncher, Paseo};
use std::collections::BTreeSet;
use std::fs::{self, DirBuilder, Permissions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;
use uuid::Uuid;

const MAX_PATCH: u64 = 8 * 1024 * 1024;
const PASEO_CLEANUP_RPC_TIMEOUT: Duration = Duration::from_secs(15);

/// Raw attempt bound for retry, review revision, conflict recovery and
/// auto-recovery writers. Local cook sessions exist only when the runtime is
/// local and the Paseo adapter exposes a cook launcher (`Session::new`).
pub(crate) fn attempt_ceiling(
    config: &crate::config::ControllerConfig,
    paseo: &dyn order_up_adapters::paseo::Paseo,
) -> order_up_core::model::AttemptCeiling {
    order_up_core::model::AttemptCeiling::for_local_cook(
        !config.is_remote_runtime() && paseo.cook_launcher().is_some(),
    )
}

/// Retry limits with the runtime attempt ceiling applied, for board and
/// watcher eligibility.
pub(crate) fn retry_limits(
    config: &crate::config::ControllerConfig,
    paseo: &dyn order_up_adapters::paseo::Paseo,
) -> order_up_core::config::Limits {
    order_up_core::config::Limits {
        attempt_ceiling: attempt_ceiling(config, paseo),
        ..config.limits
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Role {
    Implement,
    Review,
    SecondReview,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InvalidCookAttemptError {
    pub attempt: i64,
}

impl std::fmt::Display for InvalidCookAttemptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&order_up_core::model::invalid_cook_attempt_message(
            self.attempt,
        ))
    }
}

impl std::error::Error for InvalidCookAttemptError {}

#[derive(Clone)]
pub(crate) struct Session {
    launcher: CookLauncher,
    pub path: PathBuf,
    role: Role,
}

impl Session {
    pub fn new(
        launcher: CookLauncher,
        run: Uuid,
        attempt: i64,
        role: Role,
        session: Uuid,
    ) -> Result<Self> {
        if !order_up_core::model::is_valid_local_cook_attempt(attempt) {
            return Err(InvalidCookAttemptError { attempt }.into());
        }
        let path = launcher
            .root
            .join(run.to_string())
            .join(attempt.to_string())
            .join(match role {
                Role::Implement => "implement",
                Role::Review => "review",
                Role::SecondReview => "second-review",
            })
            .join(session.to_string());
        Ok(Self {
            launcher,
            path,
            role,
        })
    }

    pub async fn prepare(
        &self,
        repo: &Path,
        bundle: Option<&Path>,
        head: &str,
    ) -> Result<Checkout> {
        let session = self.clone();
        let repo = repo.to_owned();
        let source = bundle.unwrap_or(&repo).to_owned();
        let head = head.to_owned();
        tokio::task::spawn_blocking(move || {
            let setgid = session.parents(true)?;
            DirBuilder::new().mode(0o700).create(&session.path)?;
            let checkout = Checkout(Some(session));
            let session = checkout.0.as_ref().unwrap();
            clone_at(&source, &session.path, &head)?;
            let writable = session.role == Role::Implement;
            if writable {
                // Recovery, prior review and conflict repair may have seeded
                // tracked and new files. The collector diffs against HEAD, so
                // return the private worktree to HEAD before accepting output.
                git(&repo, &["add", "-A"])?;
                let seed = git(
                    &repo,
                    &[
                        "diff",
                        "--cached",
                        "--binary",
                        "--no-ext-diff",
                        "--no-textconv",
                        "HEAD",
                    ],
                )?;
                if !seed.is_empty() {
                    apply(&session.path, &seed)?;
                    git(
                        &repo,
                        &[
                            "restore",
                            "--source=HEAD",
                            "--staged",
                            "--worktree",
                            "--",
                            ".",
                        ],
                    )?;
                }
            }
            publish(&session.path, writable, setgid)?;
            Ok(checkout)
        })
        .await?
    }

    /// Prepares a synthetic read-only session checkout directly inside the cook
    /// work root (used by local reviewer evals when `order-up-cook` is active).
    pub fn prepare_synthetic_sync<F>(&self, populate: F) -> Result<Checkout>
    where
        F: FnOnce(&Path) -> Result<()>,
    {
        ensure!(
            self.role != Role::Implement,
            "Synthetic cook checkouts are read-only review sessions"
        );
        let setgid = self.parents(true)?;
        DirBuilder::new().mode(0o700).create(&self.path)?;
        let checkout = Checkout(Some(self.clone()));
        populate(&self.path)?;
        publish(&self.path, false, setgid)?;
        Ok(checkout)
    }

    // The sticky, setgid root protects owned entries. Check each parent before
    // descending, including on restart, and never follow a pre-created link.
    fn parents(&self, create: bool) -> Result<u32> {
        let mut parent = self.launcher.root.clone();
        let root = parent.symlink_metadata()?;
        ensure!(root.is_dir(), "Invalid cook root");
        // Propagate the shared root's setgid bit through the checkout. Ordinary
        // temporary roots do not need it and Nix can reject setting it.
        let setgid = root.mode() & 0o2000;
        for part in self
            .path
            .parent()
            .unwrap()
            .strip_prefix(&self.launcher.root)?
        {
            parent.push(part);
            if create {
                match DirBuilder::new().mode(0o700).create(&parent) {
                    Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e.into()),
                    _ => {}
                }
            }
            let meta = parent.symlink_metadata()?;
            // SAFETY: geteuid takes no arguments or pointers.
            ensure!(
                meta.is_dir()
                    && meta.uid() == unsafe { libc::geteuid() }
                    && meta.mode() & 0o022 == 0,
                "Unsafe cook session parent"
            );
            if create {
                fs::set_permissions(&parent, Permissions::from_mode(setgid | 0o750))?;
            }
        }
        Ok(setgid)
    }

    pub async fn collect(&self, repo: &Path) -> Result<()> {
        let session = self.clone();
        let repo = repo.to_owned();
        tokio::task::spawn_blocking(move || {
            ensure!(session.role == Role::Implement, "Cannot collect a review");
            session.parents(false)?;
            let mut child = Command::new(&session.launcher.collector)
                .arg(&session.path)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .spawn()
                .context("Starting order-up-cook-patch")?;
            let mut patch = Vec::new();
            let read = child
                .stdout
                .take()
                .unwrap()
                .take(MAX_PATCH + 1)
                .read_to_end(&mut patch);
            if read.is_err() || patch.len() as u64 > MAX_PATCH {
                let _ = child.kill();
            }
            let status = child.wait()?;
            read?;
            ensure!(patch.len() as u64 <= MAX_PATCH, "Cook patch exceeds 8 MiB");
            ensure!(status.success(), "order-up-cook-patch failed ({status})");
            apply(&repo, &patch)
        })
        .await?
    }

    pub async fn snapshot(&self, bundle: PathBuf, base: String) -> Result<tempfile::TempDir> {
        let tmp = tokio::task::spawn_blocking(move || -> Result<_> {
            let tmp = tempfile::tempdir()?;
            clone_at(&bundle, tmp.path(), &base)?;
            Ok(tmp)
        })
        .await??;
        self.collect(tmp.path()).await?;
        Ok(tmp)
    }

    pub fn cleanup(self) -> Checkout {
        Checkout(Some(self))
    }
}

pub(crate) struct Checkout(Option<Session>);

impl Checkout {
    pub fn persist(mut self) {
        self.0.take();
    }

    pub fn path(&self) -> Option<&Path> {
        self.0.as_ref().map(|session| session.path.as_path())
    }
}

/// Best-effort cleanup of Paseo agents, workspaces, and ephemeral projects tied
/// to a throwaway local cook checkout before `Checkout::drop` deletes the
/// directory from disk. Prevents lingering cook provider processes and `ENOENT`
/// working-tree watcher churn inside `paseo.service`.
pub(crate) async fn cleanup_paseo_resources(
    paseo: &dyn Paseo,
    checkout_dir: &Path,
    agent_ids: &[Uuid],
    extra_workspace_ids: &[&str],
) {
    let unique_agents: BTreeSet<Uuid> = agent_ids.iter().copied().collect();
    for id in unique_agents {
        let _ = tokio::time::timeout(PASEO_CLEANUP_RPC_TIMEOUT, paseo.stop_agent(id)).await;
        let _ = tokio::time::timeout(PASEO_CLEANUP_RPC_TIMEOUT, paseo.archive_agent(id)).await;
    }

    let canonical =
        std::fs::canonicalize(checkout_dir).unwrap_or_else(|_| checkout_dir.to_path_buf());
    let mut ws_ids: BTreeSet<String> = extra_workspace_ids
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    if let Ok(Ok(found)) = tokio::time::timeout(
        PASEO_CLEANUP_RPC_TIMEOUT,
        paseo.workspaces_for_cwd(&canonical),
    )
    .await
    {
        ws_ids.extend(found);
    }
    for ws in ws_ids {
        let _ = tokio::time::timeout(PASEO_CLEANUP_RPC_TIMEOUT, paseo.archive_workspace(&ws)).await;
    }

    if let Ok(Ok(proj_ids)) = tokio::time::timeout(
        PASEO_CLEANUP_RPC_TIMEOUT,
        paseo.projects_for_cwd(&canonical),
    )
    .await
    {
        for proj in proj_ids.into_iter().collect::<BTreeSet<_>>() {
            let _ =
                tokio::time::timeout(PASEO_CLEANUP_RPC_TIMEOUT, paseo.delete_project(&proj)).await;
        }
    }
}

impl Drop for Checkout {
    fn drop(&mut self) {
        if let Some(session) = self.0.take() {
            if let Err(err) = session
                .parents(false)
                .and_then(|_| Ok(fs::remove_dir_all(&session.path)?))
            {
                tracing::warn!(%err, "Could not remove cook checkout");
            }
        }
    }
}

fn git(repo: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new("git")
        .current_dir(repo)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(["-c", "core.hooksPath=/dev/null"])
        .args(args)
        .output()?;
    ensure!(
        out.status.success(),
        "Cook git {} failed: {}",
        args[0],
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(out.stdout)
}

fn clone_at(source: &Path, dest: &Path, head: &str) -> Result<()> {
    git(
        dest,
        &[
            "clone",
            "--no-local",
            "--no-checkout",
            "--template=",
            "--",
            &source.to_string_lossy(),
            ".",
        ],
    )?;
    git(dest, &["config", "core.hooksPath", "/dev/null"])?;
    git(dest, &["checkout", "--detach", head])?;
    git(dest, &["remote", "remove", "origin"])?;
    Ok(())
}

fn apply(repo: &Path, patch: &[u8]) -> Result<()> {
    if !patch.is_empty() {
        let mut file = tempfile::NamedTempFile::new()?;
        file.write_all(patch)?;
        git(
            repo,
            &[
                "apply",
                "--index",
                "--binary",
                "--whitespace=nowarn",
                "--",
                &file.path().to_string_lossy(),
            ],
        )?;
    }
    Ok(())
}

// Start private. Grant group access bottom-up, never through symlinks.
// Metadata must stay read-only even under a permissive controller umask.
fn publish(dir: &Path, writable: bool, setgid: u32) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let kind = entry.file_type()?;
        if kind.is_dir() {
            publish(&path, writable && entry.file_name() != ".git", setgid)?;
        } else if kind.is_file() {
            let owner = entry.metadata()?.mode() & 0o700;
            let group = if writable { 0o060 } else { 0o040 };
            fs::set_permissions(
                path,
                Permissions::from_mode(owner | group | ((owner & 0o100) >> 3)),
            )?;
        }
    }
    fs::set_permissions(
        dir,
        Permissions::from_mode(setgid | if writable { 0o770 } else { 0o750 }),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn collector_rejects_partial_oversized_and_review_output() {
        let root = tempfile::tempdir().unwrap();
        let launcher = CookLauncher {
            root: root.path().to_owned(),
            collector: root.path().join("collector"),
        };
        let run = Uuid::new_v4();
        let id = Uuid::new_v4();
        let session = Session::new(launcher.clone(), run, 1, Role::Implement, id).unwrap();
        let setgid = session.parents(true).unwrap();
        let git_dir = session.path.join(".git");
        fs::create_dir_all(&git_dir).unwrap();
        publish(&session.path, true, setgid).unwrap();
        let inherited = root.path().metadata().unwrap().mode() & 0o2000;
        for dir in git_dir.ancestors().take(5) {
            let access = if dir == session.path { 0o770 } else { 0o750 };
            assert_eq!(dir.metadata().unwrap().mode() & 0o7777, inherited | access);
        }
        for (script, expected) in [
            ("echo partial; exit 1", "order-up-cook-patch failed"),
            ("head -c 8388609 /dev/zero", "exceeds 8 MiB"),
        ] {
            fs::write(&launcher.collector, format!("#!/bin/sh\n{script}\n")).unwrap();
            fs::set_permissions(&launcher.collector, Permissions::from_mode(0o700)).unwrap();
            let err = session.collect(root.path()).await.unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }
        let review = Session::new(launcher, run, 1, Role::SecondReview, id).unwrap();
        assert!(review
            .collect(root.path())
            .await
            .unwrap_err()
            .to_string()
            .contains("Cannot collect"));
    }

    #[test]
    fn invalid_attempts_and_symlinked_parents_fail_closed() {
        let root = tempfile::tempdir().unwrap();
        let launcher = CookLauncher {
            root: root.path().to_owned(),
            collector: root.path().join("collector"),
        };
        let run = Uuid::new_v4();
        let id = Uuid::new_v4();
        for attempt in [0, 4] {
            assert!(Session::new(launcher.clone(), run, attempt, Role::Review, id).is_err());
        }
        let target = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(target.path(), root.path().join(run.to_string())).unwrap();
        let session = Session::new(launcher, run, 2, Role::Review, id).unwrap();
        assert!(session.parents(true).is_err());
        assert!(!target.path().join("2").exists());
    }

    #[tokio::test]
    async fn cleanup_paseo_resources_archives_agents_workspaces_and_projects_before_drop() {
        use async_trait::async_trait;
        use order_up_adapters::paseo::{
            AgentInspection, AgentLogs, FindSessionQuery, LaunchCoderRequest, LaunchReviewRequest,
            LaunchStructuredTurnRequest, ObserveReviewQuery, ObservedSession, ProviderFailure,
            ProviderInfo, ProviderModel, ReviewInventoryEntry, StructuredTurnResult,
        };
        use order_up_adapters::AdapterResult;
        use serde_json::{json, Value};
        use std::sync::Mutex;

        #[derive(Default)]
        struct CleanupMockPaseo {
            stopped: Mutex<Vec<Uuid>>,
            archived_agents: Mutex<Vec<Uuid>>,
            archived_workspaces: Mutex<Vec<String>>,
            deleted_projects: Mutex<Vec<String>>,
            seen_cwds: Mutex<Vec<PathBuf>>,
        }

        #[async_trait]
        impl Paseo for CleanupMockPaseo {
            async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
                Ok(vec![])
            }
            async fn provider_models(&self, _provider: &str) -> AdapterResult<Vec<ProviderModel>> {
                Ok(vec![])
            }
            async fn inspect_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
                Ok(AgentInspection {
                    id: agent_id.to_string(),
                    status: "idle".into(),
                    provider: "codex".into(),
                    model: "gpt-6.2-astra".into(),
                    cwd: String::new(),
                    archived: false,
                    pending_permissions: false,
                    last_usage: None,
                    created_at: None,
                    updated_at: None,
                    workspace_id: None,
                    background: false,
                    labels: std::collections::BTreeMap::new(),
                })
            }
            async fn wait_provider_failure(
                &self,
                _agent_id: Uuid,
            ) -> AdapterResult<Option<ProviderFailure>> {
                Ok(None)
            }
            async fn stop_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
                self.stopped.lock().unwrap().push(agent_id);
                Ok(())
            }
            async fn stop_run(&self, _run_id: Uuid) -> AdapterResult<Vec<String>> {
                Ok(vec![])
            }
            async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
                Ok(vec![])
            }
            async fn review_sessions(
                &self,
                _run_id: Uuid,
                _session: Uuid,
            ) -> AdapterResult<Vec<String>> {
                Ok(vec![])
            }
            async fn find_coder(
                &self,
                _query: &FindSessionQuery,
            ) -> AdapterResult<Option<ObservedSession>> {
                Ok(None)
            }
            async fn observe_review(
                &self,
                _query: &ObserveReviewQuery,
            ) -> AdapterResult<Option<ObservedSession>> {
                Ok(None)
            }
            async fn agent_logs(&self, _agent_id: Uuid, _tail: usize) -> AdapterResult<AgentLogs> {
                Ok(AgentLogs {
                    agent_id: None,
                    items: vec![],
                })
            }
            async fn launch_coder(&self, _req: &LaunchCoderRequest) -> AdapterResult<Uuid> {
                Ok(Uuid::new_v4())
            }
            async fn launch_structured_review(
                &self,
                _req: &LaunchReviewRequest,
            ) -> AdapterResult<Value> {
                Ok(json!({}))
            }
            async fn launch_structured_turn(
                &self,
                _req: &LaunchStructuredTurnRequest,
            ) -> AdapterResult<StructuredTurnResult> {
                Ok(StructuredTurnResult {
                    agent_id: None,
                    payload: json!({}),
                })
            }
            async fn archive_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
                self.archived_agents.lock().unwrap().push(agent_id);
                Ok(())
            }
            async fn workspaces_for_cwd(&self, cwd: &Path) -> AdapterResult<Vec<String>> {
                self.seen_cwds.lock().unwrap().push(cwd.to_path_buf());
                Ok(vec!["wks_review_1".into(), "wks_review_1".into()])
            }
            async fn archive_workspace(&self, workspace_id: &str) -> AdapterResult<()> {
                self.archived_workspaces
                    .lock()
                    .unwrap()
                    .push(workspace_id.to_owned());
                Ok(())
            }
            async fn projects_for_cwd(&self, cwd: &Path) -> AdapterResult<Vec<String>> {
                self.seen_cwds.lock().unwrap().push(cwd.to_path_buf());
                Ok(vec!["prj_review_1".into(), "prj_review_1".into()])
            }
            async fn delete_project(&self, project_id: &str) -> AdapterResult<()> {
                self.deleted_projects
                    .lock()
                    .unwrap()
                    .push(project_id.to_owned());
                Ok(())
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        let mock = CleanupMockPaseo::default();
        let agent = Uuid::new_v4();

        cleanup_paseo_resources(&mock, dir.path(), &[agent, agent], &["wks_bg_extra", "  "]).await;

        assert_eq!(*mock.stopped.lock().unwrap(), vec![agent]);
        assert_eq!(*mock.archived_agents.lock().unwrap(), vec![agent]);
        assert_eq!(
            *mock.archived_workspaces.lock().unwrap(),
            vec!["wks_bg_extra".to_string(), "wks_review_1".to_string()]
        );
        assert_eq!(
            *mock.deleted_projects.lock().unwrap(),
            vec!["prj_review_1".to_string()]
        );
        assert_eq!(
            *mock.seen_cwds.lock().unwrap(),
            vec![canonical.clone(), canonical]
        );
    }

    #[test]
    fn session_new_preserves_attempt_bounds_with_typed_error() {
        let dir = tempfile::tempdir().unwrap();
        let launcher = CookLauncher {
            root: dir.path().to_path_buf(),
            collector: dir.path().join("collector"),
        };
        let run = Uuid::new_v4();
        let sess = Uuid::new_v4();
        for valid in 1..=order_up_core::model::LOCAL_COOK_MAX_ATTEMPT {
            assert!(
                Session::new(launcher.clone(), run, valid, Role::Implement, sess).is_ok(),
                "attempt {valid} must be accepted"
            );
        }
        for invalid in [-1_i64, 0, 4, 5] {
            let err = Session::new(launcher.clone(), run, invalid, Role::Implement, sess)
                .err()
                .expect("out-of-bounds attempt must fail");
            assert_eq!(
                err.downcast_ref::<InvalidCookAttemptError>(),
                Some(&InvalidCookAttemptError { attempt: invalid })
            );
            assert_eq!(err.to_string(), format!("Invalid cook attempt {invalid}"));
        }
    }
}
