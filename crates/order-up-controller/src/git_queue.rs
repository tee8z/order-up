//! The Pass for plain Git refs. Every tick executes one durable intent per target.
//! A push is always a normal fast-forward of the signed, verified commit.
use std::{collections::HashSet, os::unix::fs::PermissionsExt, path::Path, time::Duration};

use anyhow::{bail, ensure, Context, Result};
use order_up_adapters::command::{CommandRunner, CommandSpec};
use order_up_core::config::{ProjectRegistry, RuntimeMode, TargetProfile};
use order_up_core::git_queue::{GitQueueEntry, GitQueueState as State};
use order_up_core::land_queue::scrub_secrets;
use order_up_db::OrderUpWriteDb;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::land_queue::{verify_git_candidate, LandQueueDeps, LandVerification, LandVerifyResult};

mod worker;
pub(crate) use worker::Candidate;

pub(crate) async fn paused(db: &OrderUpWriteDb, slot_helper: Option<&Path>) -> Result<bool> {
    Ok(db
        .setting_value("execution_hold")
        .await?
        .is_some_and(|v| v["enabled"].as_bool().unwrap_or(true))
        || crate::builder_watcher::is_builder_reserved(slot_helper).await)
}

fn git(repo: &Path, args: &[&str]) -> CommandSpec {
    CommandSpec::new(
        "git",
        [
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "push.followTags=false",
            "-c",
            "protocol.ext.allow=never",
        ]
        .into_iter()
        .chain(args.iter().copied())
        .map(str::to_owned)
        .collect(),
    )
    .with_cwd(repo.to_owned())
    .with_timeout(Duration::from_secs(180))
    .with_env("GIT_TERMINAL_PROMPT", "0")
    .with_env("GIT_NO_REPLACE_OBJECTS", "1")
}

async fn execute(runner: &dyn CommandRunner, spec: CommandSpec) -> Result<String> {
    let result = runner.run(spec).await?;
    ensure!(
        result.success(),
        "Git refused the operation: {}",
        scrub_secrets(&result.stderr_tail())
    );
    Ok(result.stdout_utf8()?.trim().to_owned())
}

fn is_sha(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

async fn branch_ref(runner: &dyn CommandRunner, repo: &Path, branch: &str) -> Result<String> {
    ensure!(
        !branch.starts_with(['-', '/']) && !branch.starts_with("refs/"),
        "Use a branch name"
    );
    let full = format!("refs/heads/{branch}");
    execute(runner, git(repo, &["check-ref-format", &full])).await?;
    Ok(full)
}

async fn tip(
    runner: &dyn CommandRunner,
    repo: &Path,
    remote: &str,
    reference: &str,
) -> Result<Option<String>> {
    let refs = execute(
        runner,
        git(repo, &["ls-remote", "--refs", "--", remote, reference]),
    )
    .await?;
    Ok(refs
        .lines()
        .filter_map(|l| l.split_once('\t'))
        .find(|(sha, r)| *r == reference && is_sha(sha))
        .map(|(sha, _)| sha.to_owned()))
}

/// Create a source branch only if absent. Replaying after a lost response is safe.
pub async fn publish_source(
    runner: &dyn CommandRunner,
    profile: &TargetProfile,
    repo: &Path,
    branch: &str,
    head: &str,
    runtime: RuntimeMode,
) -> Result<()> {
    ensure!(
        is_sha(head) && branch != profile.branch,
        "Invalid Git source"
    );
    let reference = branch_ref(runner, repo, branch).await?;
    let remote = profile.git_remote();
    if let Some(existing) = tip(runner, repo, &remote, &reference).await? {
        ensure!(
            existing == head,
            "Source branch already exists at a different head"
        );
        return Ok(());
    }
    if runtime == RuntimeMode::Remote {
        return worker::publish(runner, profile, repo, head, &reference).await;
    }
    execute(
        runner,
        git(
            repo,
            &[
                "push",
                &format!("--force-with-lease={reference}:"),
                "--",
                &remote,
                &format!("{head}:{reference}"),
            ],
        ),
    )
    .await?;
    Ok(())
}

async fn fetch_head(
    runner: &dyn CommandRunner,
    repo: &Path,
    remote: &str,
    reference: &str,
) -> Result<String> {
    execute(
        runner,
        git(
            repo,
            &[
                "fetch",
                "--no-tags",
                "--no-recurse-submodules",
                "--",
                remote,
                reference,
            ],
        ),
    )
    .await?;
    let head = execute(runner, git(repo, &["rev-parse", "FETCH_HEAD^{commit}"])).await?;
    ensure!(is_sha(&head), "Malformed Git commit");
    Ok(head)
}

pub(crate) async fn squash(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    repo: &Path,
    remote: &str,
    base: &str,
    head: &str,
) -> Result<String> {
    let runner = deps.runner.as_ref();
    let key = deps
        .config
        .signing_key
        .as_deref()
        .context("SSH commit signing key required")?;
    let result = runner
        .run(git(
            repo,
            &["merge-tree", "--write-tree", "--name-only", base, head],
        ))
        .await?;
    if result.status_code == Some(1) {
        let paths = result
            .stdout_utf8()?
            .lines()
            .skip(1)
            .take_while(|s| !s.is_empty())
            .take(20)
            .collect::<Vec<_>>()
            .join(", ");
        bail!("Resolve squash conflicts in {paths}");
    }
    ensure!(
        result.success(),
        "Cannot squash: {}",
        scrub_secrets(&result.stderr_tail())
    );
    let tree = result
        .stdout_utf8()?
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned();
    ensure!(is_sha(&tree), "Malformed squash tree");
    let author = execute(
        runner,
        git(repo, &["show", "-s", "--format=%an%x00%ae%x00%s", head]),
    )
    .await?;
    let mut fields = author.splitn(3, '\0');
    let name = fields.next().context("Missing author")?;
    let email = fields.next().context("Missing email")?;
    let title = fields.next().context("Missing subject")?;
    ensure!(!author.contains(['\r', '\n']), "Invalid source author");
    let mut message = format!("{title}\n\nCo-authored-by: {name} <{email}>\n");
    if profile.signoff {
        message.push_str("Signed-off-by: Order Up <order-up@localhost>\n");
    }
    let email_setting = runner
        .run(git(repo, &["config", "--get", "user.email"]))
        .await?;
    let configured = email_setting.stdout_utf8()?;
    let committer = if email_setting.success() && !configured.trim().is_empty() {
        configured.trim()
    } else {
        "order-up@localhost"
    };
    let remote_signing = deps.config.runtime == RuntimeMode::Remote;
    let signing_key = format!("user.signingKey={}", key.display());
    let args = if remote_signing {
        vec!["commit-tree", "--no-gpg-sign", &tree, "-p", base]
    } else {
        vec![
            "-c",
            "gpg.format=ssh",
            "-c",
            &signing_key,
            "commit-tree",
            "-S",
            &tree,
            "-p",
            base,
        ]
    };
    let spec = git(repo, &args)
        .with_env("GIT_AUTHOR_NAME", name)
        .with_env("GIT_AUTHOR_EMAIL", email)
        .with_env("GIT_COMMITTER_NAME", "Order Up")
        .with_env("GIT_COMMITTER_EMAIL", committer)
        .with_stdin(message.into_bytes());
    let object = execute(runner, spec)
        .await
        .context("Cannot create SSH signing candidate")?;
    ensure!(is_sha(&object), "Malformed commit");
    let candidate = if remote_signing {
        worker::sign(deps, profile, repo, remote, base, head, &object).await?
    } else {
        object
    };
    ensure!(is_sha(&candidate), "Malformed signed commit");
    worker::verify_signature(deps, repo, &candidate).await?;
    execute(
        runner,
        git(repo, &["checkout", "--detach", "--force", &candidate]),
    )
    .await?;
    Ok(candidate)
}

fn rebuild(entry: &mut GitQueueEntry, profile: &TargetProfile) -> State {
    if entry.rebuilds >= profile.merge.max_rebuilds {
        entry.message = Some("Target kept moving. Rebuild limit reached".into());
        return State::NeedsYou;
    }
    entry.rebuilds += 1;
    entry.base = None;
    entry.candidate = None;
    entry.receipt = None;
    entry.message = Some("Target moved. Rebuilding and re-verifying".into());
    State::Building
}

async fn verify(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &mut GitQueueEntry,
    repo: &Path,
    cancel: CancellationToken,
) -> Result<State> {
    let head = entry.candidate.as_deref().context("Missing candidate")?;
    let base = entry.base.as_deref().context("Missing base")?;
    ensure!(
        deps.git.rev_parse(repo, "HEAD").await? == head,
        "Candidate checkout changed"
    );
    if deps.config.runtime == RuntimeMode::Remote {
        Candidate {
            deps,
            profile,
            repo,
            remote: &profile.git_remote(),
            base,
            source: &entry.request.source_head,
            head,
        }
        .verify()
        .await?;
        entry.receipt =
            Some(json!({"head":head, "base":base, "passed":true, "worker":true}).to_string());
        return Ok(State::Landing);
    }
    let proof: Value = serde_json::from_str(&entry.request.review_receipt)?;
    let context = LandVerification {
        id: entry.id,
        target_id: &entry.request.target,
        pr_number: None,
        run_id: proof["run_id"].as_str(),
        batch: false,
    };
    match verify_git_candidate(deps, profile, context, repo, base, head, cancel).await? {
        LandVerifyResult::Passed {
            policy_hash,
            quick_stages,
            verif_stages,
            tree_sha,
            ..
        } => {
            entry.receipt = Some(
                json!({"head":head,"base":base,"passed":true,"tree":tree_sha,
                "policy":policy_hash,"quick":quick_stages,"verification":verif_stages})
                .to_string(),
            );
            Ok(State::Landing)
        }
        LandVerifyResult::Failed {
            stage,
            tail,
            log_path,
            ..
        } => {
            entry.message = Some(format!(
                "Verification failed at {stage}: {}",
                scrub_secrets(&tail)
            ));
            entry.receipt = Some(
                json!({"head":head,"base":base,"passed":false,"stage":stage,"log":log_path})
                    .to_string(),
            );
            Ok(State::Failed)
        }
        LandVerifyResult::Cancelled => Ok(State::Verifying),
    }
}

async fn landed(
    deps: &LandQueueDeps,
    repo: &Path,
    entry: &GitQueueEntry,
    target: &str,
) -> Result<bool> {
    let head = entry.candidate.as_deref().context("Missing candidate")?;
    if target == head {
        return Ok(true);
    }
    let descendant =
        Some(target) != entry.base.as_deref() && deps.git.is_ancestor(repo, head, target).await?;
    if descendant && deps.config.runtime == RuntimeMode::Remote {
        return Err(RefMismatch::Worker.into());
    }
    Ok(descendant)
}

async fn step(
    deps: &LandQueueDeps,
    entry: &mut GitQueueEntry,
    repo: &Path,
    cancel: CancellationToken,
) -> Result<State> {
    let registry = deps.config.load_registry();
    let req = &entry.request;
    let profile = registry
        .targets
        .get(&req.target)
        .context("Target no longer enrolled")?;
    ensure!(
        profile.uses_git_queue() && req.permits(profile) && is_sha(&req.source_head),
        "Review, approval or enrollment changed"
    );
    ensure!(
        deps.config.runtime == RuntimeMode::Remote || deps.verifier.supports_git_candidates(),
        "A bundle verifier is required for Git landing"
    );
    if entry.state == State::Queued {
        return Ok(State::Building);
    }
    let runner = deps.runner.as_ref();
    if entry.state == State::Building {
        std::fs::create_dir_all(repo)?;
        execute(runner, git(repo, &["init", "-q"])).await?;
    }
    let remote = profile.git_remote();
    let source = branch_ref(runner, repo, &req.source_ref).await?;
    let target = branch_ref(runner, repo, &req.target_ref).await?;
    let base = match fetch_head(runner, repo, &remote, &target).await {
        Ok(base) => base,
        Err(error) if entry.state == State::Landing && repo.is_dir() => {
            if matches!(tip(runner, repo, &remote, &target).await, Ok(None)) {
                return Err(RefMismatch::Deleted.into());
            }
            // A previous process may have pushed before losing its response.
            tracing::warn!(id = entry.id, %error, "Cannot reconcile Git landing yet");
            return Ok(State::Landing);
        }
        Err(error) => return Err(error),
    };
    if entry.state == State::Landing && landed(deps, repo, entry, &base).await? {
        return Ok(State::Merged);
    }
    if tip(runner, repo, &remote, &source).await?.as_deref() != Some(req.source_head.as_str()) {
        return Ok(State::Stale);
    }
    let proof: Value = serde_json::from_str(&req.review_receipt)?;
    let run = deps
        .db
        .read_handle()
        .run_by_id(proof["run_id"].as_str().context("Missing run")?)
        .await?
        .context("Reviewed run missing")?;
    ensure!(
        run.stage == "ready"
            && run.head.as_deref() == Some(&req.source_head)
            && run.cancel == 0
            && Some(run.attempt) == proof["attempt"].as_i64()
            && run.target_id == req.target
            && run.profile_hash == profile.digest(),
        "Reviewed run changed"
    );
    if entry.state == State::Building {
        let head = fetch_head(runner, repo, &remote, &source).await?;
        if head != req.source_head {
            return Ok(State::Stale);
        }
        entry.candidate = Some(squash(deps, profile, repo, &remote, &base, &head).await?);
        entry.base = Some(base);
        entry.message = None;
        return Ok(State::Verifying);
    }
    if entry.base.as_deref() != Some(&base) {
        return Ok(rebuild(entry, profile));
    }
    // An earlier target's verification or agent approval can outlast admission.
    // Keep the durable intent intact until this target can start its own work.
    if paused(&deps.db, deps.config.builder_slot_helper.as_deref()).await? {
        return Ok(entry.state);
    }
    ensure!(
        deps.config
            .load_registry()
            .targets
            .get(&req.target)
            .is_some_and(|current| req.permits(current)),
        "Git enrollment changed during fetch"
    );
    if entry.state == State::Verifying {
        return verify(deps, profile, entry, repo, cancel).await;
    }
    ensure!(entry.state == State::Landing, "Inactive Git queue entry");
    let candidate = entry.candidate.as_deref().context("Missing candidate")?;
    ensure!(
        is_sha(candidate) && deps.git.rev_parse(repo, "HEAD").await? == candidate,
        "Candidate checkout changed"
    );
    if cancel.is_cancelled() {
        return Ok(State::Landing);
    }
    let receipt: Value = serde_json::from_str(
        entry
            .receipt
            .as_deref()
            .context("Missing verification receipt")?,
    )?;
    ensure!(
        receipt["head"] == candidate && receipt["base"] == base && receipt["passed"] == true,
        "Verification receipt changed"
    );
    let verified = Candidate {
        deps,
        profile,
        repo,
        remote: &remote,
        base: &base,
        source: &req.source_head,
        head: candidate,
    };
    let pushed = verified.push_base(&target, &source).await;
    if let Err(err) = pushed {
        match err.downcast_ref::<RefMismatch>() {
            Some(RefMismatch::Source) => return Ok(State::Stale),
            Some(_) => return Err(err),
            None => {}
        }
        // A lost response can hide a successful push. Reconcile before any retry.
        let current = match fetch_head(runner, repo, &remote, &target).await {
            Ok(current) => current,
            Err(error) => {
                if matches!(tip(runner, repo, &remote, &target).await, Ok(None)) {
                    return Err(RefMismatch::Deleted.into());
                }
                tracing::warn!(id = entry.id, %error, "Push outcome unknown, will reconcile Git landing");
                return Ok(State::Landing);
            }
        };
        if landed(deps, repo, entry, &current).await? {
            return Ok(State::Merged);
        }
        if tip(runner, repo, &remote, &source).await?.as_deref() != Some(req.source_head.as_str()) {
            return Ok(State::Stale);
        }
        if current != base {
            return Ok(rebuild(entry, profile));
        }
        return Err(err);
    }
    Ok(State::Merged)
}

#[derive(Debug)]
pub(crate) enum RefMismatch {
    Worker,
    Source,
    Deleted,
}
impl std::fmt::Display for RefMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Worker => "Worker returned success but the remote ref does not equal the verified SHA. Check the target before retrying.",
            Self::Source => "Source changed after verification. Review the new head.",
            Self::Deleted => "Target was deleted. Refusing to recreate it.",
        })
    }
}
impl std::error::Error for RefMismatch {}

impl Candidate<'_> {
    async fn check(&self) -> Result<()> {
        ensure!(
            is_sha(self.head) && is_sha(self.base) && is_sha(self.source),
            "Invalid Git landing SHA"
        );
        let parent = execute(
            self.deps.runner.as_ref(),
            git(self.repo, &["show", "-s", "--format=%P", self.head]),
        )
        .await?;
        ensure!(
            parent == self.base,
            "Verified candidate must have exactly the verified base as parent"
        );
        worker::verify_signature(self.deps, self.repo, self.head).await
    }

    pub(crate) async fn push_head(&self, target: &str, source: &str) -> Result<()> {
        self.check().await?;
        let runner = self.deps.runner.as_ref();
        let source_ref = branch_ref(runner, self.repo, source).await?;
        let target_ref = branch_ref(runner, self.repo, target).await?;
        ensure!(
            source_ref != target_ref,
            "Refusing to lease the target branch"
        );
        if self.deps.config.runtime == RuntimeMode::Remote {
            self.push(&target_ref, &source_ref, "head").await?;
            if tip(runner, self.repo, self.remote, &source_ref)
                .await?
                .as_deref()
                != Some(self.head)
            {
                return Err(RefMismatch::Worker.into());
            }
        } else {
            self.deps
                .git
                .force_push_lease(self.repo, self.head, source, self.source)
                .await?;
        }
        Ok(())
    }

    fn transport(&self, args: &[&str]) -> CommandSpec {
        let mut spec = git(self.repo, args);
        if !self.profile.uses_git_queue() && self.deps.config.runtime == RuntimeMode::Local {
            // Match GitOps for local PR checkouts. Plain Git and hosted
            // installations never depend on the GitHub CLI.
            spec.args.splice(
                0..0,
                [
                    "-c".into(),
                    "credential.helper=!gh auth git-credential".into(),
                ],
            );
        }
        spec
    }

    async fn check_live_refs(&self, target: &str, source: &str) -> Result<()> {
        let spec = self.transport(&["ls-remote", "--refs", "--", self.remote, target, source]);
        let refs = execute(self.deps.runner.as_ref(), spec).await?;
        let find = |name: &str| {
            refs.lines()
                .filter_map(|l| l.split_once('\t'))
                .find_map(|(sha, reference)| (name == reference && is_sha(sha)).then_some(sha))
        };
        if find(source) != Some(self.source) {
            return Err(RefMismatch::Source.into());
        }
        let live = find(target).context(RefMismatch::Deleted)?;
        ensure!(live == self.base, "Verified target moved");
        Ok(())
    }

    async fn guarded_push(&self, target: &str, source: &str) -> Result<()> {
        // A plain push can recreate a deleted ref or fast-forward a rewound
        // one. Verify Git's advertised old ID before it sends the update.
        // Only this private, fixed hook runs. The repo's hooks stay disabled.
        let hooks = tempfile::tempdir_in(&self.deps.config.state)?;
        let hook = hooks.path().join("pre-push");
        std::fs::write(
            &hook,
            r#"#!/bin/sh
set -eu
if test "$#" = 1 && test "$1" = "order-up-probe"; then exit 0; fi
read -r local_ref candidate target old
test "$candidate" = "$ORDER_UP_HEAD"
test "$target" = "$ORDER_UP_TARGET"
test "$old" = "$ORDER_UP_BASE"
if read -r extra; then exit 1; fi
source_tip=$(git ls-remote --refs -- "$2" "$ORDER_UP_SOURCE")
test "$source_tip" = "$ORDER_UP_EXPECTED_SOURCE"
"#,
        )?;
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o700))?;
        // Git push silently skips a non-executable hook (e.g. a noexec
        // mount). Require Git itself to find and execute it first.
        let path = hooks.path().canonicalize()?;
        let config = format!(
            "core.hooksPath={}",
            path.to_str().context("Invalid hook path")?
        );
        execute(
            self.deps.runner.as_ref(),
            git(
                self.repo,
                &[
                    "-c",
                    &config,
                    "hook",
                    "run",
                    "pre-push",
                    "--",
                    "order-up-probe",
                ],
            ),
        )
        .await?;
        let spec = self
            .transport(&[
                "-c",
                &config,
                "push",
                "--",
                self.remote,
                &format!("{}:{target}", self.head),
            ])
            .with_env("ORDER_UP_HEAD", self.head)
            .with_env("ORDER_UP_TARGET", target)
            .with_env("ORDER_UP_BASE", self.base)
            .with_env("ORDER_UP_SOURCE", source)
            .with_env(
                "ORDER_UP_EXPECTED_SOURCE",
                format!("{}\t{source}", self.source),
            );
        self.check_live_refs(target, source).await?;
        execute(self.deps.runner.as_ref(), spec).await?;
        Ok(())
    }

    pub(crate) async fn push_base(&self, target: &str, source: &str) -> Result<()> {
        self.check().await?;
        let runner = self.deps.runner.as_ref();
        ensure!(
            target != source && target == format!("refs/heads/{}", self.profile.branch),
            "Invalid target ref"
        );
        if self.deps.config.runtime == RuntimeMode::Remote {
            self.push(target, source, "base").await?;
            if tip(runner, self.repo, self.remote, target)
                .await?
                .as_deref()
                != Some(self.head)
            {
                return Err(RefMismatch::Worker.into());
            }
        } else {
            self.guarded_push(target, source).await?;
        }
        Ok(())
    }
}

fn remove_scratch(repo: &Path) {
    if let Err(error) = std::fs::remove_dir_all(repo) {
        if error.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(%error, "Git queue scratch cleanup failed");
        }
    }
}

pub(crate) async fn revoke_disabled(
    deps: &LandQueueDeps,
    registry: &ProjectRegistry,
) -> Result<()> {
    for mut entry in deps.db.active_git_queue().await? {
        if registry
            .targets
            .get(&entry.request.target)
            .is_some_and(TargetProfile::uses_git_queue)
        {
            continue;
        }
        let from = entry.state;
        let id = entry.id;
        entry.state = State::NeedsYou;
        entry.message = Some("Git landing disabled. Check the target before re-enrolling.".into());
        if deps.db.advance_git(from, entry).await? {
            remove_scratch(&deps.config.state.join("git-queue").join(id.to_string()));
        }
    }
    Ok(())
}

pub async fn tick(deps: &LandQueueDeps, cancel: CancellationToken) -> Result<()> {
    let mut busy = HashSet::new();
    for mut entry in deps.db.active_git_queue().await? {
        if cancel.is_cancelled() {
            break;
        }
        let from = entry.state;
        if !busy.insert(entry.request.target.clone()) {
            continue;
        }
        let repo = deps
            .config
            .state
            .join("git-queue")
            .join(entry.id.to_string());
        let state = match step(deps, &mut entry, &repo, cancel.clone()).await {
            Ok(state) if state == from => continue,
            Ok(state) => state,
            Err(error) => {
                if cancel.is_cancelled() {
                    break;
                }
                entry.message = Some(
                    scrub_secrets(&format!("{error:#}"))
                        .chars()
                        .take(2048)
                        .collect(),
                );
                State::NeedsYou
            }
        };
        entry.state = state;
        if !deps.db.advance_git(from, entry).await? || !state.is_active() {
            remove_scratch(&repo);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
