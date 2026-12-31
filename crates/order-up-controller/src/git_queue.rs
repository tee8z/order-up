//! The Pass for plain Git refs. Every tick executes one durable intent per target.
//! A push is always a normal fast-forward of the signed, verified commit.
use std::{
    collections::{BTreeMap, VecDeque},
    os::unix::fs::PermissionsExt,
    path::Path,
    time::Duration,
};

use anyhow::{bail, ensure, Context, Result};
use order_up_adapters::command::{CommandRunner, CommandSpec};
use order_up_core::config::{ProjectRegistry, RuntimeMode, TargetProfile};
use order_up_core::git_queue::{
    bisect_batch, extract_reviewer_families, format_verified_by_trailer, git_coalesce_decision,
    plan_git_batch, AuthorizedLanding, BatchReceiptInfo, CoalesceDecision, GitQueueEntry,
    GitQueueState as State, GitVerificationReceipt,
};
use order_up_core::land_queue::{scrub_secrets, LandQueueEntry};
use order_up_db::OrderUpWriteDb;
use tokio_util::sync::CancellationToken;

use crate::land_queue::{verify_git_candidate, LandQueueDeps, LandVerification, LandVerifyResult};

mod worker;
pub(crate) use worker::Candidate;

pub(crate) async fn paused(db: &OrderUpWriteDb, slot_helper: Option<&Path>) -> Result<bool> {
    Ok(db
        .setting_typed(&order_up_core::settings::EXECUTION_HOLD)
        .await?
        .is_some_and(|hold| hold.enabled)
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

fn json_string_array(val: Option<&serde_json::Value>) -> Vec<String> {
    val.and_then(serde_json::Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(serde_json::Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) struct VerifiedByQuery<'a> {
    pub run_id: Option<&'a str>,
    pub attempt: Option<i64>,
    pub head: &'a str,
    pub repository: &'a str,
    pub pr_number: Option<u64>,
    pub review_detail: Option<&'a serde_json::Value>,
    pub fallback: &'a str,
}

async fn collect_verified_by_evidence(
    db: &OrderUpWriteDb,
    q: &VerifiedByQuery<'_>,
) -> (Vec<String>, Vec<String>) {
    let mut quick_stages: Vec<String> = Vec::new();
    let mut full_stages: Vec<String> = Vec::new();
    let mut reviewer_families: Vec<String> = Vec::new();

    if let Some(detail) = q.review_detail {
        reviewer_families.extend(extract_reviewer_families(detail));
    }

    if let Some(run_id) = q.run_id {
        let resolved_attempt = match q.attempt {
            Some(a) => Some(a),
            None => db
                .read_handle()
                .run_by_id(run_id)
                .await
                .ok()
                .flatten()
                .map(|r| r.attempt),
        };
        if let Some(att) = resolved_attempt {
            if let Ok(records) = db.pr_evidence_records(run_id, att, q.head).await {
                let quick_passed = records
                    .rounds
                    .iter()
                    .rev()
                    .find(|r| r.kind == "quick")
                    .is_some_and(|r| r.outcome.as_deref() == Some("pass"));
                let full_passed = records
                    .rounds
                    .iter()
                    .rev()
                    .find(|r| r.kind == "full")
                    .is_some_and(|r| r.outcome.as_deref() == Some("pass"));

                if let Some(vi) = records
                    .verifier_inputs
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                {
                    let is_remote_ci = vi.get("runtime").and_then(serde_json::Value::as_str)
                        == Some("remote")
                        && vi.get("remote_verifier") != Some(&serde_json::json!("sandbox"));
                    if is_remote_ci {
                        if full_passed {
                            full_stages.push("remote-ci".to_owned());
                        }
                    } else {
                        if quick_passed {
                            quick_stages.extend(json_string_array(vi.get("quick_stages")));
                        }
                        if full_passed {
                            full_stages.extend(json_string_array(vi.get("stages")));
                        }
                    }
                }
                // Check quick round independently of full stages, requiring outcome == "pass".
                if quick_stages.is_empty() {
                    if let Some(qr) = records
                        .rounds
                        .iter()
                        .rev()
                        .find(|r| r.kind == "quick" && r.outcome.as_deref() == Some("pass"))
                    {
                        if let Some(order_up_core::rounds::RoundDetail::Quick(detail)) =
                            qr.detail.as_deref().and_then(|raw| {
                                order_up_core::rounds::RoundDetail::parse_for_kind("quick", raw)
                                    .ok()
                            })
                        {
                            quick_stages.extend(detail.stages);
                        }
                    }
                }
                if reviewer_families.is_empty() {
                    if let Some(rev) = records
                        .rounds
                        .iter()
                        .rev()
                        .find(|r| r.kind == "review" && r.outcome.as_deref() == Some("pass"))
                    {
                        if let Some(val) = rev
                            .detail
                            .as_deref()
                            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                        {
                            reviewer_families.extend(extract_reviewer_families(&val));
                        }
                        if reviewer_families.is_empty() {
                            if let Some(prov) = rev.reviewer_provider.as_deref() {
                                let fam =
                                    order_up_core::autonomy::infer_model_family(prov, "", None);
                                if fam != "unknown" {
                                    reviewer_families.push(fam);
                                } else {
                                    reviewer_families.push(prov.to_owned());
                                }
                            }
                        }
                    }
                }
            }
            if reviewer_families.is_empty() {
                if let Ok(Some(raw)) = db.passing_review_detail(run_id, att, q.head).await {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) {
                        reviewer_families.extend(extract_reviewer_families(&val));
                    }
                }
            }
        }
    }

    // Only consult verification_receipts when full_stages are still empty, and strictly
    // require an exact `commit_sha == q.head` match so we never borrow another commit's proof.
    if full_stages.is_empty() {
        if let Ok(receipts) = db
            .read_handle()
            .list_verification_receipts(Some(q.repository), None, q.pr_number, 10)
            .await
        {
            if let Some(receipt) = receipts
                .iter()
                .find(|r| r.commit_sha == q.head && !r.passed_stages.is_empty())
            {
                full_stages.extend(receipt.passed_stages.iter().cloned());
            }
        }
    }

    let mut stages = quick_stages;
    stages.extend(full_stages);
    (stages, reviewer_families)
}

/// Collect a bounded, secret-free `Verified-by:` trailer from persisted run evidence,
/// verification receipts, and independent review details. Best-effort: never blocks landing.
pub(crate) async fn verified_by_trailer_for_run(
    db: &OrderUpWriteDb,
    q: VerifiedByQuery<'_>,
) -> String {
    let (stages, reviewer_families) = collect_verified_by_evidence(db, &q).await;
    format_verified_by_trailer(&stages, &reviewer_families, q.fallback)
}

pub(crate) async fn verified_by_trailer_for_land_entry(
    db: &OrderUpWriteDb,
    entry: &LandQueueEntry,
    head: &str,
) -> String {
    let fallback = if entry.run_id.is_some() {
        "verification"
    } else {
        "land-queue"
    };
    let lookup_head = if entry.run_id.is_some() {
        entry.queued_head.as_str()
    } else {
        head
    };
    let (mut stages, mut reviewer_families) = collect_verified_by_evidence(
        db,
        &VerifiedByQuery {
            run_id: entry.run_id.as_deref(),
            attempt: None,
            head: lookup_head,
            repository: &entry.repository,
            pr_number: Some(entry.pr_number),
            review_detail: None,
            fallback,
        },
    )
    .await;
    // Also check exact-head receipts on the rebased/landed head when the queued head
    // had no recorded stage list (even if reviewer_families was already found).
    if lookup_head != head && stages.is_empty() {
        let (rebased_stages, rebased_reviewers) = collect_verified_by_evidence(
            db,
            &VerifiedByQuery {
                run_id: entry.run_id.as_deref(),
                attempt: None,
                head,
                repository: &entry.repository,
                pr_number: Some(entry.pr_number),
                review_detail: None,
                fallback,
            },
        )
        .await;
        stages = rebased_stages;
        if reviewer_families.is_empty() {
            reviewer_families = rebased_reviewers;
        }
    }
    format_verified_by_trailer(&stages, &reviewer_families, fallback)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn squash(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    repo: &Path,
    remote: &str,
    base: &str,
    head: &str,
    verified_by: Option<&str>,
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
    if let Some(trailer) = verified_by.map(str::trim).filter(|t| !t.is_empty()) {
        ensure!(
            !trailer.contains(['\r', '\n']) && trailer.starts_with("Verified-by: "),
            "Invalid Verified-by trailer"
        );
        message.push_str(trailer);
        message.push('\n');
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
    if deps.config.runtime == RuntimeMode::Remote && !deps.config.sandbox_verification() {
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
        entry.set_receipt(&GitVerificationReceipt::worker_passed(head, base))?;
        return Ok(State::Landing);
    }
    let proof = entry.request.parse_review_receipt()?;
    let context = LandVerification {
        id: entry.id,
        target_id: &entry.request.target,
        pr_number: None,
        run_id: Some(proof.run_id.as_str()),
        batch: false,
        task_kind: None,
    };
    match verify_git_candidate(deps, profile, context, repo, base, head, cancel).await? {
        LandVerifyResult::Passed {
            policy_hash,
            quick_stages,
            verif_stages,
            tree_sha,
            ..
        } => {
            entry.set_receipt(&GitVerificationReceipt::verified_passed(
                head,
                base,
                tree_sha,
                policy_hash,
                quick_stages,
                verif_stages,
                None,
            ))?;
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
            entry.set_receipt(&GitVerificationReceipt::failed(head, base, stage, log_path))?;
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
    let proof = req.parse_review_receipt()?;
    let run = deps
        .db
        .read_handle()
        .run_by_id(&proof.run_id)
        .await?
        .context("Reviewed run missing")?;
    ensure!(
        run.stage == "ready"
            && run.head.as_deref() == Some(&req.source_head)
            && run.cancel == 0
            && run.attempt == proof.attempt_i64()?
            && run.target_id == req.target
            && run.profile_hash == profile.digest(),
        "Reviewed run changed"
    );
    if entry.state == State::Building {
        let head = fetch_head(runner, repo, &remote, &source).await?;
        if head != req.source_head {
            return Ok(State::Stale);
        }
        let verified_by = verified_by_trailer_for_run(
            &deps.db,
            VerifiedByQuery {
                run_id: Some(&proof.run_id),
                attempt: proof.attempt_i64().ok(),
                head: &head,
                repository: &profile.repository,
                pr_number: None,
                review_detail: proof.detail.as_ref(),
                fallback: "verification",
            },
        )
        .await;
        entry.candidate = Some(
            squash(
                deps,
                profile,
                repo,
                &remote,
                &base,
                &head,
                Some(&verified_by),
            )
            .await?,
        );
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
    let authorized = AuthorizedLanding::authorize(entry, profile)?;
    if cancel.is_cancelled() {
        return Ok(State::Landing);
    }
    let landing = authorized.verify_receipt(&base)?;
    ensure!(
        is_sha(landing.candidate())
            && deps.git.rev_parse(repo, "HEAD").await? == landing.candidate(),
        "Candidate checkout changed"
    );
    let verified = Candidate {
        deps,
        profile,
        repo,
        remote: &remote,
        base: landing.base(),
        source: landing.source_head(),
        head: landing.candidate(),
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

/// The parent and signature were checked before final PR authorization.
/// Actual source and target leases are still enforced at push time.
pub(crate) struct PreparedBasePush<'a>(Candidate<'a>);

impl<'a> Candidate<'a> {
    pub(crate) async fn prepare_base_push(self) -> Result<PreparedBasePush<'a>> {
        self.check().await?;
        Ok(PreparedBasePush(self))
    }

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

    async fn push_base(self, target: &str, source: &str) -> Result<()> {
        self.prepare_base_push()
            .await?
            .push_base(target, source)
            .await
    }
}

impl PreparedBasePush<'_> {
    pub(crate) async fn push_base(self, target: &str, source: &str) -> Result<()> {
        let candidate = self.0;
        let runner = candidate.deps.runner.as_ref();
        ensure!(
            target != source && target == format!("refs/heads/{}", candidate.profile.branch),
            "Invalid target ref"
        );
        if candidate.deps.config.runtime == RuntimeMode::Remote {
            candidate.push(target, source, "base").await?;
            if tip(runner, candidate.repo, candidate.remote, target)
                .await?
                .as_deref()
                != Some(candidate.head)
            {
                return Err(RefMismatch::Worker.into());
            }
        } else {
            candidate.guarded_push(target, source).await?;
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

async fn advance_git_path(
    db: &OrderUpWriteDb,
    entry: &mut GitQueueEntry,
    steps: &[State],
) -> Result<bool> {
    for &next in steps {
        let from = entry.state;
        entry.state = next;
        if !db.advance_git(from, entry.clone()).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
async fn guarded_push_batch(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    repo: &Path,
    remote: &str,
    target_ref: &str,
    base0: &str,
    tip_sha: &str,
    sources: &[(String, String)],
) -> Result<()> {
    ensure!(is_sha(base0) && is_sha(tip_sha), "Invalid Git batch SHA");
    let runner = deps.runner.as_ref();
    worker::verify_signature(deps, repo, tip_sha).await?;
    ensure!(
        deps.git.is_ancestor(repo, base0, tip_sha).await?,
        "Batch tip is not a fast-forward descendant of verified base"
    );
    ensure!(
        target_ref == format!("refs/heads/{}", profile.branch),
        "Invalid target ref"
    );
    // Check live target and every batched source ref before pushing.
    let mut ls_args: Vec<&str> = vec!["ls-remote", "--refs", "--", remote, target_ref];
    for (src_ref, _) in sources {
        ls_args.push(src_ref.as_str());
    }
    let refs = execute(runner, git(repo, &ls_args)).await?;
    let find = |name: &str| {
        refs.lines()
            .filter_map(|l| l.split_once('\t'))
            .find_map(|(sha, reference)| (name == reference && is_sha(sha)).then_some(sha))
    };
    for (src_ref, expected_head) in sources {
        if find(src_ref) != Some(expected_head.as_str()) {
            return Err(RefMismatch::Source.into());
        }
    }
    let live = find(target_ref).context(RefMismatch::Deleted)?;
    ensure!(live == base0, "Verified target moved");

    let hooks = tempfile::tempdir_in(&deps.config.state)?;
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
"#,
    )?;
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o700))?;
    let path = hooks.path().canonicalize()?;
    let config = format!(
        "core.hooksPath={}",
        path.to_str().context("Invalid hook path")?
    );
    execute(
        runner,
        git(
            repo,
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
    let spec = git(
        repo,
        &[
            "-c",
            &config,
            "push",
            "--",
            remote,
            &format!("{tip_sha}:{target_ref}"),
        ],
    )
    .with_env("ORDER_UP_HEAD", tip_sha)
    .with_env("ORDER_UP_TARGET", target_ref)
    .with_env("ORDER_UP_BASE", base0);
    execute(runner, spec).await?;
    Ok(())
}

async fn validate_git_entry_ready(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &GitQueueEntry,
) -> Result<()> {
    let req = &entry.request;
    ensure!(
        profile.uses_git_queue() && req.permits(profile) && is_sha(&req.source_head),
        "Review, approval or enrollment changed"
    );
    let proof = req.parse_review_receipt()?;
    let run = deps
        .db
        .read_handle()
        .run_by_id(&proof.run_id)
        .await?
        .context("Reviewed run missing")?;
    ensure!(
        run.stage == "ready"
            && run.head.as_deref() == Some(&req.source_head)
            && run.cancel == 0
            && run.attempt == proof.attempt_i64()?
            && run.target_id == req.target
            && run.profile_hash == profile.digest(),
        "Reviewed run changed"
    );
    Ok(())
}

/// Multi-branch signed fast-forward batching with binary bisection (`bisect_batch`) on failure.
async fn run_git_batch(
    deps: &LandQueueDeps,
    initial_batch: Vec<GitQueueEntry>,
    cancel: CancellationToken,
) -> Result<()> {
    Box::pin(run_git_batch_inner(deps, initial_batch, cancel)).await
}

async fn run_git_batch_inner(
    deps: &LandQueueDeps,
    initial_batch: Vec<GitQueueEntry>,
    cancel: CancellationToken,
) -> Result<()> {
    if initial_batch.is_empty() {
        return Ok(());
    }
    let target_name = initial_batch[0].request.target.clone();
    let registry = deps.config.load_registry();
    let Some(profile) = registry.targets.get(&target_name) else {
        for mut entry in initial_batch {
            entry.message = Some("Target no longer enrolled".into());
            let _ = advance_git_path(&deps.db, &mut entry, &[State::NeedsYou]).await?;
        }
        return Ok(());
    };
    if !(deps.config.runtime == RuntimeMode::Remote || deps.verifier.supports_git_candidates()) {
        for mut entry in initial_batch {
            entry.message = Some("A bundle verifier is required for Git landing".into());
            let _ = advance_git_path(&deps.db, &mut entry, &[State::NeedsYou]).await?;
        }
        return Ok(());
    }
    if paused(&deps.db, deps.config.builder_slot_helper.as_deref()).await? {
        return Ok(());
    }

    // Remote worker push currently checks one source ref at a time; fall back to
    // single-entry step() instead of bypassing multi-entry source-ref checks.
    if deps.config.runtime == RuntimeMode::Remote && profile.merge.worker.is_some() {
        for entry in initial_batch {
            if cancel.is_cancelled() {
                break;
            }
            advance_single_entry(deps, entry, cancel.clone()).await?;
        }
        return Ok(());
    }
    // Validate every queued entry before batching; isolate invalid ones immediately.
    let mut valid_batch = Vec::with_capacity(initial_batch.len());
    for mut entry in initial_batch {
        if let Err(err) = validate_git_entry_ready(deps, profile, &entry).await {
            entry.message = Some(
                scrub_secrets(&format!("{err:#}"))
                    .chars()
                    .take(2048)
                    .collect(),
            );
            let _ = advance_git_path(&deps.db, &mut entry, &[State::NeedsYou]).await?;
        } else {
            valid_batch.push(entry);
        }
    }
    if valid_batch.is_empty() {
        return Ok(());
    }

    let runner = deps.runner.as_ref();
    let remote = profile.git_remote();
    let mut work: VecDeque<Vec<GitQueueEntry>> = VecDeque::from([valid_batch]);
    let mut batch_seq = 0usize;

    while let Some(slice) = work.pop_front() {
        if cancel.is_cancelled() || slice.is_empty() {
            break;
        }
        if paused(&deps.db, deps.config.builder_slot_helper.as_deref()).await? {
            break;
        }
        batch_seq += 1;
        let repo = deps
            .config
            .state
            .join("git-queue")
            .join(format!("batch-{}-{batch_seq}", slice[0].id));
        remove_scratch(&repo);
        std::fs::create_dir_all(&repo)?;
        execute(runner, git(&repo, &["init", "-q"])).await?;

        let target_ref = branch_ref(runner, &repo, &slice[0].request.target_ref).await?;
        let base0 = match fetch_head(runner, &repo, &remote, &target_ref).await {
            Ok(b) => b,
            Err(err) => {
                remove_scratch(&repo);
                return Err(err);
            }
        };

        // Check source ref freshness; evict stale entries without poisoning the rest of the batch.
        let mut fresh_slice = Vec::with_capacity(slice.len());
        let mut evicted_any = false;
        for mut entry in slice {
            let src_ref = branch_ref(runner, &repo, &entry.request.source_ref).await?;
            if tip(runner, &repo, &remote, &src_ref).await?.as_deref()
                != Some(entry.request.source_head.as_str())
            {
                let _ = advance_git_path(&deps.db, &mut entry, &[State::Stale]).await?;
                evicted_any = true;
            } else {
                fresh_slice.push((entry, src_ref));
            }
        }
        if evicted_any {
            remove_scratch(&repo);
            if !fresh_slice.is_empty() {
                work.push_front(fresh_slice.into_iter().map(|(e, _)| e).collect());
            }
            continue;
        }

        // Build a linear chain of SSH-signed squash commits: base0 -> c1 -> c2 -> ... -> ck.
        let mut cur_base = base0.clone();
        let mut chain: Vec<(GitQueueEntry, String, String, String)> = Vec::new();
        let mut first_entry_failed = false;
        let mut rest_after_first: Vec<GitQueueEntry> = Vec::new();
        for (idx, (mut entry, src_ref)) in fresh_slice.into_iter().enumerate() {
            if first_entry_failed {
                rest_after_first.push(entry);
                continue;
            }
            let head = fetch_head(runner, &repo, &remote, &src_ref).await?;
            if head != entry.request.source_head {
                let _ = advance_git_path(&deps.db, &mut entry, &[State::Stale]).await?;
                continue;
            }
            let verified_by = match entry.request.parse_review_receipt() {
                Ok(proof) => {
                    verified_by_trailer_for_run(
                        &deps.db,
                        VerifiedByQuery {
                            run_id: Some(&proof.run_id),
                            attempt: proof.attempt_i64().ok(),
                            head: &head,
                            repository: &profile.repository,
                            pr_number: None,
                            review_detail: proof.detail.as_ref(),
                            fallback: "verification",
                        },
                    )
                    .await
                }
                Err(_) => format_verified_by_trailer(&[], &[], "verification"),
            };
            match squash(
                deps,
                profile,
                &repo,
                &remote,
                &cur_base,
                &head,
                Some(&verified_by),
            )
            .await
            {
                Ok(candidate) => {
                    let parent_base = cur_base.clone();
                    cur_base = candidate.clone();
                    chain.push((entry, src_ref, parent_base, candidate));
                }
                Err(err) => {
                    if idx == 0 {
                        entry.message = Some(
                            scrub_secrets(&format!("{err:#}"))
                                .chars()
                                .take(2048)
                                .collect(),
                        );
                        let _ = advance_git_path(&deps.db, &mut entry, &[State::NeedsYou]).await?;
                        first_entry_failed = true;
                    } else {
                        // Entry conflicts with an earlier entry in the chain; verify the clean prefix first.
                        break;
                    }
                }
            }
        }
        if first_entry_failed {
            remove_scratch(&repo);
            if !rest_after_first.is_empty() {
                work.push_front(rest_after_first);
            }
            continue;
        }
        if chain.is_empty() {
            remove_scratch(&repo);
            continue;
        }

        let tip_sha = cur_base.clone();
        let is_batch = chain.len() > 1;
        let proof = chain[0].0.request.parse_review_receipt()?;
        let context = LandVerification {
            id: chain[0].0.id,
            target_id: &target_name,
            pr_number: None,
            run_id: Some(proof.run_id.as_str()),
            batch: is_batch,
            task_kind: None,
        };
        let verify_res =
            if deps.config.runtime == RuntimeMode::Remote && !deps.config.sandbox_verification() {
                match (Candidate {
                    deps,
                    profile,
                    repo: &repo,
                    remote: &remote,
                    base: &base0,
                    source: &chain[0].0.request.source_head,
                    head: &tip_sha,
                })
                .verify()
                .await
                {
                    Ok(()) => LandVerifyResult::Passed {
                        policy_hash: String::new(),
                        quick_stages: Vec::new(),
                        verif_stages: Vec::new(),
                        tree_sha: String::new(),
                        changed_paths: Vec::new(),
                        scope_json: String::new(),
                    },
                    Err(err) => LandVerifyResult::Failed {
                        stage: "worker".into(),
                        tail: format!("{err:#}"),
                        log_path: None,
                        retry_command: None,
                        stage_scope: None,
                        flaky_retries: 0,
                    },
                }
            } else {
                verify_git_candidate(
                    deps,
                    profile,
                    context,
                    &repo,
                    &base0,
                    &tip_sha,
                    cancel.clone(),
                )
                .await?
            };

        match verify_res {
            LandVerifyResult::Passed {
                policy_hash,
                quick_stages,
                verif_stages,
                tree_sha,
                ..
            } => {
                // Re-check enrollment before pushing.
                let still_permitted = deps
                    .config
                    .load_registry()
                    .targets
                    .get(&target_name)
                    .is_some_and(|current| {
                        chain.iter().all(|(e, _, _, _)| e.request.permits(current))
                    });
                if !still_permitted {
                    for (mut entry, _, _, _) in chain {
                        entry.message =
                            Some("Git enrollment changed during batch verification".into());
                        let _ = advance_git_path(&deps.db, &mut entry, &[State::NeedsYou]).await?;
                    }
                    remove_scratch(&repo);
                    break;
                }
                // Persist durable Landing intent (candidate + base + receipt) before
                // pushing so a crash or lost push response reconciles against tip_sha
                // instead of re-squashing already-landed commits.
                let mut landing_chain = Vec::with_capacity(chain.len());
                for (mut entry, src_ref, entry_base, entry_cand) in chain {
                    entry.base = Some(entry_base.clone());
                    entry.candidate = Some(entry_cand.clone());
                    entry.message = None;
                    entry.set_receipt(&GitVerificationReceipt::verified_passed(
                        &entry_cand,
                        &entry_base,
                        &tree_sha,
                        &policy_hash,
                        quick_stages.clone(),
                        verif_stages.clone(),
                        Some(BatchReceiptInfo {
                            tip: tip_sha.clone(),
                            is_batch,
                        }),
                    ))?;
                    let _ = advance_git_path(
                        &deps.db,
                        &mut entry,
                        &[State::Building, State::Verifying, State::Landing],
                    )
                    .await?;
                    landing_chain.push((entry, src_ref, entry_base, entry_cand));
                }
                let sources: Vec<(String, String)> = landing_chain
                    .iter()
                    .map(|(e, src_ref, _, _)| (src_ref.clone(), e.request.source_head.clone()))
                    .collect();
                let push_res = guarded_push_batch(
                    deps,
                    profile,
                    &repo,
                    &remote,
                    &target_ref,
                    &base0,
                    &tip_sha,
                    &sources,
                )
                .await;
                match push_res {
                    Ok(()) => {
                        for (mut entry, _, _, _) in landing_chain {
                            let _ =
                                advance_git_path(&deps.db, &mut entry, &[State::Merged]).await?;
                        }
                    }
                    Err(err) => {
                        match err.downcast_ref::<RefMismatch>() {
                            Some(RefMismatch::Source) => {
                                // Leave in Landing so next tick reconciles against target tip
                                // and evicts only the stale source ref if unlanded.
                            }
                            _ => {
                                tracing::warn!(target = %target_name, %err, "Git batch push did not land; will reconcile on next tick");
                            }
                        }
                    }
                }
                remove_scratch(&repo);
            }
            LandVerifyResult::Failed {
                stage,
                tail,
                log_path,
                ..
            } => {
                remove_scratch(&repo);
                if chain.len() == 1 {
                    let (mut culprit, _, entry_base, entry_cand) = chain.remove(0);
                    culprit.base = Some(entry_base.clone());
                    culprit.candidate = Some(entry_cand.clone());
                    culprit.message = Some(format!(
                        "Verification failed at {stage}: {}",
                        scrub_secrets(&tail)
                    ));
                    culprit.receipt = None;
                    culprit.set_receipt(&GitVerificationReceipt::failed(
                        &entry_cand,
                        &entry_base,
                        stage,
                        log_path,
                    ))?;
                    let _ = advance_git_path(
                        &deps.db,
                        &mut culprit,
                        &[State::Building, State::Verifying, State::Failed],
                    )
                    .await?;
                } else {
                    let entries: Vec<GitQueueEntry> =
                        chain.into_iter().map(|(e, _, _, _)| e).collect();
                    if let Some((left, right)) = bisect_batch(&entries) {
                        work.push_front(right);
                        work.push_front(left);
                    }
                }
            }
            LandVerifyResult::Cancelled => {
                remove_scratch(&repo);
                break;
            }
        }
    }

    Ok(())
}

async fn advance_single_entry(
    deps: &LandQueueDeps,
    mut entry: GitQueueEntry,
    cancel: CancellationToken,
) -> Result<()> {
    let from = entry.state;
    let repo = deps
        .config
        .state
        .join("git-queue")
        .join(entry.id.to_string());
    let state = match step(deps, &mut entry, &repo, cancel.clone()).await {
        Ok(state) if state == from => return Ok(()),
        Ok(state) => state,
        Err(error) => {
            if cancel.is_cancelled() {
                return Ok(());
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
    Ok(())
}

pub async fn tick(deps: &LandQueueDeps, cancel: CancellationToken) -> Result<()> {
    let active = deps.db.active_git_queue().await?;
    let mut by_target: BTreeMap<String, Vec<GitQueueEntry>> = BTreeMap::new();
    let mut target_order: Vec<String> = Vec::new();
    for entry in active {
        let target = entry.request.target.clone();
        if !by_target.contains_key(&target) {
            target_order.push(target.clone());
        }
        by_target.entry(target).or_default().push(entry);
    }

    let registry = deps.config.load_registry();
    for target in target_order {
        if cancel.is_cancelled() {
            break;
        }
        let Some(mut group) = by_target.remove(&target) else {
            continue;
        };
        if group.is_empty() {
            continue;
        }
        let remote_worker_single_entry = deps.config.runtime == RuntimeMode::Remote
            && registry
                .targets
                .get(&target)
                .is_some_and(|profile| profile.merge.worker.is_some());
        if !remote_worker_single_entry
            && deps.config.land_batch_size > 1
            && group.iter().all(|e| e.state == State::Queued)
        {
            if matches!(
                git_coalesce_decision(
                    &group,
                    deps.config.land_batch_size,
                    deps.config.land_coalesce_secs,
                    deps.db.now(),
                ),
                CoalesceDecision::Wait { .. }
            ) {
                continue;
            }
            let batch_indices = plan_git_batch(&group, deps.config.land_batch_size);
            if batch_indices.len() >= 2 {
                let batch: Vec<GitQueueEntry> = batch_indices
                    .into_iter()
                    .map(|idx| group[idx].clone())
                    .collect();
                run_git_batch(deps, batch, cancel.clone()).await?;
                continue;
            }
        }

        let entry = group.remove(0);
        advance_single_entry(deps, entry, cancel.clone()).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
