//! Enrollment for The Pass. Callers identify a ready run and its exact head.
//! Session identities, decisions, refs and remotes always come from controller data.

use super::auto_bounds::{
    evaluate_auto_merge_bounds_live, record_human_merge_routing, routed_setting_key,
    AutoMergeDecision,
};
use super::{req_str, Controller};
use crate::{config::ControllerConfig, git_queue, pipeline::PipelineContext};
use anyhow::{bail, ensure, Context, Result};
use order_up_adapters::git::GitOps;
use order_up_adapters::github::{parse_pr_url, GitHub, LandingPrInfo, PullRequestState};
use order_up_adapters::paseo::{evaluate_verdict, LaunchReviewRequest};
use order_up_core::{
    actor::{permits, Actor},
    config::TargetProfile,
    git_queue::{GitEnqueue, MergeMode},
    land_queue::LandQueueEntry,
    lessons::{run_task_kind, BOOTSTRAP_VERIFICATION_TASK},
    model::RunRow,
};
use order_up_db::{EnqueueLandOutcome, EnqueueLandRequest, OrderUpWriteDb};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::PathBuf};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Deserialize)]
struct Approvers {
    approvers: BTreeMap<String, Approver>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Approver {
    provider: String,
    model: String,
    prompt: String,
    schema: PathBuf,
}

fn operator(owner: &str) -> Option<String> {
    let actor = format!("person:{}", owner.strip_prefix("person:").unwrap_or(owner));
    if !matches!(Actor::parse(&actor), Ok(Actor::Person(_))) {
        return None;
    }
    Some(actor)
}

fn person(owner: &str, profile: &TargetProfile) -> Option<String> {
    let actor = operator(owner)?;
    profile
        .merge
        .approvers
        .iter()
        .any(|a| a == &actor && permits(a, &actor))
        .then_some(actor)
}

fn valid_review(detail: &Value, coder: &str, allow_carried: bool) -> Result<()> {
    if detail.get("carried_review_from_head").is_some() {
        ensure!(
            allow_carried,
            "A fresh review session is required for this head"
        );
        let prior_raw = detail
            .get("prior_review_detail")
            .and_then(Value::as_str)
            .context("Carried review is missing prior_review_detail")?;
        let prior: Value = serde_json::from_str(prior_raw)?;
        return valid_review(&prior, coder, false);
    }
    let session = Uuid::parse_str(req_str(detail, "review_session")?)?;
    ensure!(
        detail["role"] == "review"
            && detail["coder_session"] == coder
            && Uuid::parse_str(coder)? != session
            && !session.is_nil(),
        "A fresh review session is required for this head"
    );
    ensure!(
        evaluate_verdict(&detail["verdict"], &[])?.1 == "pass",
        "Review did not pass"
    );
    Ok(())
}

fn approval_key(run: &RunRow, head: &str) -> String {
    format!("git-approval:{}:{}:{head}", run.id, run.attempt)
}

fn eligible(run: &RunRow, profile: &TargetProfile) -> bool {
    !run.is_cancelled()
        && run_task_kind(run.task_spec.as_deref()).as_deref() != Some(BOOTSTRAP_VERIFICATION_TASK)
        && if profile.uses_git_queue() {
            run.stage == "ready"
        } else {
            run.stage == "pr_open"
                && profile.merge.mode != MergeMode::Manual
                && run.pr_url.as_deref().is_some_and(|url| {
                    parse_pr_url(url)
                        .is_ok_and(|(repo, _)| repo.eq_ignore_ascii_case(&profile.repository))
                })
        }
}

// An operator and an agent may both approve while the agent session runs.
// Keep each receipt under its own identity so the first queue winner remains valid.
fn pr_receipt_key(run: &RunRow, head: &str, actor: &str) -> String {
    format!(
        "land-authorization:{}:{}:{head}:{actor}",
        run.id, run.attempt
    )
}

/// Recheck the same proof at dispatch, including after a controller restart or
/// a change of enrollment. Never treat caller-supplied queued_by as evidence.
pub(crate) async fn verify_land_policy(
    db: &OrderUpWriteDb,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
) -> Result<()> {
    ensure!(
        !profile.uses_git_queue(),
        "Target now requires a reviewed Git queue entry"
    );
    if profile.merge.mode == MergeMode::Manual {
        return Ok(());
    }
    let id = entry.run_id.as_deref().context("Missing reviewed run")?;
    let run = db
        .read_handle()
        .run_by_id(id)
        .await?
        .context("Run removed")?;
    let head = &entry.queued_head;
    let proof: GitEnqueue = serde_json::from_value(
        db.setting_value(&pr_receipt_key(&run, head, &entry.queued_by))
            .await?
            .context("Missing PR authorization")?,
    )?;
    ensure!(
        proof.permits(profile)
            && run.target_id == entry.target_id
            && proof.target == entry.target_id
            && run.pr_url.as_deref() == Some(entry.pr_url.as_str())
            && proof.source_ref == entry.branch
            && proof.source_head == *head
            && proof.target_ref == entry.base_branch
            && proof.enqueued_by == entry.queued_by
            && Controller::exact_proof(db, &run, profile, head).await? == proof.review_receipt,
        "PR authorization changed. Verify and review the new head."
    );
    Ok(())
}

/// Re-verify land policy AND all enabled per-repo `[merge.auto_bounds]` immediately
/// before `merge_pr` in `land_queue.rs`. Non-qualifying PRs fail closed with a crisp
/// structured reason explaining which bound routed the PR to human merge.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn verify_land_policy_for_merge(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    git: &GitOps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    live_info: &LandingPrInfo,
) -> Result<()> {
    verify_land_policy(db, profile, entry).await?;
    if profile.merge.active_auto_bounds().is_none() {
        return Ok(());
    }
    let id = entry.run_id.as_deref().context(
        "Auto-merge skipped [require_cross_family_review]: Land Queue entry has no linked Order Up run.",
    )?;
    let run = db
        .read_handle()
        .run_by_id(id)
        .await?
        .context("Auto-merge skipped: linked run removed.")?;
    let head = &entry.queued_head;
    let review_raw = db
        .passing_review_detail(&run.id, run.attempt, head)
        .await?
        .context(
            "Auto-merge skipped [require_cross_family_review]: missing exact-head review detail.",
        )?;
    let review_detail: Value = serde_json::from_str(&review_raw)?;
    let coding = db
        .coding_session(&run.id, run.attempt)
        .await?
        .context("Auto-merge skipped [require_cross_family_review]: missing author session.")?;
    match evaluate_auto_merge_bounds_live(
        config,
        db,
        github,
        git,
        profile,
        &run,
        head,
        live_info,
        &review_detail,
        &coding,
    )
    .await?
    {
        AutoMergeDecision::Allowed => Ok(()),
        AutoMergeDecision::HumanMergeRequired { bound, reason } => {
            let _ = record_human_merge_routing(db, &run, head, &entry.pr_url, bound, &reason).await;
            bail!("{reason}");
        }
    }
}

/// Immediately auto-enroll a newly opened PR into `LandQueue` right after `step_publish`
/// promotes it from Draft -> Open when `profile.merge.mode != MergeMode::Manual`.
///
/// For `MergeMode::Review`, evaluates enabled `AutoMergeBounds` and either enqueues into
/// `LandQueue` or records the structured human-merge routing reason (leaving the PR Open).
/// `MergeMode::Approval` is handled asynchronously by `git_tick` after approver sign-off.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn auto_enroll_open_pr(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    git: &GitOps,
    run: &RunRow,
    profile: &TargetProfile,
    head: &str,
) -> Result<Option<i64>> {
    if profile.uses_git_queue() || profile.merge.mode != MergeMode::Review {
        return Ok(None);
    }
    let review_receipt = Controller::exact_proof(db, run, profile, head).await?;
    let branch = run
        .published_branch
        .clone()
        .unwrap_or_else(|| PipelineContext::run_branch_name(run));
    let request = GitEnqueue {
        target: run.target_id.clone(),
        target_ref: profile.branch.clone(),
        source_ref: branch,
        source_head: head.to_owned(),
        enqueued_by: "controller".to_owned(),
        review_receipt,
        approval: None,
    };
    ensure!(request.permits(profile), "Auto-enrollment policy changed");
    enroll_pr_with_bounds(config, db, github, git, run, profile, request).await
}

async fn enroll_pr_with_bounds(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    git: &GitOps,
    run: &RunRow,
    profile: &TargetProfile,
    request: GitEnqueue,
) -> Result<Option<i64>> {
    let url = run.pr_url.as_deref().context("Missing PR")?;
    let (repository, pr_number) = parse_pr_url(url)?;
    ensure!(
        repository.eq_ignore_ascii_case(&profile.repository),
        "PR repository changed"
    );
    let info = github
        .inspect_pr_for_landing(&repository, pr_number)
        .await?;
    ensure!(
        info.url == url
            && info.state == PullRequestState::Open
            && !info.is_draft
            && info.base_ref_name == request.target_ref
            && info.head_ref_name == request.source_ref
            && info.head_ref_oid == request.source_head,
        "PR must be open, ready and match the reviewed head and target"
    );
    if profile.merge.active_auto_bounds().is_some() {
        let review_raw = db
            .passing_review_detail(&run.id, run.attempt, &request.source_head)
            .await?
            .context("Missing exact-head independent review")?;
        let review_detail: Value = serde_json::from_str(&review_raw)?;
        let coding = db
            .coding_session(&run.id, run.attempt)
            .await?
            .context("Missing author session")?;
        match evaluate_auto_merge_bounds_live(
            config,
            db,
            github,
            git,
            profile,
            run,
            &request.source_head,
            &info,
            &review_detail,
            &coding,
        )
        .await?
        {
            AutoMergeDecision::Allowed => {}
            AutoMergeDecision::HumanMergeRequired { bound, reason } => {
                record_human_merge_routing(
                    db,
                    run,
                    &request.source_head,
                    &info.url,
                    bound,
                    &reason,
                )
                .await?;
                return Ok(None);
            }
        }
    }
    db.set_setting(
        pr_receipt_key(run, &request.source_head, &request.enqueued_by),
        serde_json::to_value(&request)?,
    )
    .await?;
    let outcome = db
        .enqueue_land_pr(EnqueueLandRequest {
            repository: profile.repository.clone(),
            target_id: run.target_id.clone(),
            pr_number,
            pr_url: info.url,
            branch: info.head_ref_name,
            base_branch: info.base_ref_name,
            queued_head: info.head_ref_oid,
            patch_id: None,
            run_id: Some(run.id.clone()),
            queued_by: request.enqueued_by,
            depends_on_pr: None,
        })
        .await?;
    match outcome {
        EnqueueLandOutcome::Queued(entry) | EnqueueLandOutcome::AlreadyQueued(entry) => {
            Ok(Some(entry.id))
        }
    }
}

impl Controller {
    pub(super) fn git_target(&self, target: &str) -> Option<TargetProfile> {
        self.deps.config.load_registry().targets.remove(target)
    }

    async fn exact_proof(
        db: &OrderUpWriteDb,
        run: &RunRow,
        profile: &TargetProfile,
        head: &str,
    ) -> Result<String> {
        // This path can publish outside the draft PR pipeline.
        ensure!(
            db.buzz_review(&run.id).await?.is_none(),
            "named review requires draft publication"
        );
        ensure!(
            eligible(run, profile)
                && run.head.as_deref() == Some(head)
                && run.profile_hash == profile.digest()
                && run.base.is_some()
                && run.tree.is_some(),
            "Run, policy or source head changed"
        );
        let verified = db
            .full_verification_pass_detail(&run.id, run.attempt, head)
            .await?
            .context("Missing exact-head verification")?;
        let identity: Value = serde_json::from_str(&verified)?;
        ensure!(
            identity
                == json!({
                    "base":run.base, "fingerprint":run.fingerprint, "profile_hash":run.profile_hash,
                    "stage_hash":run.stage_hash, "target_id":run.target_id, "tree":run.tree,
                }),
            "Verification identity changed"
        );
        let review = db
            .passing_review_detail(&run.id, run.attempt, head)
            .await?
            .context("Missing exact-head independent review")?;
        let detail: Value = serde_json::from_str(&review)?;
        let coding = db
            .coding_session(&run.id, run.attempt)
            .await?
            .context("Missing author session")?;
        let allow_carried = profile
            .merge
            .active_auto_bounds()
            .is_some_and(|b| b.allow_carried_review);
        valid_review(&detail, &coding.session, allow_carried)?;
        Ok(json!({"run_id":run.id,"attempt":run.attempt,"head":head,"profile_hash":run.profile_hash,
            "verification":identity,"detail":detail}).to_string())
    }

    async fn agent_decision(&self, run: &RunRow, head: &str, actor: &str) -> Result<Value> {
        let key = approval_key(run, head);
        if let Some(saved) = self.deps.db.setting_value(&key).await? {
            return Ok(saved);
        }
        let name = actor
            .strip_prefix("agent:")
            .context("An agent is required")?;
        let path = self
            .deps
            .config
            .agents_policy_file
            .as_ref()
            .context("Missing agents.toml")?;
        let mut definitions: Approvers = toml::from_str(&std::fs::read_to_string(path)?)?;
        let definition = definitions
            .approvers
            .remove(name)
            .context("Missing agent approver")?;
        let policy = self.deps.config.load_agent_policy();
        ensure!(
            policy.enrolled_providers().contains(&definition.provider)
                && policy.is_valid_model_choice(&definition.provider, &definition.model)
                && policy
                    .providers
                    .get(&definition.provider)
                    .is_some_and(|p| p.review != Some(false))
                && !definition.prompt.trim().is_empty(),
            "Approver is not enrolled for review"
        );
        let schema_path = path
            .parent()
            .context("Missing agent policy directory")?
            .join(&definition.schema);
        ensure!(schema_path.is_file(), "Missing approval schema");
        let repo = self.pipeline_context().run_work_dir(&run.id, run.attempt);
        ensure!(
            self.deps.git.rev_parse(&repo, "HEAD").await? == head
                && self.deps.git.status_porcelain(&repo).await?.is_empty(),
            "Approver checkout changed"
        );
        let session = Uuid::new_v4();
        let request=LaunchReviewRequest {
            run_id:Uuid::parse_str(&run.id)?,session,role:"second-review".into(),head:head.into(),
            mode:policy.mode_for_role(&definition.provider,"review")?.into(),
            provider:definition.provider,model:definition.model,cwd:repo,
            prompt:format!("{}\nIndependently assess {}..{head}. A pass approves landing this exact change. Do not publish, merge or release.",definition.prompt,run.base.as_deref().context("Missing base")?),
            title:format!("Approve {head} for {}",run.target_id),schema_path,wait_timeout:"15m".into(),extra_env:Vec::new(),workspace_id:None,
        };
        // A crash after launching this session must never grant implicit approval
        // or reroll an uncertain decision. A person or a new run can proceed.
        let mut proof = json!({"head":head,"approver":actor,"decision":"pending","session":session,
            "provider":request.provider,"model":request.model});
        self.deps.db.set_setting(key.clone(), proof.clone()).await?;
        let result = self.deps.paseo.launch_structured_review(&request).await?;
        let (_, decision) = evaluate_verdict(&result, &[])?;
        proof["decision"] = json!(if decision == "pass" {
            "approve"
        } else {
            "decline"
        });
        proof["verdict"] = result;
        self.deps.db.set_setting(key, proof.clone()).await?;
        Ok(proof)
    }

    async fn enroll_git(&self, run: &RunRow, head: &str, manual: bool) -> Result<Option<i64>> {
        let profile = self
            .git_target(&run.target_id)
            .context("Git landing disabled")?;
        let review_receipt = Self::exact_proof(&self.deps.db, run, &profile, head).await?;
        let (enqueued_by, approval) = match profile.merge.mode {
            MergeMode::Manual if !manual => return Ok(None),
            MergeMode::Manual => (
                operator(&self.deps.config.owner).context("Missing operator identity")?,
                None,
            ),
            MergeMode::Review => ("controller".to_owned(), None),
            MergeMode::Approval if manual => {
                let actor = person(&self.deps.config.owner, &profile)
                    .context("Operator is not an enrolled approver")?;
                let decision = json!({"approver":actor,"head":head,"decision":"approve"});
                (actor, Some(decision.to_string()))
            }
            MergeMode::Approval => {
                let Some(actor) = profile
                    .merge
                    .approvers
                    .iter()
                    .find(|a| a.starts_with("agent:"))
                else {
                    return Ok(None);
                };
                let decision = self.agent_decision(run, head, actor).await?;
                if decision["decision"] != "approve" {
                    return Ok(None);
                }
                (actor.clone(), Some(decision.to_string()))
            }
        };
        let branch = if profile.uses_git_queue() {
            PipelineContext::run_branch_name(run)
        } else {
            run.published_branch
                .clone()
                .unwrap_or_else(|| PipelineContext::run_branch_name(run))
        };
        let request = GitEnqueue {
            target: run.target_id.clone(),
            target_ref: profile.branch.clone(),
            source_ref: branch.clone(),
            source_head: head.to_owned(),
            enqueued_by,
            review_receipt,
            approval,
        };
        // Re-read after a potentially long-running agent session.
        let current = self
            .deps
            .db
            .read_handle()
            .run_by_id(&run.id)
            .await?
            .context("Run removed")?;
        let current_profile = self
            .git_target(&run.target_id)
            .context("Git landing disabled")?;
        let current_branch = if current_profile.uses_git_queue() {
            PipelineContext::run_branch_name(&current)
        } else {
            current
                .published_branch
                .clone()
                .unwrap_or_else(|| PipelineContext::run_branch_name(&current))
        };
        ensure!(
            current.attempt == run.attempt
                && current.pr_url == run.pr_url
                && request.permits(&current_profile)
                && current_branch == branch
                && Self::exact_proof(&self.deps.db, &current, &current_profile, head).await?
                    == request.review_receipt,
            "Authorization changed while waiting"
        );
        ensure!(
            !self.git_paused().await?,
            "Execution is on hold or the builder is reserved"
        );
        if !profile.uses_git_queue() {
            return self.enroll_pr(run, &profile, request).await;
        }
        let repo = self.pipeline_context().run_work_dir(&run.id, run.attempt);
        let key = format!("git-publication:{}:{}:{head}", run.id, run.attempt);
        let publication = self.deps.db.setting_value(&key).await?;
        if !manual && publication.as_ref().is_some_and(|p| p["failed"] == true) {
            return Ok(None);
        }
        if run.published_branch.is_some()
            || publication.as_ref().is_some_and(|p| p["pushed"] == true)
        {
            // An externally supplied branch is never created or repaired by this path.
            let seen = self
                .deps
                .git
                .clone()
                .without_gh_credential_helper()
                .fetch_branch(&repo, &profile.git_remote(), &branch)
                .await?;
            ensure!(seen == head, "Source branch moved. Review the new head.");
        } else {
            self.deps
                .db
                .set_setting(
                    key.clone(),
                    json!({"source_ref":branch,"head":head,"pushed":false}),
                )
                .await?;
            if let Err(err) = git_queue::publish_source(
                self.deps.runner.as_ref(),
                &profile,
                &repo,
                &branch,
                head,
                self.deps.config.runtime,
            )
            .await
            {
                self.deps
                    .db
                    .set_setting(key, json!({"failed":true}))
                    .await?;
                return Err(err);
            }
            self.deps
                .db
                .set_setting(key, json!({"source_ref":branch,"head":head,"pushed":true}))
                .await?;
        }
        Ok(Some(self.deps.db.enqueue_git(request).await?.id))
    }

    async fn enroll_pr(
        &self,
        run: &RunRow,
        profile: &TargetProfile,
        request: GitEnqueue,
    ) -> Result<Option<i64>> {
        enroll_pr_with_bounds(
            &self.deps.config,
            &self.deps.db,
            self.deps.github.as_ref(),
            &self.deps.git,
            run,
            profile,
            request,
        )
        .await
    }

    async fn was_queued(&self, run: &RunRow, profile: &TargetProfile, head: &str) -> Result<bool> {
        if profile.uses_git_queue() {
            return Ok(self.deps.db.git_was_queued(run, head).await?);
        }
        if self
            .deps
            .db
            .setting_value(&routed_setting_key(&run.id, head))
            .await?
            .is_some()
        {
            return Ok(true);
        }
        let (repo, number) = parse_pr_url(run.pr_url.as_deref().context("Missing PR")?)?;
        let entries = self
            .deps
            .db
            .read_handle()
            .list_land_queue(Some(&repo), Some(number), None, false, 1)
            .await?;
        Ok(entries.iter().any(|e| {
            e.state.is_active() || (e.run_id.as_ref() == Some(&run.id) && e.queued_head == head)
        }))
    }

    /// Idempotent, authorized recovery of an open PR whose landing was dequeued by a merge
    /// refusal (including legacy `MERGE_FAILED` entries such as Ghost Kitchen #125).
    ///
    /// Returns `Ok(None)` when the run has no dequeued landing to recover so the ordinary
    /// enrollment proceeds. It refuses, with an explanation, anything it cannot prove safe:
    /// the original run evidence and authorization are revalidated, the live PR head must be
    /// the controller's own recorded rebase of the reviewed head with an unchanged patch, and
    /// the same queue row is revived so no duplicate run, PR or entry appears. The queue then
    /// re-runs its normal gates (rebase with lease, verification, required checks, merge).
    async fn recover_dequeued_landing(
        &self,
        run: &RunRow,
        profile: &TargetProfile,
        head: &str,
    ) -> Result<Option<Value>> {
        use crate::land_queue::merge_recovery as recovery;
        let Some(url) = run.pr_url.as_deref() else {
            return Ok(None);
        };
        let (repo, number) = parse_pr_url(url)?;
        let Some(entry) = self.deps.db.latest_land_entry_for_pr(&repo, number).await? else {
            return Ok(None);
        };
        if entry.run_id.as_deref() != Some(run.id.as_str()) || entry.queued_head != head {
            return Ok(None);
        }
        let status = |state: &str| {
            json!({"status": state, "id": entry.id, "head": head, "pr_url": url,
                   "live_head": entry.rebased_head})
        };
        if entry.state.is_active() {
            return Ok(Some(status("queued")));
        }
        match entry.state {
            order_up_core::land_queue::LandQueueState::Merged => return Ok(Some(status("merged"))),
            order_up_core::land_queue::LandQueueState::Dequeued => {}
            _ => return Ok(None),
        }
        let reason = entry
            .failure_card
            .as_ref()
            .map(|c| c.summary.as_str())
            .unwrap_or(entry.reason.as_str());
        ensure!(
            recovery::recoverable_reason(reason),
            "Unsafe to recover: the landing was dequeued for a reason that needs a fix or new \
             review first ({}). Address it and request the merge again.",
            order_up_core::land_queue::scrub_secrets(reason)
        );
        let rebased = entry
            .rebased_head
            .clone()
            .context("Unsafe to recover: no controller rebase was recorded for this entry")?;
        let patch_id = entry
            .patch_id
            .clone()
            .context("Unsafe to recover: no patch identity was recorded for this entry")?;
        ensure!(
            !self.git_paused().await?,
            "Execution is on hold or the builder is reserved"
        );
        let used = recovery::recovery_requests(&self.deps.db, entry.id).await;
        ensure!(
            used < recovery::MAX_RECOVERY_REQUESTS,
            "Recovery limit reached ({used} of {}). A person must inspect the PR and queue it again.",
            recovery::MAX_RECOVERY_REQUESTS
        );
        let info = self
            .deps
            .github
            .inspect_pr_for_landing(&repo, number)
            .await?;
        ensure!(
            info.url == url
                && info.state == PullRequestState::Open
                && !info.is_draft
                && info.is_cross_repository == Some(false)
                && info.base_ref_name == profile.branch
                && info.head_ref_name == entry.branch,
            "Unsafe to recover: the PR is not open, ready, same-repository and on the target branch"
        );
        ensure!(
            info.head_ref_oid == rebased,
            "Unsafe to recover: the PR head {} is not the controller's recorded rebase {}. \
             Someone changed the branch, so it needs renewed verification and independent review \
             (request a fresh review with kind=\"review\" on PR #{number}).",
            &info.head_ref_oid[..info.head_ref_oid.len().min(8)],
            &rebased[..rebased.len().min(8)]
        );
        // Original run evidence, enrollment authorization, and automatic merge bounds,
        // exactly as the merge gate will recheck them; stale review, policy, or bounds
        // fail here with actionable guidance to request a fresh review on the current head.
        Self::exact_proof(&self.deps.db, run, profile, head)
            .await
            .map_err(|err| {
                anyhow::anyhow!(
                    "{err}. Request a fresh independent review on the current PR head \
                     (kind=\"review\", pr_number={number}) before merging."
                )
            })?;
        verify_land_policy_for_merge(
            &self.deps.config,
            &self.deps.db,
            self.deps.github.as_ref(),
            &self.deps.git,
            profile,
            &entry,
            &info,
        )
        .await
        .map_err(|err| {
            anyhow::anyhow!(
                "{err}. Request a fresh independent review on the current PR head \
                 (kind=\"review\", pr_number={number}) or merge manually after review."
            )
        })?;
        // Patch equivalence: the live head must carry exactly the reviewed patch.
        let work_dir = self
            .deps
            .config
            .state
            .join("land-recovery")
            .join(&entry.target_id)
            .join(format!("entry-{}-{}", entry.id, Uuid::new_v4()));
        let remote_url = self
            .deps
            .config
            .repositories
            .get(&entry.target_id)
            .cloned()
            .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));
        let git = self.deps.git.clone();
        let proven = async {
            git.prepare_checkout(
                &self.deps.config.state,
                &entry.target_id,
                &profile.repository,
                &profile.branch,
                &remote_url,
                &work_dir,
            )
            .await?;
            let fetched = git
                .fetch_branch(&work_dir, &remote_url, &entry.branch)
                .await?;
            let base = git.merge_base(&work_dir, "HEAD", &fetched).await?;
            let live_patch = git.patch_id(&work_dir, &base, &fetched).await?;
            Ok::<_, anyhow::Error>((fetched, live_patch))
        }
        .await;
        let _ = std::fs::remove_dir_all(&work_dir);
        let (fetched, live_patch) = proven?;
        ensure!(
            fetched == rebased && live_patch == patch_id,
            "Unsafe to recover: the branch content no longer matches the reviewed patch. \
             Request a fresh independent review on the current PR head \
             (kind=\"review\", pr_number={number})."
        );
        let prior_failure = order_up_core::land_queue::scrub_secrets(reason);
        let note = format!(
            "Recovering landing of `{}` (reviewed `{}`, controller rebase `{}`) after prior failure ({prior_failure}); requeued same PR, gates restored: rebase, verify, required checks, merge.",
            url,
            &head[..8],
            &rebased[..8]
        );
        let Some(next_count) = self
            .deps
            .db
            .requeue_dequeued_land_entry(
                entry.id,
                head.to_owned(),
                rebased.clone(),
                note.clone(),
                recovery::MAX_RECOVERY_REQUESTS,
            )
            .await?
        else {
            let current = self.deps.db.latest_land_entry_for_pr(&repo, number).await?;
            if current.is_some_and(|e| e.id == entry.id && e.state.is_active()) {
                return Ok(Some(status("queued")));
            }
            bail!("The landing changed while recovering. Refresh the run and try again.");
        };
        recovery::emit_event(&self.deps.db, &entry, "recovered", note, false).await;
        let mut out = status("recovery_queued");
        out["recovery"] = json!(next_count);
        out["prior_failure"] = json!(prior_failure);
        Ok(Some(out))
    }

    /// Paseo may request work on an existing reviewed target. In particular,
    /// a chat request never acts as an operator's approval on an approval target.
    pub(super) async fn rpc_paseo_pr(&self, action: &str, req: &Value) -> Result<Value> {
        ensure!(
            req.as_object()
                .is_some_and(|obj| obj.keys().all(|k| matches!(
                    k.as_str(),
                    "action" | "run_id" | "head"
                ) || (action == "resume_pr"
                    && k == crate::paseo_origin::INTERNAL_ORIGIN_FIELD))),
            "Only run_id and head are accepted"
        );
        let head = req_str(req, "head")?;
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(req_str(req, "run_id")?)
            .await?
            .context("Run not found")?;
        // Keep the nested PR workflow out of the shared RPC future's stack frame.
        Box::pin(self.apply_pr_action(
            action,
            run,
            head,
            req.get(crate::paseo_origin::INTERNAL_ORIGIN_FIELD),
        ))
        .await
    }

    pub(super) async fn apply_pr_action(
        &self,
        action: &str,
        run: RunRow,
        head: &str,
        origin: Option<&Value>,
    ) -> Result<Value> {
        ensure!(
            head.len() == 40 && head.bytes().all(|c| c.is_ascii_hexdigit()),
            "Provide the full commit SHA"
        );
        let profile = self
            .git_target(&run.target_id)
            .context("Target not enrolled")?;
        ensure!(
            !profile.uses_git_queue() && profile.merge.mode == MergeMode::Review,
            "Paseo PR actions require a forge target with review-based merging"
        );
        ensure!(
            run.head.as_deref() == Some(head)
                && !run.is_cancelled()
                && run.profile_hash == profile.digest(),
            "Run, policy or source head changed"
        );
        let cfg = &self.deps.config;
        if cfg.runtime == order_up_core::config::RuntimeMode::Remote {
            ensure!(
                cfg.github_write_enabled && cfg.remote_ci_require_checks,
                "Hosted PR actions require GitHub writes and required CI checks"
            );
        }
        ensure!(
            !self.git_paused().await?,
            "Execution is on hold or the builder is reserved"
        );
        match action {
            "publish_pr" if run.stage != "pr_open" => {
                self.buzz_intake().require_review(&run.id, head).await?;
                let message = self.deps.db.queue_publish(run.id, head.to_owned()).await?;
                Ok(json!({"message":message,"status":"publication_queued","head":head}))
            }
            "merge_pr" => {
                ensure!(
                    !cfg.land_dry_run,
                    "Landing is in dry-run mode. No live merge was requested."
                );
                if let Some(recovered) = self.recover_dequeued_landing(&run, &profile, head).await?
                {
                    return Ok(recovered);
                }
                let id = self.enroll_git(&run, head, false).await?.context(
                    "Controller policy requires human intervention. Check the Land Queue.",
                )?;
                Ok(json!({"status":"queued","id":id,"head":head,"pr_url":run.pr_url}))
            }
            "publish_pr" | "resume_pr" => {
                let url = run
                    .pr_url
                    .as_deref()
                    .context("Use the original run with an existing draft PR")?;
                let (repo, number) = parse_pr_url(url)?;
                ensure!(
                    repo.eq_ignore_ascii_case(&profile.repository),
                    "PR repository changed"
                );
                let pr = self
                    .deps
                    .github
                    .inspect_pr_for_landing(&repo, number)
                    .await?;
                ensure!(
                    pr.state == PullRequestState::Open
                        && pr.is_draft
                        && pr.number == number
                        && pr.is_cross_repository == Some(false)
                        && pr.url == url
                        && pr.base_ref_name == profile.branch
                        && pr.head_ref_oid == head
                        && run.published_branch.as_deref() == Some(pr.head_ref_name.as_str()),
                    "Draft, branch or commit changed. Refresh the original run."
                );
                if action == "publish_pr" {
                    Self::exact_proof(&self.deps.db, &run, &profile, head).await?;
                    let pipeline = self.pipeline_context();
                    if profile.post_review_comment {
                        pipeline
                            .post_passing_review(&run, head, &profile, &pr.head_ref_name, url)
                            .await
                            .map_err(anyhow::Error::msg)?;
                    }
                    let current = self.deps.db.read_handle().run_by_id(&run.id).await?;
                    ensure!(
                        current.as_ref() == Some(&run) && !self.git_paused().await?,
                        "Run changed or paused before promotion"
                    );
                    self.deps.github.mark_pr_ready(&repo, number, head).await?;
                    self.deps
                        .db
                        .record_paseo_pr_promotion(
                            run.id.clone(),
                            run.attempt,
                            head.to_owned(),
                            pr.url.clone(),
                            format!("Pull request open (ready for review): {url}"),
                        )
                        .await?;
                    return Ok(json!({"status":"ready_for_review","head":head,"pr_url":pr.url}));
                }
                if run.issue_id > 0 {
                    let issue = self.deps.tracker.issue(run.issue_id, None).await?;
                    ensure!(
                        super::issue_fingerprint(&issue) == run.fingerprint,
                        "The task changed. Queue a new run."
                    );
                }
                let origin = origin
                    .map(|v| {
                        serde_json::from_value::<crate::paseo_origin::VerifiedPaseoOrigin>(
                            v.clone(),
                        )
                    })
                    .transpose()?;
                let observer = origin.map(|o| order_up_db::paseo_threads::ResumeObserver {
                    owner: o.owner,
                    server_id: o.server_id,
                    agent_id: o.conversation_agent_id,
                });
                self.deps.db.resume_pr_verification(run, observer).await?;
                Ok(json!({"status":"verification_queued","head":head,"pr_url":pr.url}))
            }
            _ => bail!("Unsupported PR action"),
        }
    }

    pub(super) async fn rpc_git_enqueue(&self, req: &Value) -> Result<Value> {
        ensure!(
            req.as_object().is_some_and(|obj| obj
                .keys()
                .all(|k| matches!(k.as_str(), "action" | "run_id" | "head"))),
            "Only run_id and head are accepted"
        );
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(req_str(req, "run_id")?)
            .await?
            .context("Run not found")?;
        let id = self
            .enroll_git(&run, req_str(req, "head")?, true)
            .await?
            .context("No eligible change")?;
        Ok(json!({"id":id,"message":"Queued for verification in The Pass."}))
    }

    pub(super) async fn rpc_git_dequeue(&self, req: &Value) -> Result<Value> {
        let id = req["id"]
            .as_i64()
            .filter(|id| *id > 0)
            .context("Missing queue id")?;
        ensure!(
            self.deps.db.dequeue_git(id).await?,
            "Entry cannot be dequeued"
        );
        Ok(json!({"message":"Removed from The Pass."}))
    }

    async fn git_paused(&self) -> Result<bool> {
        git_queue::paused(
            &self.deps.db,
            self.deps.config.builder_slot_helper.as_deref(),
        )
        .await
    }

    async fn git_tick(&self, cancel: CancellationToken) -> Result<()> {
        let targets = self.deps.config.load_registry();
        // Revocation needs neither a builder nor a verifier. Drain disabled entries
        // even if the last enrolled target was removed during an execution hold.
        git_queue::revoke_disabled(&self.land_queue_deps(), &targets).await?;
        if !targets
            .targets
            .values()
            .any(|p| p.uses_git_queue() || p.merge.mode != MergeMode::Manual)
            || cancel.is_cancelled()
            || self.git_paused().await?
            || !self.verifier_ready().await
        {
            return Ok(());
        }
        for run in self.deps.db.read_handle().all_runs().await? {
            if cancel.is_cancelled() {
                return Ok(());
            }
            let Some(profile) = targets.targets.get(&run.target_id) else {
                continue;
            };
            if profile.merge.mode == MergeMode::Manual || !eligible(&run, profile) {
                continue;
            }
            let Some(head) = &run.head else { continue };
            if self.was_queued(&run, profile, head).await? {
                continue;
            }
            if let Err(err) = self.enroll_git(&run, head, false).await {
                tracing::warn!(run_id=%run.id, error=%err,"Git enqueue refused");
            }
        }
        if !cancel.is_cancelled() && !self.git_paused().await? {
            git_queue::tick(&self.land_queue_deps(), cancel).await?;
        }
        Ok(())
    }

    pub(super) async fn dispatch_git_queue(&self, cancel: CancellationToken, inline: bool) {
        let mut state = self.tick_state.lock().await;
        if state.shutting_down
            || state
                .git_queue_task
                .as_ref()
                .is_some_and(|task| !task.is_finished())
        {
            return;
        }
        let controller = self.clone();
        let work = async move {
            if let Err(err) = controller.git_tick(cancel).await {
                tracing::warn!(error=%err,"The Pass Git tick failed");
            }
        };
        if inline {
            drop(state);
            work.await;
        } else {
            state.git_queue_task = Some(tokio::spawn(work));
        }
    }

    pub(super) async fn git_queue_status(&self) -> Result<Value> {
        let targets = self.deps.config.load_registry();
        let mut entries = self.deps.db.git_queue().await?;
        entries.sort_by_key(|entry| entry.id);
        let mut positions = BTreeMap::<&str, usize>::new();
        let mut rows = Vec::new();
        for entry in &entries {
            let req = &entry.request;
            let position = entry.state.is_active().then(|| {
                let n = positions.entry(req.target.as_str()).or_default();
                *n += 1;
                *n
            });
            let receipt = serde_json::from_str::<Value>(&req.review_receipt).unwrap_or_default();
            rows.push(json!({"id":entry.id,"run_id":receipt["run_id"],"target":req.target,"target_ref":req.target_ref,
                "source_ref":req.source_ref,"source_head":req.source_head,"state":entry.state.as_str(),
                "candidate":entry.candidate,"position":position,"message":entry.message,"rebuilds":entry.rebuilds}));
        }
        if targets
            .targets
            .values()
            .any(|p| p.uses_git_queue() || p.merge.mode != MergeMode::Manual)
        {
            for run in self.deps.db.read_handle().all_runs().await? {
                let Some(profile) = targets.targets.get(&run.target_id) else {
                    continue;
                };
                if !eligible(&run, profile) {
                    continue;
                }
                let Some(head) = &run.head else { continue };
                if self.was_queued(&run, profile, head).await? {
                    continue;
                }
                let state = if profile.merge.mode == MergeMode::Approval {
                    "approval"
                } else {
                    "ready"
                };
                rows.push(json!({"run_id":run.id,"target":run.target_id,"target_ref":profile.branch,
                    "source_ref":PipelineContext::run_branch_name(&run),"source_head":head,"state":state,
                    "can_enqueue":profile.merge.mode == MergeMode::Manual,
                    "can_approve":person(&self.deps.config.owner,profile).is_some()}));
            }
        }
        Ok(json!({"git_queue":rows}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independent_review_requires_distinct_session_and_effective_pass() {
        let author = Uuid::new_v4().to_string();
        let mut proof = json!({
            "coder_session":author,"review_session":Uuid::new_v4(),"role":"review",
            "verdict":{"verdict":"pass","findings":[],
                "test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":""},
                "within_task_scope":true}
        });
        valid_review(&proof, &author, false).unwrap();
        proof["verdict"]["test_integrity"]["weakened"] = json!(true);
        assert!(valid_review(&proof, &author, false).is_err());
        proof["verdict"]["test_integrity"]["weakened"] = json!(false);
        proof["carried_review_from_head"] = json!("other");
        assert!(valid_review(&proof, &author, false).is_err());
        proof
            .as_object_mut()
            .unwrap()
            .remove("carried_review_from_head");
        proof["review_session"] = json!(author);
        assert!(valid_review(&proof, &author, false).is_err());
    }
}
