//! Explicit `update_branch` RPC bound to the signed, originating Paseo conversation.
//!
//! Invokes GitHub's Update Pull Request Branch API (`PUT /pulls/{number}/update-branch`
//! with `expected_head_sha`) for a trusted, run-owned, same-repository PR targeting the
//! enrolled default base branch. Never auto-runs, never force-pushes, never merges or
//! promotes drafts, never targets default branches for writes, and invalidates prior
//! verification and approval state when a fresh head commit is confirmed.

use super::Controller;
use crate::paseo_origin::VerifiedPaseoOrigin;
use crate::pr_revise::{conflicting_revision_owner, normalize_pr_url};
use crate::rpc::UpdateBranchRpcRequest;
use anyhow::{bail, ensure, Context, Result};
use order_up_adapters::github::{parse_pr_ref, PrBranchUpdateInfo, PullRequestState};
use order_up_core::{
    config::{RuntimeMode, TargetProfile},
    lessons::{
        run_task_kind, BOOTSTRAP_VERIFICATION_TASK, FRICTION_UPKEEP_TASK, ORDER_UP_BRANCH_PREFIX,
        PR_REVIEW_TASK,
    },
    model::RunRow,
    settings::{PaseoReleaseSetting, PASEO_RELEASE},
};
use order_up_db::{
    RecordPrBranchUpdatePendingRequest, RecordPrBranchUpdatedRequest, ACTIVE_STAGES,
};
use serde_json::{json, Value};

const PINNED_PARENT_TASK_KEYS: &[&str] = &[
    "parent_pr",
    "parent_pr_number",
    "parent_run_id",
    "parent_branch",
    "pinned_parent",
    "pinned_base",
    "after_pr",
    "stack_base",
];

const RELEASE_TASK_KEYS: &[&str] = &["release", "release_id", "release_tag", "release_branch"];

fn is_lowercase_40_hex(raw: &str) -> bool {
    raw.len() == 40 && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_release_branch_name(branch: &str) -> bool {
    let lower = branch.trim().to_ascii_lowercase();
    lower == "release"
        || lower.starts_with("release/")
        || lower.starts_with("releases/")
        || lower.starts_with("release-")
}

fn is_default_or_protected_branch_name(branch: &str, enrolled_base: &str) -> bool {
    let trimmed = branch.trim();
    trimmed.eq_ignore_ascii_case(enrolled_base)
        || trimmed.eq_ignore_ascii_case("main")
        || trimmed.eq_ignore_ascii_case("master")
        || is_release_branch_name(trimmed)
}

fn check_run_task_eligibility(run: &RunRow) -> Result<()> {
    ensure!(
        run.feedback_parent.is_none(),
        "Pinned parent or child feedback runs cannot use update_branch"
    );
    ensure!(
        run.stage_id.is_empty(),
        "Staged or release pipeline runs cannot use update_branch"
    );
    if let Some(kind) = run_task_kind(run.task_spec.as_deref()) {
        ensure!(
            !matches!(
                kind.as_str(),
                PR_REVIEW_TASK | BOOTSTRAP_VERIFICATION_TASK | FRICTION_UPKEEP_TASK
            ),
            "Review-only, bootstrap, or upkeep runs cannot use update_branch"
        );
        ensure!(
            !kind.to_ascii_lowercase().contains("release"),
            "Release work cannot use update_branch"
        );
    }
    if let Some(raw_spec) = run
        .task_spec
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(raw_spec) {
            for key in PINNED_PARENT_TASK_KEYS {
                if map
                    .get(*key)
                    .is_some_and(|v| !v.is_null() && v != &Value::Bool(false))
                {
                    bail!("Runs with pinned parents cannot use update_branch");
                }
            }
            for key in RELEASE_TASK_KEYS {
                if map
                    .get(*key)
                    .is_some_and(|v| !v.is_null() && v != &Value::Bool(false))
                {
                    bail!("Release work cannot use update_branch");
                }
            }
        }
    }
    Ok(())
}

fn check_live_pr_for_branch_update(
    info: &PrBranchUpdateInfo,
    profile: &TargetProfile,
    expected_url: &str,
    expected_number: u64,
    expected_branch: &str,
    expected_head: &str,
) -> Result<u64> {
    ensure!(
        info.state == PullRequestState::Open
            && info.number == expected_number
            && normalize_pr_url(&info.url) == normalize_pr_url(expected_url),
        "PR is not open or does not match the run-owned pull request"
    );
    ensure!(
        info.is_cross_repository == Some(false),
        "Fork or cross-repository pull requests cannot use update_branch"
    );
    let default_branch = info
        .default_branch_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .context("Repository default branch is unknown; refusing update_branch")?;
    ensure!(
        default_branch == profile.branch,
        "Enrolled base branch `{}` does not match repository default branch `{default_branch}`",
        profile.branch
    );
    ensure!(
        info.base_ref_name == profile.branch && info.base_ref_name == default_branch,
        "PR base branch `{}` does not match enrolled default base `{}`",
        info.base_ref_name,
        profile.branch
    );
    ensure!(
        info.head_ref_name == expected_branch,
        "PR head branch changed from `{expected_branch}` to `{}`",
        info.head_ref_name
    );
    ensure!(
        !is_default_or_protected_branch_name(&info.head_ref_name, default_branch),
        "Refusing to target default or release branch `{}` for writes",
        info.head_ref_name
    );
    ensure!(
        info.head_ref_oid == expected_head,
        "PR head changed from `{expected_head}` to `{}`. Refresh the run before updating.",
        info.head_ref_oid
    );
    ensure!(
        info.auto_merge_enabled == Some(false),
        "PR has GitHub auto-merge enabled or unknown; refusing update_branch"
    );
    ensure!(
        info.in_merge_queue == Some(false),
        "PR is in GitHub's merge queue or merge queue state is unknown; refusing update_branch"
    );
    if profile
        .merge
        .active_auto_bounds()
        .is_some_and(|b| b.require_signed_commits)
    {
        ensure!(
            info.all_commits_signed == Some(true),
            "PR does not satisfy commit signing requirements"
        );
    } else if info.all_commits_signed == Some(false) {
        bail!("PR contains unsigned commits; refusing update_branch");
    }
    if info.mergeable.eq_ignore_ascii_case("CONFLICTING")
        || info.merge_state_status.eq_ignore_ascii_case("DIRTY")
    {
        bail!("PR has merge conflicts; resolve conflicts before updating branch");
    }
    ensure!(
        info.mergeable.eq_ignore_ascii_case("MERGEABLE")
            && !info.merge_state_status.is_empty()
            && !info.merge_state_status.eq_ignore_ascii_case("UNKNOWN"),
        "PR mergeability state is unknown; wait for GitHub to compute mergeability"
    );
    let behind_by = info
        .behind_by
        .context("PR behind-by state is unknown; refusing update_branch")?;
    Ok(behind_by)
}

impl Controller {
    async fn check_outdated_paseo_peer(&self) -> Result<()> {
        let Some(raw) = self.deps.db.setting_value(PASEO_RELEASE.as_str()).await? else {
            return Ok(());
        };
        let setting: PaseoReleaseSetting = serde_json::from_value(raw)
            .context("Paseo peer compatibility state is malformed; refusing update_branch")?;
        ensure!(
            setting.verified_match && setting.refused_clients.is_empty(),
            "Paseo peer is outdated or refused; upgrade before requesting update_branch"
        );
        Ok(())
    }

    pub(super) async fn rpc_update_branch(
        &self,
        req: &UpdateBranchRpcRequest,
        origin: Option<VerifiedPaseoOrigin>,
    ) -> Result<Value> {
        let (_, head) = req.validate()?;
        let origin = origin.context("A signed Paseo conversation is required")?;
        self.require_source_chat(&req.run_id, &origin).await?;
        self.check_outdated_paseo_peer().await?;

        let db = &self.deps.db;
        let run = db
            .read_handle()
            .run_by_id(&req.run_id)
            .await?
            .context("Run not found")?;
        ensure!(
            !run.is_cancelled()
                && matches!(
                    run.stage.as_str(),
                    "pr_open" | "needs_you" | "failed" | "interrupted"
                ),
            "Run is cancelled, active, or already terminal and cannot use update_branch"
        );
        ensure!(
            !db.is_run_superseded(&run.id, run.attempt).await?,
            "Run has been superseded by a newer replacement run"
        );
        check_run_task_eligibility(&run)?;
        ensure!(
            run.head.as_deref() == Some(head)
                && run.published_head.as_deref().is_none_or(|ph| ph == head),
            "Run head changed; refresh the original run before calling update_branch"
        );

        let registry = self
            .deps
            .config
            .try_load_registry()
            .context("Target policy unreadable")?;
        let profile = registry
            .targets
            .get(&run.target_id)
            .context("Target not enrolled")?;
        ensure!(
            !profile.uses_git_queue(),
            "update_branch requires a pull-request forge target"
        );
        ensure!(
            run.profile_hash == profile.digest(),
            "Target policy changed; refresh the run before calling update_branch"
        );
        ensure!(
            !is_release_branch_name(&profile.branch),
            "Release branch targets cannot use update_branch"
        );

        let cfg = &self.deps.config;
        ensure!(
            cfg.runtime != RuntimeMode::Remote
                || (cfg.github_write_enabled && cfg.remote_ci_require_checks),
            "Hosted PR actions require GitHub writes and required CI checks"
        );
        ensure!(
            !cfg.land_dry_run,
            "Landing is in dry-run mode. No live branch update was requested."
        );
        ensure!(
            !self.deps.github.is_read_only_for(&profile.repository),
            "GitHub writes are disabled for this repository"
        );
        ensure!(
            !self.git_paused().await?,
            "Execution is on hold or the builder is reserved"
        );

        let url = run
            .pr_url
            .as_deref()
            .context("Use the original run with an existing pull request")?;
        let pr_ref = parse_pr_ref(url)?;
        ensure!(
            pr_ref
                .repo()
                .path()
                .as_str()
                .eq_ignore_ascii_case(&profile.repository),
            "PR repository does not match the enrolled target repository"
        );
        let repo = pr_ref.repo().path().as_str();
        let number = pr_ref.number();
        let branch = run
            .published_branch
            .as_deref()
            .context("Run is missing its published branch")?;
        ensure!(
            branch.starts_with(ORDER_UP_BRANCH_PREFIX)
                && branch.len() > ORDER_UP_BRANCH_PREFIX.len(),
            "PR branch `{branch}` is not a controller-owned `{ORDER_UP_BRANCH_PREFIX}*` branch"
        );
        ensure!(
            !is_default_or_protected_branch_name(branch, &profile.branch),
            "Refusing to target default or release branch `{branch}` for writes"
        );

        // Serialize per-PR mutations so concurrent update/edit/promote calls never race.
        let _guard = self
            .draft_edit_locks
            .lock((repo.to_ascii_lowercase(), number))
            .await;

        let active = db.runs_in_stages(ACTIVE_STAGES).await?;
        ensure!(
            conflicting_revision_owner(&active, Some(&run.id), &run.target_id, url, branch)
                .is_none(),
            "Another active run is working on this PR"
        );
        let normalized_url = normalize_pr_url(url);
        let newer_peer = active.iter().any(|other| {
            other.id != run.id
                && !other.is_cancelled()
                && other.created > run.created
                && (other
                    .pr_url
                    .as_deref()
                    .is_some_and(|u| normalize_pr_url(u) == normalized_url)
                    || (other.target_id == run.target_id
                        && other.published_branch.as_deref() == Some(branch)))
        });
        ensure!(
            !newer_peer,
            "A newer run now owns this PR; use the latest run instead"
        );

        if let Some(entry) = db.latest_land_entry_for_pr(repo, number).await? {
            ensure!(
                !entry.state.is_active(),
                "PR is currently queued in the Land Queue; refusing update_branch"
            );
            ensure!(
                entry.depends_on_pr.is_none() && entry.stack_base.is_none(),
                "PR is stacked on a pinned parent PR in the Land Queue; refusing update_branch"
            );
        }
        let git_queued = db.active_git_queue().await?.iter().any(|e| {
            (e.request.target == run.target_id && e.request.source_ref == branch)
                || e.request
                    .parse_review_receipt()
                    .ok()
                    .is_some_and(|r| r.run_id == run.id)
        });
        ensure!(
            !git_queued,
            "Run is currently queued in The Pass; refusing update_branch"
        );

        let info = self
            .deps
            .github
            .inspect_pr_for_branch_update(repo, number)
            .await?;
        let behind_by = check_live_pr_for_branch_update(&info, profile, url, number, branch, head)?;
        ensure!(
            self.deps
                .github
                .open_pr_for_head_branch(repo, &info.base_ref_name)
                .await?
                .is_none(),
            "PR base branch `{}` belongs to an open parent PR; refusing update_branch",
            info.base_ref_name
        );

        if behind_by == 0 {
            return Ok(json!({
                "ok": true,
                "action": "update_branch",
                "status": "up_to_date",
                "confirmed": true,
                "run_id": run.id,
                "pr_url": url,
                "branch": branch,
                "base": profile.branch,
                "head": head,
                "new_head": head,
                "is_draft": info.is_draft,
                "changed": false,
                "requires_fresh_ci": false,
                "requires_fresh_review": false,
                "approvals_invalidated": false,
            }));
        }

        // Recheck effective authorization, holds, and run identity immediately before mutating GitHub.
        let fresh_registry = self
            .deps
            .config
            .try_load_registry()
            .context("Target policy unreadable before update_branch")?;
        let fresh_profile = fresh_registry
            .targets
            .get(&run.target_id)
            .context("Target removed before update_branch")?;
        ensure!(
            !fresh_profile.uses_git_queue()
                && fresh_profile.digest() == profile.digest()
                && run.profile_hash == fresh_profile.digest()
                && !self.git_paused().await?
                && db.read_handle().run_by_id(&run.id).await?.as_ref() == Some(&run),
            "Run, target policy, or execution hold changed before update_branch"
        );

        let accepted = self
            .deps
            .github
            .update_pr_branch(repo, number, head)
            .await?;
        ensure!(
            accepted.accepted,
            "GitHub did not accept the pull request branch update"
        );

        // GitHub's update-branch endpoint returns 202 Accepted asynchronously.
        // Confirm a fresh head commit before marking the branch updated.
        match self
            .deps
            .github
            .inspect_pr_for_branch_update(repo, number)
            .await
        {
            Ok(fresh)
                if fresh.state == PullRequestState::Open
                    && fresh.number == number
                    && fresh.is_cross_repository == Some(false)
                    && fresh.head_ref_name == branch
                    && fresh.base_ref_name == profile.branch
                    && fresh.is_draft == info.is_draft
                    && is_lowercase_40_hex(&fresh.head_ref_oid)
                    && fresh.head_ref_oid != head =>
            {
                let outcome = db
                    .record_pr_branch_updated(RecordPrBranchUpdatedRequest {
                        expected: run.clone(),
                        previous_head: head.to_owned(),
                        new_head: fresh.head_ref_oid.clone(),
                        new_base: fresh.base_ref_oid.clone(),
                        pr_url: url.to_owned(),
                        pr_number: number,
                        branch: branch.to_owned(),
                        base_branch: profile.branch.clone(),
                        is_draft: fresh.is_draft,
                        actor_owner: origin.owner.clone(),
                        server_id: origin.server_id.clone(),
                        conversation_agent_id: origin.conversation_agent_id.clone(),
                        submission_id: origin.submission_id.clone(),
                    })
                    .await?;
                Ok(json!({
                    "ok": true,
                    "action": "update_branch",
                    "status": "updated",
                    "confirmed": true,
                    "run_id": run.id,
                    "pr_url": url,
                    "branch": branch,
                    "base": profile.branch,
                    "previous_head": head,
                    "head": fresh.head_ref_oid,
                    "new_head": fresh.head_ref_oid,
                    "is_draft": fresh.is_draft,
                    "changed": true,
                    "requires_fresh_ci": true,
                    "requires_fresh_review": true,
                    "approvals_invalidated": true,
                    "invalidated_approval_count": outcome.invalidated_approvals,
                }))
            }
            Ok(fresh) if fresh.head_ref_oid == head => {
                let reason = "GitHub accepted update-branch; head has not advanced yet".to_owned();
                db.record_pr_branch_update_pending(RecordPrBranchUpdatePendingRequest {
                    expected: run.clone(),
                    expected_head: head.to_owned(),
                    pr_url: url.to_owned(),
                    pr_number: number,
                    branch: branch.to_owned(),
                    base_branch: profile.branch.clone(),
                    reason: reason.clone(),
                    actor_owner: origin.owner.clone(),
                    server_id: origin.server_id.clone(),
                    conversation_agent_id: origin.conversation_agent_id.clone(),
                    submission_id: origin.submission_id.clone(),
                })
                .await?;
                Ok(json!({
                    "ok": true,
                    "action": "update_branch",
                    "status": "pending",
                    "confirmed": false,
                    "run_id": run.id,
                    "pr_url": url,
                    "branch": branch,
                    "base": profile.branch,
                    "previous_head": head,
                    "head": head,
                    "new_head": Value::Null,
                    "is_draft": info.is_draft,
                    "changed": false,
                    "requires_fresh_ci": true,
                    "requires_fresh_review": true,
                    "approvals_invalidated": false,
                    "message": reason,
                }))
            }
            Ok(_) | Err(_) => {
                let reason = "GitHub accepted update-branch, but post-update PR state could not be confirmed".to_owned();
                db.record_pr_branch_update_pending(RecordPrBranchUpdatePendingRequest {
                    expected: run.clone(),
                    expected_head: head.to_owned(),
                    pr_url: url.to_owned(),
                    pr_number: number,
                    branch: branch.to_owned(),
                    base_branch: profile.branch.clone(),
                    reason: reason.clone(),
                    actor_owner: origin.owner.clone(),
                    server_id: origin.server_id.clone(),
                    conversation_agent_id: origin.conversation_agent_id.clone(),
                    submission_id: origin.submission_id.clone(),
                })
                .await?;
                Ok(json!({
                    "ok": true,
                    "action": "update_branch",
                    "status": "pending",
                    "confirmed": false,
                    "run_id": run.id,
                    "pr_url": url,
                    "branch": branch,
                    "base": profile.branch,
                    "previous_head": head,
                    "head": head,
                    "new_head": Value::Null,
                    "is_draft": info.is_draft,
                    "changed": false,
                    "requires_fresh_ci": true,
                    "requires_fresh_review": true,
                    "approvals_invalidated": false,
                    "message": reason,
                }))
            }
        }
    }
}
