//! Explicit `update_branch`, `close_pr` and `reconcile_pr_close` RPCs bound to the signed originating conversation,
//! plus read-only delayed reconciliation across controller ticks and restarts.
//!
//! Invokes GitHub's Update Pull Request Branch API (`PUT /pulls/{number}/update-branch`
//! with `expected_head_sha`) for a trusted, run-owned, same-repository PR targeting the
//! enrolled default base branch. Never auto-runs, never force-pushes, never merges or
//! promotes drafts, never targets default branches for writes, persists pending intent
//! before mutating GitHub to block repeat writes, verifies commit lineage on both
//! immediate and delayed confirmation, and atomically invalidates prior verification
//! and approval state when a fresh head commit is confirmed.

use super::Controller;
use crate::paseo_origin::VerifiedPaseoOrigin;
use crate::pr_revise::{conflicting_revision_owner, normalize_pr_url};
use crate::rpc::UpdateBranchRpcRequest;
use anyhow::{bail, ensure, Context, Result};
use order_up_adapters::error::AdapterError;
use order_up_adapters::github::{parse_pr_ref, PrBranchUpdateInfo, PullRequestState};
use order_up_core::{
    config::{RuntimeMode, TargetProfile},
    lessons::{
        run_task_kind, BOOTSTRAP_VERIFICATION_TASK, FRICTION_UPKEEP_TASK, LINT_GRADUATION_TASK,
        ORDER_UP_BRANCH_PREFIX, POST_STAGING_REVERT_TASK, PR_REVIEW_TASK, TEST_WEEDING_TASK,
    },
    model::RunRow,
};
use order_up_db::{
    MarkPrBranchUpdateUnresolvedRequest, PendingPrBranchUpdate, PendingPrBranchUpdateStatus,
    RecordPrBranchUpdatePendingRequest, RecordPrBranchUpdatedRequest, ACTIVE_STAGES,
};
use serde_json::{json, Value};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Action<'a> {
    Update,
    Close { recovery_head: Option<&'a str> },
}

const MAX_TASK_SPEC_DEPTH: usize = 32;

const PINNED_PARENT_TASK_KEYS: &[&str] = &[
    "parent_pr",
    "parent_pr_number",
    "parent_run_id",
    "parent_branch",
    "pinned_parent",
    "pinned_base",
    "after_pr",
    "stack_base",
    "depends_on_pr",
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

fn is_active_flag_value(v: &Value) -> bool {
    !v.is_null() && v != &Value::Bool(false)
}

fn inspect_task_spec_value(value: &Value, depth: usize) -> Result<()> {
    ensure!(
        depth <= MAX_TASK_SPEC_DEPTH,
        "Task metadata exceeds maximum nesting depth; refusing this PR operation"
    );
    match value {
        Value::Object(map) => {
            for (key, val) in map {
                let lower = key.trim().to_ascii_lowercase();
                if lower == "kind" {
                    if let Some(kind) = val.as_str().map(str::trim) {
                        ensure!(
                            !matches!(
                                kind,
                                PR_REVIEW_TASK
                                    | BOOTSTRAP_VERIFICATION_TASK
                                    | FRICTION_UPKEEP_TASK
                                    | LINT_GRADUATION_TASK
                                    | TEST_WEEDING_TASK
                                    | POST_STAGING_REVERT_TASK
                            ),
                            "Review-only, bootstrap, or upkeep runs cannot use this PR operation"
                        );
                        ensure!(
                            !kind.to_ascii_lowercase().contains("release"),
                            "Release work cannot use this PR operation"
                        );
                    }
                }
                if (PINNED_PARENT_TASK_KEYS.contains(&lower.as_str())
                    || lower.contains("pinned")
                    || lower.starts_with("parent_")
                    || lower.starts_with("stack_"))
                    && is_active_flag_value(val)
                {
                    bail!("Runs with pinned parents cannot use this PR operation");
                }
                if (RELEASE_TASK_KEYS.contains(&lower.as_str()) || lower.contains("release"))
                    && is_active_flag_value(val)
                {
                    bail!("Release work cannot use this PR operation");
                }
                inspect_task_spec_value(val, depth + 1)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                inspect_task_spec_value(item, depth + 1)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn check_run_task_eligibility(run: &RunRow) -> Result<()> {
    ensure!(
        run.feedback_parent.is_none(),
        "Pinned parent or child feedback runs cannot use this PR operation"
    );
    ensure!(
        run.stage_id.is_empty(),
        "Staged or release pipeline runs cannot use this PR operation"
    );
    if let Some(kind) = run_task_kind(run.task_spec.as_deref()) {
        ensure!(
            !matches!(
                kind.as_str(),
                PR_REVIEW_TASK
                    | BOOTSTRAP_VERIFICATION_TASK
                    | FRICTION_UPKEEP_TASK
                    | LINT_GRADUATION_TASK
                    | TEST_WEEDING_TASK
                    | POST_STAGING_REVERT_TASK
            ),
            "Review-only, bootstrap, or upkeep runs cannot use this PR operation"
        );
        ensure!(
            !kind.to_ascii_lowercase().contains("release"),
            "Release work cannot use this PR operation"
        );
    }
    if let Some(raw_spec) = run
        .task_spec
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let parsed: Value = serde_json::from_str(raw_spec)
            .context("Malformed task_spec metadata; refusing this PR operation")?;
        ensure!(
            parsed.is_object(),
            "Malformed non-object task_spec metadata; refusing this PR operation"
        );
        inspect_task_spec_value(&parsed, 0)?;
    }
    Ok(())
}

fn check_signing_requirements(info: &PrBranchUpdateInfo, profile: &TargetProfile) -> Result<()> {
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
    Ok(())
}

/// Verify that a fresh PR head commit is an exact two-parent merge commit whose
/// head commit `oid` equals `head_ref_oid` and whose complete, non-truncated parent
/// list is exactly two distinct valid lowercase 40-hex SHAs ordered
/// `[previous_head, expected_base_oid]`.
///
/// Rejects wrong parent order, extra/missing/truncated/malformed/ambiguous parent
/// metadata, mismatched or absent head commit `oid`, unrelated head movements, and
/// merges against a changed unpinned base commit.
fn commit_incorporates_base_and_prior_head(
    fresh: &PrBranchUpdateInfo,
    previous_head: &str,
    expected_base_oid: &str,
) -> bool {
    if !is_lowercase_40_hex(&fresh.head_ref_oid)
        || !is_lowercase_40_hex(previous_head)
        || !is_lowercase_40_hex(expected_base_oid)
        || previous_head == expected_base_oid
        || fresh.head_ref_oid == previous_head
        || fresh.head_ref_oid == expected_base_oid
    {
        return false;
    }
    let Some(head_commit) = fresh.head_commit.as_ref() else {
        return false;
    };
    if !is_lowercase_40_hex(&head_commit.oid) || head_commit.oid != fresh.head_ref_oid {
        return false;
    }
    if head_commit.parents_has_next_page
        || head_commit.total_parent_count != 2
        || head_commit.parents.len() != 2
    {
        return false;
    }
    let [first_parent, second_parent] = head_commit.parents.as_slice() else {
        return false;
    };
    if !is_lowercase_40_hex(first_parent)
        || !is_lowercase_40_hex(second_parent)
        || first_parent == second_parent
    {
        return false;
    }
    first_parent == previous_head && second_parent == expected_base_oid
}

fn check_live_pr_for_branch_update(
    info: &PrBranchUpdateInfo,
    profile: &TargetProfile,
    expected_url: &str,
    expected_number: u64,
    expected_branch: &str,
    expected_head: &str,
) -> Result<(u64, String)> {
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
    let base_oid = info
        .base_ref_oid
        .as_deref()
        .filter(|oid| is_lowercase_40_hex(oid))
        .context("PR base commit SHA is unknown; refusing update_branch")?
        .to_owned();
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
    check_signing_requirements(info, profile)?;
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
    Ok((behind_by, base_oid))
}

enum BranchUpdateReconcileOutcome {
    Confirmed {
        new_head: String,
        is_draft: bool,
        invalidated_approvals: u64,
    },
    StillPending {
        reason: String,
    },
    Unresolved {
        reason: String,
    },
}

enum FreshPrEvaluation {
    Confirmed {
        new_head: String,
        new_base: Option<String>,
        is_draft: bool,
    },
    Unchanged,
    Unsafe {
        observed_head: Option<String>,
        reason: String,
    },
}

fn evaluate_fresh_pr_against_intent(
    fresh: &PrBranchUpdateInfo,
    intent: &PendingPrBranchUpdate,
    profile: &TargetProfile,
) -> FreshPrEvaluation {
    let observed = is_lowercase_40_hex(&fresh.head_ref_oid).then(|| fresh.head_ref_oid.clone());
    if fresh.state != PullRequestState::Open
        || fresh.number != intent.pr_number
        || normalize_pr_url(&fresh.url) != normalize_pr_url(&intent.pr_url)
    {
        return FreshPrEvaluation::Unsafe {
            observed_head: observed,
            reason: "PR state or identity changed during branch update confirmation".to_owned(),
        };
    }
    if fresh.is_cross_repository != Some(false) {
        return FreshPrEvaluation::Unsafe {
            observed_head: observed,
            reason: "PR is no longer confirmed same-repository during confirmation".to_owned(),
        };
    }
    let Some(default_branch) = fresh
        .default_branch_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return FreshPrEvaluation::Unsafe {
            observed_head: observed,
            reason: "Repository default branch became unknown during confirmation".to_owned(),
        };
    };
    if default_branch != profile.branch || fresh.base_ref_name != profile.branch {
        return FreshPrEvaluation::Unsafe {
            observed_head: observed,
            reason: "PR base branch or repository default branch changed during confirmation"
                .to_owned(),
        };
    }
    if fresh.head_ref_name != intent.branch
        || is_default_or_protected_branch_name(&fresh.head_ref_name, default_branch)
    {
        return FreshPrEvaluation::Unsafe {
            observed_head: observed,
            reason: "PR head branch changed during branch update confirmation".to_owned(),
        };
    }
    if fresh.is_draft != intent.expected_is_draft {
        return FreshPrEvaluation::Unsafe {
            observed_head: observed,
            reason: "PR draft state changed unexpectedly during branch update confirmation"
                .to_owned(),
        };
    }
    if fresh.head_ref_oid == intent.previous_head {
        return FreshPrEvaluation::Unchanged;
    }
    if !is_lowercase_40_hex(&fresh.head_ref_oid) {
        return FreshPrEvaluation::Unsafe {
            observed_head: None,
            reason: "GitHub reported a malformed head SHA during branch update confirmation"
                .to_owned(),
        };
    }
    if let Err(err) = check_signing_requirements(fresh, profile) {
        return FreshPrEvaluation::Unsafe {
            observed_head: observed,
            reason: err.to_string(),
        };
    }
    if !commit_incorporates_base_and_prior_head(
        fresh,
        &intent.previous_head,
        &intent.expected_base_oid,
    ) {
        return FreshPrEvaluation::Unsafe {
            observed_head: observed,
            reason: "Observed an unrelated PR head movement that does not incorporate the prior head and intended base commit".to_owned(),
        };
    }
    FreshPrEvaluation::Confirmed {
        new_head: fresh.head_ref_oid.clone(),
        new_base: fresh.base_ref_oid.clone(),
        is_draft: fresh.is_draft,
    }
}

fn is_deterministic_write_refusal(err: &AdapterError) -> bool {
    matches!(
        err,
        AdapterError::Refused { .. }
            | AdapterError::Conflict { .. }
            | AdapterError::Malformed { .. }
    )
}

impl Controller {
    async fn check_verified_paseo_peer(&self) -> Result<()> {
        ensure!(
            self.deps.db.paseo_permits_pr_mutation().await?,
            "Paseo peer is unknown, outdated, or refused; upgrade before requesting this PR operation"
        );
        Ok(())
    }

    /// Reconcile a single persisted pending branch-update intent using read-only
    /// GitHub inspection while holding the per-PR lock. Never retries the GitHub write.
    async fn reconcile_intent_locked(
        &self,
        intent: &PendingPrBranchUpdate,
        record_pending_audit: bool,
    ) -> Result<BranchUpdateReconcileOutcome> {
        if intent.status == PendingPrBranchUpdateStatus::UnresolvedUnrelatedHead {
            return Ok(BranchUpdateReconcileOutcome::Unresolved {
                reason: intent.reason.clone().unwrap_or_else(|| {
                    "Pending branch update is unresolved after an unrelated head movement"
                        .to_owned()
                }),
            });
        }
        let db = &self.deps.db;
        let Some(run) = db.read_handle().run_by_id(&intent.run_id).await? else {
            return Ok(BranchUpdateReconcileOutcome::Unresolved {
                reason: "Run disappeared while branch update was pending".to_owned(),
            });
        };
        if run.attempt != intent.attempt
            || run.is_cancelled()
            || !matches!(
                run.stage.as_str(),
                "pr_open" | "needs_you" | "failed" | "interrupted"
            )
            || db.is_run_superseded(&run.id, run.attempt).await?
        {
            return Ok(BranchUpdateReconcileOutcome::Unresolved {
                reason: "Run is no longer eligible to confirm a pending branch update".to_owned(),
            });
        }
        if run.head.as_deref() != Some(intent.previous_head.as_str()) {
            return Ok(BranchUpdateReconcileOutcome::Unresolved {
                reason: "Run head changed outside pending branch update reconciliation".to_owned(),
            });
        }
        let Some(binding) = db.read_handle().paseo_binding_for_run(&run.id).await? else {
            return Ok(BranchUpdateReconcileOutcome::Unresolved {
                reason: "Run conversation binding is missing".to_owned(),
            });
        };
        if binding.owner != intent.actor_owner
            || binding.paseo_server_id != intent.server_id
            || binding.conversation_agent_id != intent.conversation_agent_id
        {
            return Ok(BranchUpdateReconcileOutcome::Unresolved {
                reason: "Run conversation owner changed while branch update was pending".to_owned(),
            });
        }

        // Holds, unknown peer, or unreadable/changed policy defer confirmation without mutating.
        if self.git_paused().await? || self.check_verified_paseo_peer().await.is_err() {
            return Ok(BranchUpdateReconcileOutcome::StillPending {
                reason: "Confirmation deferred due to execution hold or peer state".to_owned(),
            });
        }
        let Ok(registry) = self.deps.config.try_load_registry() else {
            return Ok(BranchUpdateReconcileOutcome::StillPending {
                reason: "Target policy is unreadable; deferring confirmation".to_owned(),
            });
        };
        let Some(profile) = registry.targets.get(&intent.target_id) else {
            return Ok(BranchUpdateReconcileOutcome::Unresolved {
                reason: "Target is no longer enrolled".to_owned(),
            });
        };
        if profile.uses_git_queue()
            || profile.digest() != intent.profile_hash
            || run.profile_hash != profile.digest()
        {
            return Ok(BranchUpdateReconcileOutcome::Unresolved {
                reason: "Target policy changed while branch update was pending".to_owned(),
            });
        }

        match self
            .deps
            .github
            .inspect_pr_for_branch_update(&intent.repository, intent.pr_number)
            .await
        {
            Ok(fresh) => match evaluate_fresh_pr_against_intent(&fresh, intent, profile) {
                FreshPrEvaluation::Confirmed {
                    new_head,
                    new_base,
                    is_draft,
                } => {
                    let outcome = db
                        .record_pr_branch_updated(RecordPrBranchUpdatedRequest {
                            expected: run,
                            previous_head: intent.previous_head.clone(),
                            new_head: new_head.clone(),
                            new_base,
                            pr_url: intent.pr_url.clone(),
                            pr_number: intent.pr_number,
                            branch: intent.branch.clone(),
                            base_branch: intent.base_branch.clone(),
                            is_draft,
                            actor_owner: intent.actor_owner.clone(),
                            server_id: intent.server_id.clone(),
                            conversation_agent_id: intent.conversation_agent_id.clone(),
                            submission_id: intent.submission_id.clone(),
                        })
                        .await?;
                    Ok(BranchUpdateReconcileOutcome::Confirmed {
                        new_head,
                        is_draft,
                        invalidated_approvals: outcome.invalidated_approvals,
                    })
                }
                FreshPrEvaluation::Unchanged => {
                    let reason =
                        "GitHub accepted update-branch; head has not advanced yet".to_owned();
                    if record_pending_audit {
                        db.record_pr_branch_update_pending(RecordPrBranchUpdatePendingRequest {
                            expected: run,
                            expected_head: intent.previous_head.clone(),
                            pr_url: intent.pr_url.clone(),
                            pr_number: intent.pr_number,
                            branch: intent.branch.clone(),
                            base_branch: intent.base_branch.clone(),
                            reason: reason.clone(),
                            actor_owner: intent.actor_owner.clone(),
                            server_id: intent.server_id.clone(),
                            conversation_agent_id: intent.conversation_agent_id.clone(),
                            submission_id: intent.submission_id.clone(),
                        })
                        .await?;
                    }
                    Ok(BranchUpdateReconcileOutcome::StillPending { reason })
                }
                FreshPrEvaluation::Unsafe {
                    observed_head,
                    reason,
                } => {
                    db.mark_pr_branch_update_unresolved(MarkPrBranchUpdateUnresolvedRequest {
                        intent: intent.clone(),
                        stage: run.stage,
                        observed_head,
                        reason: reason.clone(),
                    })
                    .await?;
                    Ok(BranchUpdateReconcileOutcome::Unresolved { reason })
                }
            },
            Err(_) => {
                let reason = "GitHub accepted update-branch, but post-update PR state could not be confirmed".to_owned();
                if record_pending_audit {
                    db.record_pr_branch_update_pending(RecordPrBranchUpdatePendingRequest {
                        expected: run,
                        expected_head: intent.previous_head.clone(),
                        pr_url: intent.pr_url.clone(),
                        pr_number: intent.pr_number,
                        branch: intent.branch.clone(),
                        base_branch: intent.base_branch.clone(),
                        reason: reason.clone(),
                        actor_owner: intent.actor_owner.clone(),
                        server_id: intent.server_id.clone(),
                        conversation_agent_id: intent.conversation_agent_id.clone(),
                        submission_id: intent.submission_id.clone(),
                    })
                    .await?;
                }
                Ok(BranchUpdateReconcileOutcome::StillPending { reason })
            }
        }
    }

    /// Reconcile all persisted pending PR branch updates via read-only GitHub inspection.
    ///
    /// Covers all eligible run stages (including stopped drafts in `needs_you`, `failed`,
    /// and `interrupted`), survives controller restarts, and serializes per PR to avoid
    /// races with `watch_open_prs` or concurrent RPCs. Never retries GitHub writes.
    pub async fn reconcile_pending_branch_updates(&self) -> Result<usize> {
        let pending = self.deps.db.list_pending_pr_branch_updates().await?;
        let mut confirmed = 0usize;
        for intent in pending {
            if intent.status != PendingPrBranchUpdateStatus::Pending {
                continue;
            }
            let _guard = self
                .draft_edit_locks
                .lock((intent.repository.to_ascii_lowercase(), intent.pr_number))
                .await;
            let Some(current) = self
                .deps
                .db
                .pending_pr_branch_update(&intent.run_id, intent.attempt)
                .await?
            else {
                continue;
            };
            if current.status != PendingPrBranchUpdateStatus::Pending {
                continue;
            }
            if matches!(
                self.reconcile_intent_locked(&current, false).await?,
                BranchUpdateReconcileOutcome::Confirmed { .. }
            ) {
                confirmed += 1;
            }
        }
        Ok(confirmed)
    }

    pub(super) async fn rpc_owned_pr(
        &self,
        req: &UpdateBranchRpcRequest,
        origin: Option<VerifiedPaseoOrigin>,
        action: Action<'_>,
    ) -> Result<Value> {
        let (_, head) = req.validate()?;
        let origin = origin.context("A signed Paseo conversation is required")?;
        let closing = match action {
            Action::Update => false,
            Action::Close { .. } => {
                ensure!(
                    !origin.owner.is_empty() && origin.owner == self.deps.config.owner,
                    "Only the configured owner can close a PR"
                );
                true
            }
        };
        self.require_source_chat(&req.run_id, &origin).await?;
        self.check_verified_paseo_peer().await?;

        let db = &self.deps.db;
        let run = db
            .read_handle()
            .run_by_id(&req.run_id)
            .await?
            .context("Run not found")?;
        ensure!(
            !run.is_cancelled()
                && ((closing && run.stage == "closed")
                    || matches!(
                        run.stage.as_str(),
                        "pr_open" | "needs_you" | "failed" | "interrupted"
                    )),
            "Run is cancelled, active, or already terminal and cannot use this PR operation"
        );
        check_run_task_eligibility(&run)?;
        ensure!(
            !run.profile_hash.is_empty(),
            "Run target policy digest is unknown; refusing this PR operation"
        );
        ensure!(
            run.head.as_deref() == Some(head)
                && run.published_head.as_deref().is_none_or(|ph| ph == head),
            "Run head changed; refresh the original run before retrying"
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
            "This operation requires a pull-request forge target"
        );
        ensure!(
            run.profile_hash == profile.digest(),
            "Target policy changed; refresh the run before retrying"
        );
        ensure!(
            !is_release_branch_name(&profile.branch),
            "Release branch targets cannot use this PR operation"
        );

        let cfg = &self.deps.config;
        ensure!(
            cfg.runtime != RuntimeMode::Remote
                || (cfg.github_write_enabled && cfg.remote_ci_require_checks),
            "Hosted PR actions require GitHub writes and required CI checks"
        );
        ensure!(
            !cfg.land_dry_run,
            "Landing is in dry-run mode. No live PR change was requested."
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

        // Serialize per-PR mutations and delayed reconciliation so concurrent calls never race.
        let _guard = self
            .draft_edit_locks
            .lock((repo.to_ascii_lowercase(), number))
            .await;

        let superseded = db.is_run_superseded(&run.id, run.attempt).await?;
        let held = closing
            && db
                .has_pending_pr_close(repo, i64::try_from(number)?, &run)
                .await?;
        ensure!(
            !superseded || held,
            "Run has been superseded by a newer replacement run"
        );

        // Block repeat writes when a pending/unresolved branch-update intent already exists;
        // perform read-only reconciliation instead of calling GitHub write again.
        if let Some(existing) = db.pending_pr_branch_update(&run.id, run.attempt).await? {
            ensure!(action == Action::Update, "Branch update is pending");
            return match self.reconcile_intent_locked(&existing, false).await? {
                BranchUpdateReconcileOutcome::Confirmed {
                    new_head,
                    is_draft,
                    invalidated_approvals,
                } => Ok(json!({
                    "ok": true,
                    "action": "update_branch",
                    "status": "updated",
                    "confirmed": true,
                    "run_id": run.id,
                    "pr_url": url,
                    "branch": branch,
                    "base": profile.branch,
                    "previous_head": head,
                    "head": new_head,
                    "new_head": new_head,
                    "is_draft": is_draft,
                    "changed": true,
                    "requires_fresh_ci": true,
                    "requires_fresh_review": true,
                    "approvals_invalidated": true,
                    "invalidated_approval_count": invalidated_approvals,
                })),
                BranchUpdateReconcileOutcome::StillPending { reason } => Ok(json!({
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
                    "is_draft": existing.expected_is_draft,
                    "changed": false,
                    "requires_fresh_ci": true,
                    "requires_fresh_review": true,
                    "approvals_invalidated": false,
                    "message": reason,
                })),
                BranchUpdateReconcileOutcome::Unresolved { reason } => bail!("{reason}"),
            };
        }

        let _admission = if closing {
            Some((
                db.land_admission(repo, number)
                    .try_lock_owned()
                    .context("Landing admission in progress")?,
                db.branch_admission(&run.target_id, branch)
                    .try_lock_owned()
                    .context("Branch admission in progress")?,
            ))
        } else {
            None
        };
        let active = db.runs_in_stages(ACTIVE_STAGES).await?;
        let conflicting_owner =
            conflicting_revision_owner(&active, Some(&run.id), &run.target_id, url, branch)
                .is_some();
        ensure!(
            !conflicting_owner || held,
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
            !newer_peer || held,
            "A newer run now owns this PR; use the latest run instead"
        );

        if let Some(entry) = db.latest_land_entry_for_pr(repo, number).await? {
            ensure!(
                !entry.state.is_active(),
                "PR is currently queued in the Land Queue; refusing this PR operation"
            );
            ensure!(
                entry.depends_on_pr.is_none() && entry.stack_base.is_none(),
                "PR is stacked on a pinned parent PR in the Land Queue; refusing this PR operation"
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
            "Run is currently queued in The Pass; refusing this PR operation"
        );

        if let Action::Close { recovery_head } = action {
            let owners = db.read_handle().runs_for_canonical_pr(repo, number).await?;
            // A newer owner blocks all writes by the old run, but cannot
            // inherit or prevent read-only resolution of its durable hold.
            let owns_pr = !superseded
                && !conflicting_owner
                && !newer_peer
                && owners.first().is_some_and(|r| r.id == run.id)
                && !owners.iter().skip(1).any(|r| {
                    r.created == run.created || (!r.is_cancelled() && r.stage == "pr_open")
                });
            ensure!(owns_pr || held, "PR ownership is ambiguous or stale");
            // A separate signed request can identify a changed head only for
            // terminal settlement. It must never authorize a GitHub write.
            if recovery_head.is_some() {
                ensure!(held, "No pending close for this publication");
            }
            let reconcile_only =
                recovery_head.is_some() || (held && (!owns_pr || run.stage == "closed"));
            ensure!(
                run.published_head.as_deref() == Some(head)
                    && number > 0
                    && url
                        .eq_ignore_ascii_case(&format!("https://github.com/{repo}/pull/{number}")),
                "Missing or ambiguous publication identity"
            );
            let verify = |live: &PrBranchUpdateInfo| -> Result<()> {
                ensure!(
                    live.url.eq_ignore_ascii_case(url)
                        && live.number == number
                        && live.is_cross_repository == Some(false)
                        && live.head_ref_name == branch
                        && live.head_ref_oid == recovery_head.unwrap_or(head)
                        && (recovery_head.is_none() || live.state == PullRequestState::Closed)
                        && live.base_ref_name == profile.branch
                        && live.default_branch_name.as_ref() == Some(&profile.branch)
                        && live.state != PullRequestState::Merged
                        && live.auto_merge_enabled == Some(false)
                        && live.in_merge_queue == Some(false),
                    "PR identity, head or landing state does not permit close"
                );
                Ok(())
            };
            let info = self.deps.github.inspect_pr_for_close(repo, number).await?;
            verify(&info)?;
            let current = db
                .read_handle()
                .run_by_id(&run.id)
                .await?
                .context("Run disappeared")?;
            ensure!(
                current.attempt == run.attempt
                    && current.stage == run.stage
                    && !current.is_cancelled()
                    && current.head == run.head
                    && current.published_head == run.published_head
                    && current.published_branch == run.published_branch
                    && current.pr_url == run.pr_url
                    && (reconcile_only || !db.is_run_superseded(&run.id, run.attempt).await?)
                    && db.active_land_conflict(&run.id).await?.is_none()
                    && !db.active_land_queue().await?.iter().any(|e| (e
                        .repository
                        .eq_ignore_ascii_case(repo)
                        && e.pr_number == number)
                        || e.run_id.as_deref() == Some(&run.id)),
                "Run changed or landing is active"
            );
            let open = info.state == PullRequestState::Open;
            ensure!(
                !open || (!reconcile_only && run.stage != "closed"),
                "Cannot write to a retired or superseded PR"
            );
            let fresh = !reconcile_only
                && run.stage != "closed"
                && db
                    .reserve_pr_close(repo.into(), i64::try_from(number)?, run.clone())
                    .await?;
            // GitHub can close the PR between inspections. Once a terminal
            // state is observed, only confirmed receipt settlement can release
            // the hold. Never PATCH a PR already closed by another actor.
            let changed = if open {
                let latest = self.deps.github.inspect_pr_for_close(repo, number).await?;
                let preflight = verify(&latest).and_then(|()| {
                    ensure!(
                        latest.is_draft == info.is_draft,
                        "PR changed during close preparation"
                    );
                    Ok(())
                });
                if let Err(err) = preflight {
                    if fresh && latest.state == PullRequestState::Open {
                        db.release_rejected_close(run.id.clone()).await?;
                    }
                    return Err(err);
                }
                latest.state == PullRequestState::Open
            } else {
                false
            };
            if changed {
                // Preflight awaited network I/O. Recheck mutable policy and ownership
                // before sending the write, retaining the original reservation on uncertainty.
                ensure!(
                    !self.git_paused().await?,
                    "Execution is on hold or the builder is reserved"
                );
                self.require_source_chat(&run.id, &origin).await?;
                let targets = cfg
                    .try_load_registry()
                    .context("Target policy unreadable")?;
                ensure!(
                    targets
                        .targets
                        .get(&run.target_id)
                        .is_some_and(|p| p.digest() == run.profile_hash)
                        && !self.deps.github.is_read_only_for(repo)
                        && db
                            .pending_pr_branch_update(&run.id, run.attempt)
                            .await?
                            .is_none(),
                    "Close authorization changed"
                );
                ensure!(
                    !db.reserve_pr_close(repo.into(), i64::try_from(number)?, run.clone())
                        .await?,
                    "Close reservation changed"
                );
                if let Err(err) = self.deps.github.close_pr(repo, number).await {
                    if fresh && matches!(err.status_code(), Some(401 | 403 | 404 | 422)) {
                        db.release_rejected_close(run.id.clone()).await?;
                    }
                    return Err(err.into());
                }
                let after = self.deps.github.inspect_pr_for_close(repo, number).await?;
                verify(&after)?;
                ensure!(
                    after.state == PullRequestState::Closed && after.is_draft == info.is_draft,
                    "PR close not confirmed"
                );
            }
            let receipt = self
                .deps
                .github
                .fetch_pr_lifecycle(repo, number, time::OffsetDateTime::now_utc())
                .await?;
            ensure!(
                receipt.url.eq_ignore_ascii_case(url)
                    && receipt.repository.eq_ignore_ascii_case(repo)
                    && receipt.number == number
                    && receipt.merged_at.is_none(),
                "Invalid closed PR receipt"
            );
            let closed = receipt.closed_at.context("Missing GitHub closure time")?;
            if recovery_head.is_some() {
                verify(&self.deps.github.inspect_pr_for_close(repo, number).await?)?;
            }
            use order_up_core::format_utc_seconds;
            let delivery = order_up_db::UpsertDeliveryPrRequest {
                issue_ref: run.identifier.clone(),
                repository: repo.into(),
                number: i64::try_from(number)?,
                opened_at: format_utc_seconds(receipt.opened_at),
                merged_at: None,
                closed_at: Some(format_utc_seconds(closed)),
                url: url.into(),
                observed_at: format_utc_seconds(receipt.observed_at),
            };
            if run.stage != "closed" || reconcile_only {
                ensure!(
                    db.settle_owner_close(run.clone(), delivery).await?,
                    "Run changed before reconciliation"
                );
            }
            if let Some(closed_head) = recovery_head {
                return Ok(json!({
                    "ok":true, "action":"reconcile_pr_close", "status":"already_closed",
                    "confirmed":true, "changed":false, "merged":false, "run_id":run.id,
                    "pr_url":url, "branch":branch, "head":head, "closed_head":closed_head
                }));
            }
            return Ok(
                json!({"ok":true,"action":"close_pr","status": if changed { "closed" } else { "already_closed" },"confirmed":true,"changed":changed,"run_id":run.id,"pr_url":url,"branch":branch,"head":head,"merged":false}),
            );
        }
        let info = self
            .deps
            .github
            .inspect_pr_for_branch_update(repo, number)
            .await?;
        let (behind_by, expected_base_oid) =
            check_live_pr_for_branch_update(&info, profile, url, number, branch, head)?;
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

        // Persist pending intent BEFORE invoking GitHub so crashes, restarts, or
        // ambiguous transport errors never permit a duplicate write or stale landing.
        let intent = PendingPrBranchUpdate {
            run_id: run.id.clone(),
            attempt: run.attempt,
            target_id: run.target_id.clone(),
            profile_hash: profile.digest(),
            repository: repo.to_owned(),
            pr_url: url.to_owned(),
            pr_number: number,
            branch: branch.to_owned(),
            base_branch: profile.branch.clone(),
            previous_head: head.to_owned(),
            expected_base_oid,
            expected_is_draft: info.is_draft,
            actor_owner: origin.owner.clone(),
            server_id: origin.server_id.clone(),
            conversation_agent_id: origin.conversation_agent_id.clone(),
            submission_id: origin.submission_id.clone(),
            status: PendingPrBranchUpdateStatus::Pending,
            observed_head: None,
            reason: None,
        };
        db.create_pending_pr_branch_update(intent.clone()).await?;

        match self.deps.github.update_pr_branch(repo, number, head).await {
            Ok(accepted) if accepted.accepted => {}
            Ok(_) => {
                db.clear_pending_pr_branch_update(run.id.clone(), run.attempt)
                    .await?;
                bail!("GitHub did not accept the pull request branch update");
            }
            Err(err) if is_deterministic_write_refusal(&err) => {
                db.clear_pending_pr_branch_update(run.id.clone(), run.attempt)
                    .await?;
                return Err(err.into());
            }
            Err(_) => {
                // Ambiguous transport/timeout/5xx error: GitHub may have accepted the write.
                // Retain the pending intent for read-only reconciliation without retrying.
                let reason = "GitHub update-branch response was ambiguous; awaiting read-only head confirmation".to_owned();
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
                return Ok(json!({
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
                }));
            }
        }

        // GitHub accepted the write (202 Accepted). Attempt immediate read-only confirmation;
        // if not yet visible, retain the persisted pending intent for tick/restart reconciliation.
        match self.reconcile_intent_locked(&intent, true).await? {
            BranchUpdateReconcileOutcome::Confirmed {
                new_head,
                is_draft,
                invalidated_approvals,
            } => Ok(json!({
                "ok": true,
                "action": "update_branch",
                "status": "updated",
                "confirmed": true,
                "run_id": run.id,
                "pr_url": url,
                "branch": branch,
                "base": profile.branch,
                "previous_head": head,
                "head": new_head,
                "new_head": new_head,
                "is_draft": is_draft,
                "changed": true,
                "requires_fresh_ci": true,
                "requires_fresh_review": true,
                "approvals_invalidated": true,
                "invalidated_approval_count": invalidated_approvals,
            })),
            BranchUpdateReconcileOutcome::StillPending { reason } => Ok(json!({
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
            })),
            BranchUpdateReconcileOutcome::Unresolved { reason } => bail!("{reason}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::github::HeadCommitLineage;

    fn sample_fresh_pr(
        head_ref_oid: &str,
        base_ref_oid: &str,
        behind_by: Option<u64>,
        head_commit: Option<HeadCommitLineage>,
    ) -> PrBranchUpdateInfo {
        PrBranchUpdateInfo {
            url: "https://github.com/acme/demo/pull/42".to_owned(),
            number: 42,
            state: PullRequestState::Open,
            is_draft: true,
            is_cross_repository: Some(false),
            default_branch_name: Some("main".to_owned()),
            head_ref_name: "order-up/feat".to_owned(),
            head_ref_oid: head_ref_oid.to_owned(),
            base_ref_name: "main".to_owned(),
            base_ref_oid: Some(base_ref_oid.to_owned()),
            mergeable: "MERGEABLE".to_owned(),
            merge_state_status: "CLEAN".to_owned(),
            behind_by,
            auto_merge_enabled: Some(false),
            in_merge_queue: Some(false),
            all_commits_signed: Some(true),
            head_commit,
        }
    }

    #[test]
    fn commit_incorporates_base_and_prior_head_enforces_exact_ordered_complete_pair() {
        let prev = "1".repeat(40);
        let base = "0".repeat(40);
        let new_head = "2".repeat(40);
        let unpinned_base = "9".repeat(40);
        let extra = "8".repeat(40);

        // Exact valid ordered pair [previous_head, expected_base_oid].
        let valid = sample_fresh_pr(
            &new_head,
            &base,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![prev.clone(), base.clone()],
                total_parent_count: 2,
                parents_has_next_page: false,
            }),
        );
        assert!(commit_incorporates_base_and_prior_head(
            &valid, &prev, &base
        ));

        // Wrong order [expected_base_oid, previous_head] -> rejected.
        let wrong_order = sample_fresh_pr(
            &new_head,
            &base,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![base.clone(), prev.clone()],
                total_parent_count: 2,
                parents_has_next_page: false,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &wrong_order,
            &prev,
            &base
        ));

        // Changed unpinned base (even with behind_by == Some(0) and live base matching) -> rejected.
        let changed_base = sample_fresh_pr(
            &new_head,
            &unpinned_base,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![prev.clone(), unpinned_base.clone()],
                total_parent_count: 2,
                parents_has_next_page: false,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &changed_base,
            &prev,
            &base
        ));

        // Extra parent (3-parent octopus merge) -> rejected.
        let octopus = sample_fresh_pr(
            &new_head,
            &base,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![prev.clone(), base.clone(), extra.clone()],
                total_parent_count: 3,
                parents_has_next_page: false,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &octopus, &prev, &base
        ));

        // Truncated pagination (has_next_page = true) -> rejected.
        let truncated_page = sample_fresh_pr(
            &new_head,
            &base,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![prev.clone(), base.clone()],
                total_parent_count: 2,
                parents_has_next_page: true,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &truncated_page,
            &prev,
            &base
        ));

        // Truncated count (total_parent_count != 2) -> rejected.
        let truncated_count = sample_fresh_pr(
            &new_head,
            &base,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![prev.clone(), base.clone()],
                total_parent_count: 3,
                parents_has_next_page: false,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &truncated_count,
            &prev,
            &base
        ));

        // Missing head_commit metadata -> rejected.
        let missing = sample_fresh_pr(&new_head, &base, Some(0), None);
        assert!(!commit_incorporates_base_and_prior_head(
            &missing, &prev, &base
        ));

        // Mismatched head_commit.oid != head_ref_oid -> rejected.
        let mismatched_oid = sample_fresh_pr(
            &new_head,
            &base,
            Some(0),
            Some(HeadCommitLineage {
                oid: extra.clone(),
                parents: vec![prev.clone(), base.clone()],
                total_parent_count: 2,
                parents_has_next_page: false,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &mismatched_oid,
            &prev,
            &base
        ));

        // Missing second parent (1-parent commit) -> rejected.
        let single_parent = sample_fresh_pr(
            &new_head,
            &base,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![prev.clone()],
                total_parent_count: 1,
                parents_has_next_page: false,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &single_parent,
            &prev,
            &base
        ));

        // Non-distinct parents (previous_head == expected_base_oid) -> rejected.
        let non_distinct = sample_fresh_pr(
            &new_head,
            &prev,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![prev.clone(), prev.clone()],
                total_parent_count: 2,
                parents_has_next_page: false,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &non_distinct,
            &prev,
            &prev
        ));

        // Malformed parent SHA -> rejected.
        let malformed_parent = sample_fresh_pr(
            &new_head,
            &base,
            Some(0),
            Some(HeadCommitLineage {
                oid: new_head.clone(),
                parents: vec![prev.clone(), "A".repeat(40)],
                total_parent_count: 2,
                parents_has_next_page: false,
            }),
        );
        assert!(!commit_incorporates_base_and_prior_head(
            &malformed_parent,
            &prev,
            &base
        ));
    }
}
