//! Enrollment for The Pass. Callers identify a ready run and its exact head.
//! Session identities, decisions, refs and remotes always come from controller data.

use super::auto_bounds::{
    evaluate_auto_merge_bounds_live, record_human_merge_routing, routed_setting_key,
    AutoMergeDecision,
};
use super::Controller;
use crate::{config::ControllerConfig, git_queue, pipeline::PipelineContext};
use anyhow::{bail, ensure, Context, Result};
use order_up_adapters::git::GitOps;
use order_up_adapters::github::{parse_pr_ref, GitHub, LandingPrInfo, PullRequestState};
use order_up_adapters::paseo::{evaluate_verdict, LaunchReviewRequest};
use order_up_core::{
    actor::{permits, Actor},
    config::TargetProfile,
    forge::PrRef,
    git_queue::{
        ApprovalDecision, ApprovalProof, GitEnqueue, GitQueueState, MergeMode, ReviewReceiptProof,
        VerificationIdentity,
    },
    land_queue::LandQueueEntry,
    lessons::{
        run_task_kind, BOOTSTRAP_VERIFICATION_TASK, FRICTION_UPKEEP_TASK, LINT_GRADUATION_TASK,
        POST_STAGING_REVERT_TASK, PR_REVIEW_TASK, TEST_WEEDING_TASK,
    },
    model::RunRow,
    workflow_proposals::WORKFLOW_PROPOSAL_TASK,
};
use order_up_db::{EnqueueLandOutcome, EnqueueLandRequest, OrderUpWriteDb};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, num::NonZeroU64, path::PathBuf};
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

#[derive(Deserialize)]
struct CarriedReviewDetail {
    carried_review_from_head: String,
    prior_review_detail: Option<String>,
}

#[derive(Deserialize)]
struct FreshReviewDetail {
    role: Option<String>,
    coder_session: Option<String>,
    review_session: String,
    #[serde(default)]
    verdict: Value,
}

fn valid_review(detail: &Value, coder: &str, allow_carried: bool) -> Result<()> {
    if detail.get("carried_review_from_head").is_some() {
        let carried: CarriedReviewDetail =
            CarriedReviewDetail::deserialize(detail).context("Invalid carried review detail")?;
        let _ = carried.carried_review_from_head;
        ensure!(
            allow_carried,
            "A fresh review session is required for this head"
        );
        let prior_raw = carried
            .prior_review_detail
            .as_deref()
            .context("Carried review is missing prior_review_detail")?;
        let prior: Value = serde_json::from_str(prior_raw)?;
        return valid_review(&prior, coder, false);
    }
    let fresh: FreshReviewDetail =
        FreshReviewDetail::deserialize(detail).context("Missing review_session")?;
    let session = Uuid::parse_str(&fresh.review_session)?;
    ensure!(
        fresh.role.as_deref() == Some("review")
            && fresh.coder_session.as_deref() == Some(coder)
            && Uuid::parse_str(coder)? != session
            && !session.is_nil(),
        "A fresh review session is required for this head"
    );
    ensure!(
        evaluate_verdict(&fresh.verdict, &[])?.1 == "pass",
        "Review did not pass"
    );
    Ok(())
}

/// Persisted state of a plain-Git source branch publication (`git-publication:*`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawGitPublicationState", into = "RawGitPublicationState")]
enum GitPublicationState {
    Pending { source_ref: String, head: String },
    Pushed { source_ref: String, head: String },
    Failed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGitPublicationState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pushed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed: Option<bool>,
}

impl From<GitPublicationState> for RawGitPublicationState {
    fn from(state: GitPublicationState) -> Self {
        match state {
            GitPublicationState::Pending { source_ref, head } => Self {
                source_ref: Some(source_ref),
                head: Some(head),
                pushed: Some(false),
                failed: None,
            },
            GitPublicationState::Pushed { source_ref, head } => Self {
                source_ref: Some(source_ref),
                head: Some(head),
                pushed: Some(true),
                failed: None,
            },
            GitPublicationState::Failed => Self {
                source_ref: None,
                head: None,
                pushed: None,
                failed: Some(true),
            },
        }
    }
}

impl TryFrom<RawGitPublicationState> for GitPublicationState {
    type Error = String;

    fn try_from(raw: RawGitPublicationState) -> std::result::Result<Self, Self::Error> {
        match (raw.failed, raw.pushed, raw.source_ref, raw.head) {
            (Some(true), None, None, None) => Ok(Self::Failed),
            (None, Some(true), Some(source_ref), Some(head)) => {
                Ok(Self::Pushed { source_ref, head })
            }
            (None, Some(false), Some(source_ref), Some(head)) => {
                Ok(Self::Pending { source_ref, head })
            }
            _ => Err("invalid git publication state".into()),
        }
    }
}

#[derive(Serialize)]
struct GitQueueStatusResponse {
    git_queue: Vec<GitQueueStatusRow>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum EligibleRunState {
    Approval,
    Ready,
}

#[derive(Serialize)]
#[serde(untagged)]
enum GitQueueStatusRow {
    Enqueued {
        id: i64,
        run_id: Option<String>,
        target: String,
        target_ref: String,
        source_ref: String,
        source_head: String,
        state: GitQueueState,
        candidate: Option<String>,
        position: Option<usize>,
        message: Option<String>,
        rebuilds: u32,
    },
    Eligible {
        run_id: String,
        target: String,
        target_ref: String,
        source_ref: String,
        source_head: String,
        state: EligibleRunState,
        can_enqueue: bool,
        can_approve: bool,
    },
}

fn approval_key(run: &RunRow, head: &str) -> String {
    format!("git-approval:{}:{}:{head}", run.id, run.attempt)
}

fn pr_for_repository(url: &str, repository: &str) -> Result<PrRef> {
    let pr = parse_pr_ref(url)?;
    ensure!(
        pr.repo().path().as_str().eq_ignore_ascii_case(repository),
        "PR repository changed"
    );
    Ok(pr)
}

fn is_approval_paseo_excluded_task(run: &RunRow) -> bool {
    matches!(
        run_task_kind(run.task_spec.as_deref()).as_deref(),
        Some(
            BOOTSTRAP_VERIFICATION_TASK
                | FRICTION_UPKEEP_TASK
                | LINT_GRADUATION_TASK
                | TEST_WEEDING_TASK
                | POST_STAGING_REVERT_TASK
                | PR_REVIEW_TASK
                | WORKFLOW_PROPOSAL_TASK
        )
    )
}

fn eligible(run: &RunRow, profile: &TargetProfile) -> bool {
    !run.is_cancelled()
        && !matches!(
            run_task_kind(run.task_spec.as_deref()).as_deref(),
            Some(
                BOOTSTRAP_VERIFICATION_TASK
                    | LINT_GRADUATION_TASK
                    | TEST_WEEDING_TASK
                    | POST_STAGING_REVERT_TASK
                    | WORKFLOW_PROPOSAL_TASK
            )
        )
        && if profile.uses_git_queue() {
            run.stage == "ready"
        } else {
            run.stage == "pr_open"
                && profile.merge.mode != MergeMode::Manual
                && run
                    .pr_url
                    .as_deref()
                    .is_some_and(|url| pr_for_repository(url, &profile.repository).is_ok())
        }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PaseoPrTargetMode {
    Review,
    PersonOnlyApproval,
    /// Read-only verification on draft-only or manual-merge forge targets (`verify_pr`).
    /// Never grants publication, promotion (`publish_pr`), or merge (`merge_pr`) authority.
    ReadOnlyVerify,
}

/// Outcome of enrolling a reviewed PR/commit for landing.
#[derive(Clone, Debug, Eq, PartialEq)]
enum GitEnrollOutcome {
    Enqueued(i64),
    HumanMergeRequired { bound: String, reason: String },
    Skipped,
}

impl GitEnrollOutcome {
    fn id(self) -> Option<i64> {
        match self {
            Self::Enqueued(id) => Some(id),
            Self::HumanMergeRequired { .. } | Self::Skipped => None,
        }
    }

    fn require_enqueued(self) -> Result<i64> {
        match self {
            Self::Enqueued(id) => Ok(id),
            Self::HumanMergeRequired { bound, reason } => {
                let denial = PolicyDenialDetail {
                    code: "policy_bound_human_merge_required",
                    bound,
                    reason,
                    required_actor: "human_owner",
                    next_action: "merge_manually_on_github",
                };
                bail!("{}", denial.format_message());
            }
            Self::Skipped => {
                let denial = PolicyDenialDetail {
                    code: "merge_policy_ineligible",
                    bound: "merge.mode".to_owned(),
                    reason: "Repository merge policy did not enroll this PR for automated landing."
                        .to_owned(),
                    required_actor: "human_owner",
                    next_action: "inspect_pr_status_or_merge_manually",
                };
                bail!("{}", denial.format_message());
            }
        }
    }
}

const MAX_READONLY_REVIEW_RESUMES: i64 = 2;

fn is_readonly_verify_action(action: &str) -> bool {
    matches!(action, "verify_pr" | "retry_pr_review")
}

/// Structured policy denial naming the exact bound, required actor, and next
/// permitted operation for `GET /api/v1/runs/{id}/pr-status`.
#[derive(Clone, Debug, Eq, PartialEq)]
struct PolicyDenialDetail {
    code: &'static str,
    bound: String,
    reason: String,
    required_actor: &'static str,
    next_action: &'static str,
}

// Revision admission creates a different writer, even when the status query
// names the current owner. Only a successful read can establish no conflict.
fn revision_owner_for_status(
    snapshot: order_up_core::Result<Vec<RunRow>>,
    target: &str,
    url: &str,
    branch: &str,
    info: Option<&LandingPrInfo>,
) -> Result<Option<Value>> {
    let runs = snapshot.context("Active revision ownership unavailable")?;
    let prior = info
        .filter(|i| i.state == PullRequestState::Open)
        .and_then(|i| crate::pr_revise::prior_completed_draft_run(&runs, target, url, i));
    Ok(crate::pr_revise::conflicting_revision_owner(
        &runs,
        prior.map(|r| r.id.as_str()),
        target,
        url,
        branch,
    )
    .map(|owner| {
        json!({
            "run_id": owner.id,
            "identifier": owner.identifier,
            "stage": owner.stage,
        })
    }))
}

fn pending_close_denial() -> PolicyDenialDetail {
    PolicyDenialDetail {
        code: "pending_pr_close",
        bound: "pr.close".to_owned(),
        reason: "A pull request close is pending for this run.".to_owned(),
        required_actor: "operator",
        next_action: "reconcile_pr_close",
    }
}

impl PolicyDenialDetail {
    fn format_message(&self) -> String {
        format!(
            "{} [code={}, bound={}, required_actor={}, next_action={}]",
            self.reason, self.code, self.bound, self.required_actor, self.next_action
        )
    }

    fn to_json(&self) -> Value {
        json!({
            "code": self.code,
            "bound": self.bound,
            "reason": self.reason,
            "required_actor": self.required_actor,
            "next_action": self.next_action,
        })
    }
}

fn named_buzz_review_denial<T, E>(
    lookup: std::result::Result<Option<T>, E>,
) -> Option<PolicyDenialDetail> {
    match lookup {
        Ok(None) => None,
        Ok(Some(_)) => Some(PolicyDenialDetail {
            code: "named_buzz_review",
            bound: "buzz.review".to_owned(),
            reason: "Named Buzz review runs require draft publication and cannot use approval-mode Paseo PR promotion or merge."
                .to_owned(),
            required_actor: "human_owner",
            next_action: "review_or_merge_manually_on_github",
        }),
        Err(_) => Some(PolicyDenialDetail {
            code: "buzz_review_lookup_failed",
            bound: "buzz.review".to_owned(),
            reason: "Could not verify named Buzz review binding for this run.".to_owned(),
            required_actor: "operator",
            next_action: "refresh_pr_status",
        }),
    }
}

fn land_queue_lookup_failed_denial() -> PolicyDenialDetail {
    PolicyDenialDetail {
        code: "land_queue_lookup_failed",
        bound: "land_queue".to_owned(),
        reason: "Could not verify land queue state for this PR.".to_owned(),
        required_actor: "operator",
        next_action: "refresh_pr_status",
    }
}

fn land_queue_entries_denial<E>(
    lookup: std::result::Result<Vec<LandQueueEntry>, E>,
    run_id: &str,
    head: &str,
) -> Option<PolicyDenialDetail> {
    let entries = match lookup {
        Ok(entries) => entries,
        Err(_) => return Some(land_queue_lookup_failed_denial()),
    };
    let already_in_land_queue = entries.iter().any(|e| {
        e.state.is_active() || (e.run_id.as_deref() == Some(run_id) && e.queued_head == head)
    });
    if already_in_land_queue {
        Some(PolicyDenialDetail {
            code: "already_in_land_queue",
            bound: "land_queue".to_owned(),
            reason: "This reviewed head is already queued or settled in The Pass.".to_owned(),
            required_actor: "operator",
            next_action: "inspect_land_queue",
        })
    } else {
        None
    }
}

fn is_valid_commit_sha(head: &str) -> bool {
    head.len() == 40 && head.bytes().all(|c| c.is_ascii_hexdigit())
}

fn live_pr_matches_run_head(
    pr: &LandingPrInfo,
    run: &RunRow,
    profile: &TargetProfile,
    url: &str,
    number: u64,
    head: &str,
    expected_draft: bool,
) -> bool {
    pr.state == PullRequestState::Open
        && pr.is_draft == expected_draft
        && pr.number == number
        && pr.is_cross_repository == Some(false)
        && pr.url == url
        && pr.base_ref_name == profile.branch
        && pr.head_ref_oid == head
        && run.published_branch.as_deref() == Some(pr.head_ref_name.as_str())
}

fn explain_target_action_denial(
    action: &str,
    owner: &str,
    profile: &TargetProfile,
) -> PolicyDenialDetail {
    if profile.uses_git_queue() {
        return PolicyDenialDetail {
            code: "git_queue_target",
            bound: "land=fast-forward".to_owned(),
            reason: format!(
                "Action `{action}` is only supported on forge PR targets; `{}` uses a local Git queue.",
                profile.repository
            ),
            required_actor: "operator",
            next_action: "use_git_queue_actions",
        };
    }
    if !profile.auto_open_pr && profile.merge.mode != MergeMode::Review {
        return PolicyDenialDetail {
            code: "draft_only_repository",
            bound: "auto_open_pr=false".to_owned(),
            reason: format!(
                "Action `{action}` is blocked because `{}` is configured as a draft-only repository (auto_open_pr = false).",
                profile.repository
            ),
            required_actor: "human_owner",
            next_action: "promote_or_merge_manually_on_github",
        };
    }
    match profile.merge.mode {
        MergeMode::Manual => PolicyDenialDetail {
            code: "manual_merge_repository",
            bound: "merge.mode=manual".to_owned(),
            reason: format!(
                "Action `{action}` is blocked because `{}` requires manual human merges (merge.mode = manual).",
                profile.repository
            ),
            required_actor: "human_owner",
            next_action: "merge_manually_on_github",
        },
        MergeMode::Approval => {
            if person(owner, profile).is_none() {
                PolicyDenialDetail {
                    code: "owner_approval_required",
                    bound: "merge.approvers".to_owned(),
                    reason: format!(
                        "Action `{action}` is blocked because operator `{owner}` is not an enrolled person approver for `{}`.",
                        profile.repository
                    ),
                    required_actor: "enrolled_approver",
                    next_action: "request_enrolled_approver",
                }
            } else {
                PolicyDenialDetail {
                    code: "approval_policy_not_person_only",
                    bound: "merge.approvers".to_owned(),
                    reason: format!(
                        "Action `{action}` is blocked because `{}` approval policy includes non-person approvers.",
                        profile.repository
                    ),
                    required_actor: "human_owner",
                    next_action: "merge_manually_on_github",
                }
            }
        }
        MergeMode::Review => PolicyDenialDetail {
            code: "unsupported_action",
            bound: "action".to_owned(),
            reason: format!(
                "Action `{action}` is not permitted for `{}`.",
                profile.repository
            ),
            required_actor: "operator",
            next_action: "check_pr_status",
        },
    }
}

fn is_person_only_approval_forge_target(owner: &str, profile: &TargetProfile) -> bool {
    !profile.uses_git_queue()
        && profile.merge.mode == MergeMode::Approval
        && profile.auto_open_pr
        && !profile.merge.approvers.is_empty()
        && profile
            .merge
            .approvers
            .iter()
            .all(|a| matches!(Actor::parse(a), Ok(Actor::Person(_))))
        && person(owner, profile).is_some()
}

fn paseo_pr_target_mode(
    action: &str,
    owner: &str,
    profile: &TargetProfile,
) -> Result<PaseoPrTargetMode> {
    if !profile.uses_git_queue() && profile.merge.mode == MergeMode::Review {
        return Ok(PaseoPrTargetMode::Review);
    }
    if matches!(
        action,
        "publish_pr" | "merge_pr" | "resume_pr" | "verify_pr"
    ) && is_person_only_approval_forge_target(owner, profile)
    {
        return Ok(PaseoPrTargetMode::PersonOnlyApproval);
    }
    if is_readonly_verify_action(action) && !profile.uses_git_queue() {
        return Ok(PaseoPrTargetMode::ReadOnlyVerify);
    }
    bail!(
        "Paseo PR actions require a forge target with review-based merging. {}",
        explain_target_action_denial(action, owner, profile).format_message()
    );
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
    verify_land_policy_proof(db, profile, entry)
        .await
        .map(|_| ())
}

async fn verify_land_policy_proof(
    db: &OrderUpWriteDb,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
) -> Result<Option<GitEnqueue>> {
    ensure!(
        !profile.uses_git_queue(),
        "Target now requires a reviewed Git queue entry"
    );
    if profile.merge.mode == MergeMode::Manual {
        return Ok(None);
    }
    let id = entry.run_id.as_deref().context("Missing reviewed run")?;
    let run = db
        .read_handle()
        .run_by_id(id)
        .await?
        .context("Run removed")?;
    ensure!(
        db.pending_pr_branch_update(&run.id, run.attempt)
            .await?
            .is_none(),
        "A pull request branch update is pending or unresolved for this run; refresh before landing."
    );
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
            && Controller::exact_proof(db, &run, profile, head).await?
                == proof.parse_review_receipt()?,
        "PR authorization changed. Verify and review the new head."
    );
    Ok(Some(proof))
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
    let proof = verify_land_policy_proof(db, profile, entry).await?;
    if profile.merge.active_auto_bounds().is_none() {
        return Ok(());
    }
    let bypass_exclude_paths = proof
        .as_ref()
        .is_some_and(GitEnqueue::has_explicit_human_approval);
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
        bypass_exclude_paths,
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
    let review_receipt =
        serde_json::to_string(&Controller::exact_proof(db, run, profile, head).await?)?;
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
    enroll_pr_with_bounds(config, db, github, git, run, profile, request)
        .await
        .map(GitEnrollOutcome::id)
}

async fn enroll_pr_with_bounds(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    git: &GitOps,
    run: &RunRow,
    profile: &TargetProfile,
    request: GitEnqueue,
) -> Result<GitEnrollOutcome> {
    let url = run.pr_url.as_deref().context("Missing PR")?;
    let pr = pr_for_repository(url, &profile.repository)?;
    let info = github
        .inspect_pr_for_landing(pr.repo().path().as_str(), pr.number())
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
        let bypass_exclude_paths = request.has_explicit_human_approval();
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
            bypass_exclude_paths,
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
                return Ok(GitEnrollOutcome::HumanMergeRequired {
                    bound: bound.to_owned(),
                    reason,
                });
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
            pr_number: pr.number(),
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
            Ok(GitEnrollOutcome::Enqueued(entry.id))
        }
    }
}

impl Controller {
    pub(super) fn git_target(&self, target: &str) -> Option<TargetProfile> {
        self.deps
            .config
            .load_registry()
            .targets
            .get(target)
            .cloned()
    }

    async fn exact_proof(
        db: &OrderUpWriteDb,
        run: &RunRow,
        profile: &TargetProfile,
        head: &str,
    ) -> Result<ReviewReceiptProof> {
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
        let identity: VerificationIdentity = serde_json::from_str(&verified)?;
        let expected_identity = VerificationIdentity {
            base: run.base.clone(),
            fingerprint: run.fingerprint.clone(),
            profile_hash: run.profile_hash.clone(),
            stage_hash: run.stage_hash.clone(),
            target_id: run.target_id.clone(),
            tree: run.tree.clone(),
        };
        ensure!(
            identity == expected_identity,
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
        let attempt = u64::try_from(run.attempt)
            .ok()
            .and_then(NonZeroU64::new)
            .context("Invalid run attempt")?;
        Ok(ReviewReceiptProof {
            run_id: run.id.clone(),
            attempt,
            head: head.to_owned(),
            profile_hash: run.profile_hash.clone(),
            verification: Some(identity),
            detail: Some(detail),
        })
    }

    async fn agent_decision(&self, run: &RunRow, head: &str, actor: &str) -> Result<ApprovalProof> {
        let key = approval_key(run, head);
        if let Some(saved) = self.deps.db.setting_value(&key).await? {
            return Ok(serde_json::from_value(saved)?);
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
        let policy = self
            .deps
            .config
            .load_agent_policy_for_target(&run.target_id);
        ensure!(
            policy.is_enrolled(&definition.provider)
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
        let repo = crate::pipeline::run_work_dir(&self.deps.config.state, &run.id, run.attempt);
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
        let pending = ApprovalProof::pending_agent(
            head,
            actor,
            session,
            request.provider.clone(),
            request.model.clone(),
        );
        self.deps
            .db
            .set_setting(key.clone(), serde_json::to_value(&pending)?)
            .await?;
        let result = self.deps.paseo.launch_structured_review(&request).await?;
        let (_, decision) = evaluate_verdict(&result, &[])?;
        let proof = pending.resolve(decision == "pass", result);
        self.deps
            .db
            .set_setting(key, serde_json::to_value(&proof)?)
            .await?;
        Ok(proof)
    }

    async fn enroll_git(&self, run: &RunRow, head: &str, manual: bool) -> Result<Option<i64>> {
        self.enroll_git_outcome(run, head, manual)
            .await
            .map(GitEnrollOutcome::id)
    }

    async fn enroll_git_outcome(
        &self,
        run: &RunRow,
        head: &str,
        manual: bool,
    ) -> Result<GitEnrollOutcome> {
        ensure!(
            self.deps
                .db
                .pending_pr_branch_update(&run.id, run.attempt)
                .await?
                .is_none(),
            "A pull request branch update is pending or unresolved for this run; refresh before approving or landing."
        );
        let profile = self
            .git_target(&run.target_id)
            .context("Git landing disabled")?;
        let review_proof = Self::exact_proof(&self.deps.db, run, &profile, head).await?;
        let review_receipt = serde_json::to_string(&review_proof)?;
        let (enqueued_by, approval) = match profile.merge.mode {
            MergeMode::Manual if !manual => return Ok(GitEnrollOutcome::Skipped),
            MergeMode::Manual => (
                operator(&self.deps.config.owner).context("Missing operator identity")?,
                None,
            ),
            MergeMode::Review if manual => {
                let actor =
                    operator(&self.deps.config.owner).context("Missing operator identity")?;
                let decision = ApprovalProof::human_approved(actor.clone(), head);
                (actor, Some(serde_json::to_string(&decision)?))
            }
            MergeMode::Review => ("controller".to_owned(), None),
            MergeMode::Approval if manual => {
                let actor = person(&self.deps.config.owner, &profile)
                    .context("Operator is not an enrolled approver")?;
                let decision = ApprovalProof::human_approved(actor.clone(), head);
                (actor, Some(serde_json::to_string(&decision)?))
            }
            MergeMode::Approval => {
                let Some(actor) = profile
                    .merge
                    .approvers
                    .iter()
                    .find(|a| a.starts_with("agent:"))
                else {
                    return Ok(GitEnrollOutcome::Skipped);
                };
                let decision = self.agent_decision(run, head, actor).await?;
                if decision.decision != ApprovalDecision::Approve {
                    return Ok(GitEnrollOutcome::Skipped);
                }
                (actor.clone(), Some(serde_json::to_string(&decision)?))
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
                    == review_proof,
            "Authorization changed while waiting"
        );
        ensure!(
            !self.git_paused().await?,
            "Execution is on hold or the builder is reserved"
        );
        ensure!(
            self.deps
                .db
                .pending_pr_branch_update(&run.id, run.attempt)
                .await?
                .is_none(),
            "A pull request branch update is pending or unresolved for this run; refresh before acting on this PR."
        );
        if let Some(url) = run.pr_url.as_deref() {
            if let Ok(pr_ref) = pr_for_repository(url, &profile.repository) {
                let repo = pr_ref.repo().path().as_str();
                if let Ok(num) = i64::try_from(pr_ref.number()) {
                    ensure!(
                        !self.deps.db.has_pending_pr_close(repo, num, run).await?,
                        "A pull request close is pending for this run; reconcile before acting on this PR."
                    );
                }
            }
        }
        if !profile.uses_git_queue() {
            return self.enroll_pr(run, &profile, request).await;
        }
        let repo = crate::pipeline::run_work_dir(&self.deps.config.state, &run.id, run.attempt);
        let key = format!("git-publication:{}:{}:{head}", run.id, run.attempt);
        let publication: Option<GitPublicationState> = self
            .deps
            .db
            .setting_value(&key)
            .await?
            .map(serde_json::from_value)
            .transpose()?;
        if !manual && matches!(publication, Some(GitPublicationState::Failed)) {
            return Ok(GitEnrollOutcome::Skipped);
        }
        if run.published_branch.is_some()
            || matches!(publication, Some(GitPublicationState::Pushed { .. }))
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
            let pending = GitPublicationState::Pending {
                source_ref: branch.clone(),
                head: head.to_owned(),
            };
            self.deps
                .db
                .set_setting(key.clone(), serde_json::to_value(&pending)?)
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
                    .set_setting(key, serde_json::to_value(GitPublicationState::Failed)?)
                    .await?;
                return Err(err);
            }
            let pushed = GitPublicationState::Pushed {
                source_ref: branch.clone(),
                head: head.to_owned(),
            };
            self.deps
                .db
                .set_setting(key, serde_json::to_value(&pushed)?)
                .await?;
        }
        Ok(GitEnrollOutcome::Enqueued(
            self.deps.db.enqueue_git(request).await?.id,
        ))
    }

    async fn enroll_pr(
        &self,
        run: &RunRow,
        profile: &TargetProfile,
        request: GitEnqueue,
    ) -> Result<GitEnrollOutcome> {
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
        let pr = parse_pr_ref(run.pr_url.as_deref().context("Missing PR")?)?;
        let repo = pr.repo().path().as_str();
        let entries = self
            .deps
            .db
            .read_handle()
            .list_land_queue(Some(repo), Some(pr.number()), None, false, 1)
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
        let pr = parse_pr_ref(url)?;
        let repo = pr.repo().path().as_str();
        let number = pr.number();
        let Some(entry) = self.deps.db.latest_land_entry_for_pr(repo, number).await? else {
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
        ensure!(
            self.deps
                .db
                .pending_pr_branch_update(&run.id, run.attempt)
                .await?
                .is_none(),
            "A pull request branch update is pending or unresolved for this run; refresh before acting on this PR."
        );
        if let Some(url) = run.pr_url.as_deref() {
            if let Ok(pr_ref) = pr_for_repository(url, &profile.repository) {
                let repo = pr_ref.repo().path().as_str();
                if let Ok(num) = i64::try_from(pr_ref.number()) {
                    ensure!(
                        !self.deps.db.has_pending_pr_close(repo, num, run).await?,
                        "A pull request close is pending for this run; reconcile before acting on this PR."
                    );
                }
            }
        }
        let used = recovery::recovery_requests(&self.deps.db, entry.id).await;
        ensure!(
            used < recovery::MAX_RECOVERY_REQUESTS,
            "Recovery limit reached ({used} of {}). A person must inspect the PR and queue it again.",
            recovery::MAX_RECOVERY_REQUESTS
        );
        let info = self
            .deps
            .github
            .inspect_pr_for_landing(repo, number)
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
            let current = self.deps.db.latest_land_entry_for_pr(repo, number).await?;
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

    /// Paseo may request work on an existing reviewed target. On person-only
    /// approval forge targets, explicit owner-directed `merge_pr` records human
    /// approval as `person:<owner>` while unattended auto-merge stays disabled.
    pub(super) async fn rpc_paseo_pr(
        &self,
        action: &str,
        req: &crate::rpc::PaseoPrRpcRequest,
        origin: Option<crate::paseo_origin::VerifiedPaseoOrigin>,
    ) -> Result<Value> {
        let head = req.head.as_str();
        if req.run_id.is_empty() {
            bail!("Missing required field `run_id`");
        }
        if head.is_empty() {
            bail!("Missing required field `head`");
        }
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(&req.run_id)
            .await?
            .context("Run not found")?;
        // Keep the nested PR workflow out of the shared RPC future's stack frame.
        Box::pin(self.apply_pr_action(action, run, head, origin)).await
    }

    pub(super) async fn apply_pr_action(
        &self,
        action: &str,
        run: RunRow,
        head: &str,
        origin: Option<crate::paseo_origin::VerifiedPaseoOrigin>,
    ) -> Result<Value> {
        ensure!(
            head.len() == 40 && head.bytes().all(|c| c.is_ascii_hexdigit()),
            "Provide the full commit SHA"
        );
        let profile = self
            .git_target(&run.target_id)
            .context("Target not enrolled")?;
        let target_mode = paseo_pr_target_mode(action, &self.deps.config.owner, &profile)?;
        let readonly_verify = is_readonly_verify_action(action);
        ensure!(
            run.head.as_deref() == Some(head)
                && !run.is_cancelled()
                && run.profile_hash == profile.digest(),
            "Run, policy or source head changed"
        );
        if target_mode == PaseoPrTargetMode::PersonOnlyApproval && !readonly_verify {
            ensure!(
                !is_approval_paseo_excluded_task(&run),
                "Draft-only or review-only runs cannot use approval-mode Paseo PR actions"
            );
        }
        let cfg = &self.deps.config;
        if cfg.runtime == order_up_core::config::RuntimeMode::Remote && !readonly_verify {
            ensure!(
                cfg.github_write_enabled && cfg.remote_ci_require_checks,
                "Hosted PR actions require GitHub writes and required CI checks"
            );
        }
        ensure!(
            !self.git_paused().await?,
            "Execution is on hold or the builder is reserved"
        );
        ensure!(
            self.deps
                .db
                .pending_pr_branch_update(&run.id, run.attempt)
                .await?
                .is_none(),
            "A pull request branch update is pending or unresolved for this run; refresh before acting on this PR."
        );
        if let Some(url) = run.pr_url.as_deref() {
            if let Ok(pr_ref) = pr_for_repository(url, &profile.repository) {
                self.require_pr_not_closing(&run, &pr_ref).await?;
            }
        }
        match (target_mode, action) {
            (PaseoPrTargetMode::Review, "publish_pr") if run.stage != "pr_open" => {
                self.buzz_intake().require_review(&run.id, head).await?;
                let message = self.deps.db.queue_publish(run.id, head.to_owned()).await?;
                Ok(json!({"message":message,"status":"publication_queued","head":head}))
            }
            (PaseoPrTargetMode::PersonOnlyApproval, "publish_pr") if run.stage != "pr_open" => {
                bail!(
                    "Approval targets cannot start new publication via publish_pr; only an existing reviewed draft PR in pr_open can be promoted"
                );
            }
            (PaseoPrTargetMode::Review, "merge_pr") => {
                ensure!(
                    !cfg.land_dry_run,
                    "Landing is in dry-run mode. No live merge was requested."
                );
                if let Some(recovered) = self.recover_dequeued_landing(&run, &profile, head).await?
                {
                    return Ok(recovered);
                }
                let id = self
                    .enroll_git_outcome(&run, head, true)
                    .await?
                    .require_enqueued()?;
                Ok(json!({"status":"queued","id":id,"head":head,"pr_url":run.pr_url}))
            }
            (PaseoPrTargetMode::PersonOnlyApproval, "merge_pr") => {
                self.approve_and_enqueue_pr(&run, &profile, head).await
            }
            (_, "retry_pr_review") => {
                let url = run
                    .pr_url
                    .as_deref()
                    .context("Use the original run with an existing PR")?;
                let pr_ref = pr_for_repository(url, &profile.repository)?;
                let repo = pr_ref.repo().path().as_str();
                let number = pr_ref.number();
                let _guard = self
                    .draft_edit_locks
                    .lock((repo.to_ascii_lowercase(), number))
                    .await;
                self.require_pr_not_closing(&run, &pr_ref).await?;
                let pr = self
                    .deps
                    .github
                    .inspect_pr_for_landing(repo, number)
                    .await?;
                ensure!(
                    pr.state == PullRequestState::Open
                        && pr.number == number
                        && pr.url == url
                        && pr.head_ref_oid == head,
                    "PR is closed or head changed from `{head}`. Queue a fresh read-only review for the new head."
                );
                let observer = origin.map(|o| order_up_db::paseo_threads::ResumeObserver {
                    owner: o.owner,
                    server_id: o.server_id,
                    agent_id: o.conversation_agent_id,
                });
                self.deps
                    .db
                    .resume_readonly_pr_review(run, observer, MAX_READONLY_REVIEW_RESUMES)
                    .await?;
                Ok(json!({
                    "status": "review_queued",
                    "read_only": true,
                    "head": head,
                    "pr_url": pr.url
                }))
            }
            (_, "publish_pr" | "resume_pr" | "verify_pr") => {
                let url = run
                    .pr_url
                    .as_deref()
                    .context("Use the original run with an existing draft PR")?;
                let pr_ref = pr_for_repository(url, &profile.repository)?;
                let repo = pr_ref.repo().path().as_str();
                let number = pr_ref.number();
                let _guard = self
                    .draft_edit_locks
                    .lock((repo.to_ascii_lowercase(), number))
                    .await;
                // A close can finish ambiguously while this action waits for the lock.
                self.require_pr_not_closing(&run, &pr_ref).await?;
                let pr = self
                    .deps
                    .github
                    .inspect_pr_for_landing(repo, number)
                    .await?;
                ensure!(
                    live_pr_matches_run_head(&pr, &run, &profile, url, number, head, true),
                    "Draft, branch or commit changed. Refresh the original run."
                );
                if action == "publish_pr" {
                    ensure!(
                        target_mode != PaseoPrTargetMode::ReadOnlyVerify,
                        "Draft-only or manual-merge targets cannot promote PRs via publish_pr"
                    );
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
                    if target_mode == PaseoPrTargetMode::PersonOnlyApproval {
                        let current_registry = self
                            .deps
                            .config
                            .try_load_registry()
                            .context("Target policy unreadable before promotion")?;
                        let current_profile = current_registry
                            .targets
                            .get(&run.target_id)
                            .context("Target removed before promotion")?;
                        ensure!(
                            is_person_only_approval_forge_target(
                                &self.deps.config.owner,
                                current_profile,
                            ) && current_profile.digest() == profile.digest()
                                && run.profile_hash == current_profile.digest()
                                && eligible(&run, current_profile)
                                && !is_approval_paseo_excluded_task(&run)
                                && self.deps.db.buzz_review(&run.id).await?.is_none(),
                            "Target policy changed or is no longer eligible before promotion"
                        );
                    }
                    self.require_pr_not_closing(&run, &pr_ref).await?;
                    self.deps.github.mark_pr_ready(repo, number, head).await?;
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
                self.check_resume_issue(&run)
                    .await
                    .map_err(|d| anyhow::anyhow!(d.reason))?;
                let observer = origin.map(|o| order_up_db::paseo_threads::ResumeObserver {
                    owner: o.owner,
                    server_id: o.server_id,
                    agent_id: o.conversation_agent_id,
                });
                if readonly_verify {
                    self.deps.db.verify_retained_pr(run, observer).await?;
                } else {
                    self.deps.db.resume_pr_verification(run, observer).await?;
                }
                Ok(json!({"status":"verification_queued","head":head,"pr_url":pr.url}))
            }
            _ => bail!("Unsupported PR action"),
        }
    }

    async fn require_pr_not_closing(&self, run: &RunRow, pr: &PrRef) -> Result<()> {
        ensure!(
            !self
                .deps
                .db
                .pr_action_blocked_by_close(pr.repo().path().as_str(), pr.number(), run)
                .await?,
            "A pull request close is pending for this run; reconcile before acting on this PR."
        );
        Ok(())
    }

    async fn check_resume_issue(&self, run: &RunRow) -> Result<(), PolicyDenialDetail> {
        if run.issue_id <= 0 {
            return Ok(());
        }
        let (code, reason, next_action) = match self.deps.tracker.issue(run.issue_id, None).await {
            Ok(issue) if super::issue_fingerprint(&issue) == run.fingerprint => return Ok(()),
            Ok(_) => (
                "issue_changed",
                "The task changed. Queue a new run.",
                "enqueue_fresh_run",
            ),
            Err(_) => (
                "issue_unavailable",
                "Cannot confirm the current task. Refresh before resuming.",
                "refresh_pr_status",
            ),
        };
        Err(PolicyDenialDetail {
            code,
            bound: "run.fingerprint".to_owned(),
            reason: reason.to_owned(),
            required_actor: "operator",
            next_action,
        })
    }

    async fn approve_and_enqueue_pr(
        &self,
        run: &RunRow,
        profile: &TargetProfile,
        head: &str,
    ) -> Result<Value> {
        ensure!(
            !self.deps.config.land_dry_run,
            "Landing is in dry-run mode. No live merge was requested."
        );
        ensure!(
            !is_approval_paseo_excluded_task(run),
            "Draft-only or review-only runs cannot use approval-mode Paseo PR actions"
        );
        Self::exact_proof(&self.deps.db, run, profile, head).await?;
        let url = run
            .pr_url
            .as_deref()
            .context("Use the original run with an existing PR")?;
        let pr_ref = pr_for_repository(url, &profile.repository)?;
        let repo = pr_ref.repo().path().as_str();
        let number = pr_ref.number();

        let verify_policy_non_drift = || -> Result<(TargetProfile, String)> {
            let current_registry = self
                .deps
                .config
                .try_load_registry()
                .context("Target policy unreadable before approval")?;
            let current_profile = current_registry
                .targets
                .get(&run.target_id)
                .context("Target removed before approval")?;
            ensure!(
                is_person_only_approval_forge_target(&self.deps.config.owner, current_profile)
                    && current_profile.digest() == profile.digest()
                    && run.profile_hash == current_profile.digest()
                    && eligible(run, current_profile)
                    && !is_approval_paseo_excluded_task(run),
                "Target policy changed or is no longer eligible before approval"
            );
            let actor = person(&self.deps.config.owner, current_profile)
                .context("Operator is not an enrolled approver")?;
            Ok((current_profile.clone(), actor))
        };

        let (current_profile, _actor) = verify_policy_non_drift()?;
        ensure!(
            !self.git_paused().await?,
            "Execution is on hold or the builder is reserved"
        );

        if let Some(entry) = self.deps.db.latest_land_entry_for_pr(repo, number).await? {
            if entry.run_id.as_deref() == Some(run.id.as_str())
                && entry.queued_head == head
                && entry.state == order_up_core::land_queue::LandQueueState::Dequeued
            {
                if let Some(recovered) = self
                    .recover_dequeued_landing(run, &current_profile, head)
                    .await?
                {
                    return Ok(recovered);
                }
            }
        }

        let pr = self
            .deps
            .github
            .inspect_pr_for_landing(repo, number)
            .await?;
        ensure!(
            pr.state == PullRequestState::Open
                && pr.number == number
                && pr.is_cross_repository == Some(false)
                && pr.url == url
                && pr.base_ref_name == current_profile.branch
                && run.published_branch.as_deref() == Some(pr.head_ref_name.as_str()),
            "PR is not open, same-repository, and on the reviewed branch and target."
        );
        ensure!(
            pr.head_ref_oid == head,
            "PR head changed from the reviewed commit. Verify and review the current head before approving."
        );
        ensure!(
            !pr.is_draft,
            "PR is still a draft. Promote it with publish_pr before requesting human approval."
        );

        let entries = self
            .deps
            .db
            .read_handle()
            .list_land_queue(Some(repo), Some(number), None, false, 1)
            .await?;
        let already_in_land_queue = entries.iter().any(|e| {
            e.state.is_active()
                || (e.run_id.as_deref() == Some(run.id.as_str()) && e.queued_head == head)
        });
        ensure!(
            !already_in_land_queue,
            "This reviewed head is already queued or settled in The Pass. Inspect the Land Queue for its status."
        );

        let (_current_profile, actor) = verify_policy_non_drift()?;
        ensure!(
            self.deps.db.buzz_review(&run.id).await?.is_none(),
            "named review requires draft publication"
        );
        ensure!(
            !self.git_paused().await?,
            "Execution is on hold or the builder is reserved"
        );

        let id = self
            .enroll_git_outcome(run, head, true)
            .await?
            .require_enqueued()?;
        Ok(json!({
            "status": "queued",
            "id": id,
            "head": head,
            "pr_url": pr.url,
            "approved_by": actor
        }))
    }

    /// Authoritative, read-only PR status and action-specific policy evaluation for `run_pr`.
    /// Every entry in `permitted_actions` is gated by the same preconditions enforced by
    /// `apply_pr_action`, `approve_and_enqueue_pr`, and `resume_pr_verification`.
    pub(super) async fn rpc_pr_status(&self, run_id: &str) -> Result<Value> {
        ensure!(!run_id.trim().is_empty(), "Missing required field `run_id`");
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(run_id)
            .await?
            .context("Run not found")?;
        let observed_at = order_up_core::format_utc_seconds(self.deps.db.now());
        let profile = self.git_target(&run.target_id);
        let owner = &self.deps.config.owner;

        let mut permitted_actions: Vec<&'static str> = Vec::new();
        let mut denied_actions = serde_json::Map::new();

        let (pr_meta, pr_ref_parsed, land_entry_lookup, active_writer, github_status) =
            match (profile.as_ref(), run.pr_url.as_deref()) {
                (Some(prof), Some(url)) => match pr_for_repository(url, &prof.repository) {
                    Ok(pr_ref) => {
                        let repo = pr_ref.repo().path().as_str();
                        let number = pr_ref.number();
                        let gh = match self.deps.github.inspect_pr_for_landing(repo, number).await {
                            Ok(info) if info.number == number && info.url == url => {
                                (Some(info), "ok")
                            }
                            Ok(_) => (None, "identity_mismatch"),
                            Err(_) => (None, "unavailable"),
                        };
                        let lq = self
                            .deps
                            .db
                            .latest_land_entry_for_pr(repo, number)
                            .await
                            .map_err(|_| ());
                        let branch =
                            gh.0.as_ref()
                                .map(|i| i.head_ref_name.as_str())
                                .or(run.published_branch.as_deref())
                                .unwrap_or("");
                        let conflict = revision_owner_for_status(
                            self.deps
                                .db
                                .runs_in_stages(order_up_db::ACTIVE_STAGES)
                                .await,
                            &run.target_id,
                            url,
                            branch,
                            gh.0.as_ref(),
                        )?;
                        (gh.0, Some(pr_ref), lq, conflict, gh.1)
                    }
                    Err(_) => (None, None, Ok(None), None, "repository_mismatch"),
                },
                (Some(_), None) => (None, None, Ok(None), None, "no_pr"),
                (None, _) => (None, None, Ok(None), None, "target_not_enrolled"),
            };

        let expected_head = run.head.as_deref();
        let observed_head = pr_meta.as_ref().map(|i| i.head_ref_oid.as_str());
        let head_matches = match (expected_head, observed_head) {
            (Some(exp), Some(obs)) => Value::Bool(exp == obs),
            _ => Value::Null,
        };

        let routed_key = run.head.as_deref().map(|h| routed_setting_key(&run.id, h));
        let routed_bound: Option<Value> = match routed_key {
            Some(ref k) => self.deps.db.setting_value(k).await.ok().flatten(),
            None => None,
        };

        if let Some(ref prof) = profile {
            let cfg = &self.deps.config;
            let remote_writes_blocked = cfg.runtime == order_up_core::config::RuntimeMode::Remote
                && !(cfg.github_write_enabled && cfg.remote_ci_require_checks);
            let paused = self.git_paused().await.unwrap_or(true);
            let pending_branch_update = self
                .deps
                .db
                .pending_pr_branch_update(&run.id, run.attempt)
                .await
                .map(|v| v.is_some())
                .unwrap_or(true);
            let pending_pr_close = match pr_ref_parsed.as_ref() {
                Some(pr_ref) => self.require_pr_not_closing(&run, pr_ref).await.is_err(),
                None => false,
            };

            // Evaluate `revise_draft` capability.
            if pending_pr_close {
                denied_actions.insert("revise_draft".to_owned(), pending_close_denial().to_json());
            } else if let Some(ref conflict) = active_writer {
                denied_actions.insert(
                    "revise_draft".to_owned(),
                    PolicyDenialDetail {
                        code: "active_writer_conflict",
                        bound: "revision.lease".to_owned(),
                        reason: format!(
                            "An active run ({}) currently owns this PR.",
                            conflict["identifier"].as_str().unwrap_or("unknown")
                        ),
                        required_actor: "operator",
                        next_action: "wait_for_active_writer",
                    }
                    .to_json(),
                );
            } else if let Some(ref info) = pr_meta {
                match crate::pr_revise::check_revisable_pr(
                    info,
                    &prof.repository,
                    &prof.branch,
                    pr_ref_parsed
                        .as_ref()
                        .context("Missing PR identity")?
                        .number(),
                ) {
                    Ok(()) => permitted_actions.push("revise_draft"),
                    Err(reason) => {
                        denied_actions.insert(
                            "revise_draft".to_owned(),
                            PolicyDenialDetail {
                                code: "pr_not_revisable",
                                bound: "pr_revise".to_owned(),
                                reason,
                                required_actor: "operator",
                                next_action: "enqueue_fresh_run",
                            }
                            .to_json(),
                        );
                    }
                }
            }

            // Evaluate `resume_pr` and `verify_pr` first so `publish_pr` / `merge_pr`
            // denials can recommend `resume_pr` when and only when it is permitted.
            // Both actions must use a single snapshot of the current tracker issue.
            let recovery_check = tokio::sync::OnceCell::new();
            let resume_denial = self
                .evaluate_review_recovery_eligibility(
                    "resume_pr",
                    &run,
                    prof,
                    owner,
                    pr_meta.as_ref(),
                    pr_ref_parsed.as_ref(),
                    github_status,
                    remote_writes_blocked,
                    paused,
                    pending_branch_update,
                    pending_pr_close,
                    &recovery_check,
                )
                .await;
            let resume_permitted = match resume_denial {
                None => {
                    permitted_actions.push("resume_pr");
                    true
                }
                Some(denial) => {
                    denied_actions.insert("resume_pr".to_owned(), denial.to_json());
                    false
                }
            };

            let verify_denial = self
                .evaluate_review_recovery_eligibility(
                    "verify_pr",
                    &run,
                    prof,
                    owner,
                    pr_meta.as_ref(),
                    pr_ref_parsed.as_ref(),
                    github_status,
                    false,
                    paused,
                    pending_branch_update,
                    pending_pr_close,
                    &recovery_check,
                )
                .await;
            match verify_denial {
                None => permitted_actions.push("verify_pr"),
                Some(denial) => {
                    denied_actions.insert("verify_pr".to_owned(), denial.to_json());
                }
            }

            if run_task_kind(run.task_spec.as_deref()).as_deref() == Some(PR_REVIEW_TASK) {
                let denial = self
                    .evaluate_review_recovery_eligibility(
                        "retry_pr_review",
                        &run,
                        prof,
                        owner,
                        pr_meta.as_ref(),
                        pr_ref_parsed.as_ref(),
                        github_status,
                        false,
                        paused,
                        pending_branch_update,
                        pending_pr_close,
                        &recovery_check,
                    )
                    .await;
                match denial {
                    None => permitted_actions.push("retry_pr_review"),
                    Some(detail) => {
                        denied_actions.insert("retry_pr_review".to_owned(), detail.to_json());
                    }
                }
            }

            let buzz_review_denial =
                named_buzz_review_denial(self.deps.db.buzz_review(&run.id).await);

            let publish_denial = self
                .evaluate_publish_pr_eligibility(
                    &run,
                    prof,
                    owner,
                    pr_meta.as_ref(),
                    pr_ref_parsed.as_ref(),
                    github_status,
                    buzz_review_denial.as_ref(),
                    remote_writes_blocked,
                    paused,
                    pending_branch_update,
                    pending_pr_close,
                    resume_permitted,
                )
                .await;
            let publish_permitted = match publish_denial {
                None => {
                    permitted_actions.push("publish_pr");
                    true
                }
                Some(denial) => {
                    denied_actions.insert("publish_pr".to_owned(), denial.to_json());
                    false
                }
            };

            let land_entry_ref = land_entry_lookup
                .as_ref()
                .map(|entry| entry.as_ref())
                .map_err(|_| ());
            let merge_denial = self
                .evaluate_merge_pr_eligibility(
                    &run,
                    prof,
                    owner,
                    pr_meta.as_ref(),
                    pr_ref_parsed.as_ref(),
                    land_entry_ref,
                    github_status,
                    buzz_review_denial.as_ref(),
                    routed_bound.as_ref(),
                    remote_writes_blocked,
                    paused,
                    pending_branch_update,
                    pending_pr_close,
                    publish_permitted,
                    resume_permitted,
                )
                .await;
            match merge_denial {
                None => permitted_actions.push("merge_pr"),
                Some(denial) => {
                    denied_actions.insert("merge_pr".to_owned(), denial.to_json());
                }
            }
        }

        let repository_policy = profile.as_ref().map(|p| {
            json!({
                "repository": p.repository,
                "branch": p.branch,
                "merge_mode": format!("{:?}", p.merge.mode).to_ascii_lowercase(),
                "auto_open_pr": p.auto_open_pr,
                "draft_only": !p.auto_open_pr || p.merge.mode == MergeMode::Manual,
                "uses_git_queue": p.uses_git_queue(),
                "approvers": p.merge.approvers,
                "auto_bounds_enabled": p.merge.active_auto_bounds().is_some(),
                "post_review_comment": p.post_review_comment,
            })
        });

        let pr_section = match pr_meta {
            Some(ref info) => json!({
                "number": info.number,
                "url": info.url,
                "state": info.state.as_str().to_ascii_lowercase(),
                "draft": info.is_draft,
                "head_branch": info.head_ref_name,
                "observed_head": info.head_ref_oid,
                "expected_head": expected_head,
                "head_matches": head_matches,
                "base_branch": info.base_ref_name,
                "mergeable": info.mergeable,
                "merge_state_status": info.merge_state_status,
                "review_decision": info.review_decision,
                "checks": {
                    "passed": info.checks.passed,
                    "pending": info.checks.pending,
                    "failed": info.checks.failed,
                },
                "all_commits_signed": info.all_commits_signed,
                "unresolved_review_threads": info.unresolved_review_threads,
            }),
            None => Value::Null,
        };

        let land_queue_section = land_entry_lookup.ok().flatten().map(|e| {
            json!({
                "id": e.id,
                "state": e.state.as_str(),
                "queued_head": e.queued_head,
                "reason": e.reason,
            })
        });

        Ok(json!({
            "id": run.id,
            "identifier": run.identifier,
            "attempt": run.attempt,
            "stage": run.stage,
            "head": run.head,
            "pr_url": run.pr_url,
            "target_id": run.target_id,
            "repository": profile.as_ref().map(|p| p.repository.as_str()),
            "published_branch": run.published_branch,
            "github_status": github_status,
            "pr": pr_section,
            "land_queue": land_queue_section,
            "repository_policy": repository_policy,
            "active_revision_owner": active_writer,
            "auto_merge_routing": routed_bound,
            "permitted_actions": permitted_actions,
            "denied_actions": denied_actions,
            "observed_at": observed_at,
            "source": "controller",
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_common_pr_action_guards(
        action: &str,
        run: &RunRow,
        profile: &TargetProfile,
        owner: &str,
        remote_writes_blocked: bool,
        paused: bool,
        pending_branch_update: bool,
        pending_pr_close: bool,
    ) -> std::result::Result<(PaseoPrTargetMode, String), PolicyDenialDetail> {
        let mode = paseo_pr_target_mode(action, owner, profile)
            .map_err(|_| explain_target_action_denial(action, owner, profile))?;
        if run.is_cancelled() {
            return Err(PolicyDenialDetail {
                code: "run_cancelled",
                bound: "run.cancel".to_owned(),
                reason: "Run was cancelled.".to_owned(),
                required_actor: "operator",
                next_action: "enqueue_new_run",
            });
        }
        let Some(head) = run.head.as_deref().filter(|h| is_valid_commit_sha(h)) else {
            return Err(PolicyDenialDetail {
                code: "missing_head",
                bound: "run.head".to_owned(),
                reason: "Run does not have a valid 40-hex candidate commit SHA.".to_owned(),
                required_actor: "operator",
                next_action: "check_pr_status",
            });
        };
        if run.profile_hash != profile.digest() {
            return Err(PolicyDenialDetail {
                code: "policy_changed",
                bound: "run.profile_hash".to_owned(),
                reason: "Target policy changed since this run was created.".to_owned(),
                required_actor: "operator",
                next_action: "enqueue_new_run",
            });
        }
        if mode == PaseoPrTargetMode::PersonOnlyApproval
            && !is_readonly_verify_action(action)
            && is_approval_paseo_excluded_task(run)
        {
            return Err(PolicyDenialDetail {
                code: "draft_only_task",
                bound: "task.kind".to_owned(),
                reason: "Draft-only or review-only runs cannot use approval-mode Paseo PR actions."
                    .to_owned(),
                required_actor: "human_owner",
                next_action: "review_or_merge_manually_on_github",
            });
        }
        if remote_writes_blocked {
            return Err(PolicyDenialDetail {
                code: "hosted_writes_disabled",
                bound: "runtime.github_write_enabled".to_owned(),
                reason: "Hosted PR actions require GitHub writes and required CI checks."
                    .to_owned(),
                required_actor: "operator",
                next_action: "check_controller_config",
            });
        }
        if paused {
            return Err(PolicyDenialDetail {
                code: "execution_paused",
                bound: "controller.paused".to_owned(),
                reason: "Execution is on hold or the builder is reserved.".to_owned(),
                required_actor: "operator",
                next_action: "resume_execution_hold",
            });
        }
        if pending_branch_update {
            return Err(PolicyDenialDetail {
                code: "pending_branch_update",
                bound: "pr.update_branch".to_owned(),
                reason: "A pull request branch update is pending or unresolved for this run."
                    .to_owned(),
                required_actor: "operator",
                next_action: "refresh_pr_status",
            });
        }
        if pending_pr_close {
            return Err(pending_close_denial());
        }
        Ok((mode, head.to_owned()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_review_recovery_eligibility(
        &self,
        action: &str,
        run: &RunRow,
        profile: &TargetProfile,
        owner: &str,
        pr_meta: Option<&LandingPrInfo>,
        pr_ref: Option<&PrRef>,
        github_status: &str,
        remote_writes_blocked: bool,
        paused: bool,
        pending_branch_update: bool,
        pending_pr_close: bool,
        recovery_check: &tokio::sync::OnceCell<Option<PolicyDenialDetail>>,
    ) -> Option<PolicyDenialDetail> {
        let (_mode, head) = match Self::evaluate_common_pr_action_guards(
            action,
            run,
            profile,
            owner,
            remote_writes_blocked,
            paused,
            pending_branch_update,
            pending_pr_close,
        ) {
            Ok(v) => v,
            Err(denial) => return Some(denial),
        };
        let (Some(url), Some(pr_ref)) = (run.pr_url.as_deref(), pr_ref) else {
            return Some(PolicyDenialDetail {
                code: "missing_draft_pr",
                bound: "run.pr_url".to_owned(),
                reason: "Use the original run with an existing draft PR.".to_owned(),
                required_actor: "operator",
                next_action: "check_pr_status",
            });
        };
        let Some(pr) = pr_meta else {
            return Some(PolicyDenialDetail {
                code: "github_unavailable",
                bound: "github.status".to_owned(),
                reason: format!("Live GitHub PR status is unavailable ({github_status})."),
                required_actor: "operator",
                next_action: "refresh_pr_status",
            });
        };
        if action == "retry_pr_review" {
            // Standalone reviews can target a non-draft or a contributor branch.
            if pr.state == PullRequestState::Open
                && pr.number == pr_ref.number()
                && pr.url == url
                && pr.head_ref_oid == head
                && self
                    .deps
                    .db
                    .check_readonly_review_retry(run, MAX_READONLY_REVIEW_RESUMES)
                    .await
                    .is_ok()
            {
                return None;
            }
            return Some(PolicyDenialDetail {
                code: "review_retry_ineligible",
                bound: "run.pr_review".to_owned(),
                reason: "An interrupted review on this exact open PR head with retry budget is required.".to_owned(),
                required_actor: "operator",
                next_action: "check_pr_status",
            });
        }
        if !live_pr_matches_run_head(pr, run, profile, url, pr_ref.number(), &head, true) {
            return Some(PolicyDenialDetail {
                code: "draft_or_head_changed",
                bound: "pr.head".to_owned(),
                reason: "Draft, branch or commit changed. Refresh the original run.".to_owned(),
                required_actor: "operator",
                next_action: "enqueue_fresh_run",
            });
        }
        recovery_check
            .get_or_init(|| async {
                if let Err(err) = self.deps.db.check_pr_resume_eligibility(run).await {
                    return Some(PolicyDenialDetail {
                        code: "resume_ineligible",
                        bound: "run.review_recovery".to_owned(),
                        reason: err.to_string(),
                        required_actor: "operator",
                        next_action: "check_pr_status",
                    });
                }
                self.check_resume_issue(run).await.err()
            })
            .await
            .clone()
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_publish_pr_eligibility(
        &self,
        run: &RunRow,
        profile: &TargetProfile,
        owner: &str,
        pr_meta: Option<&LandingPrInfo>,
        pr_ref: Option<&PrRef>,
        github_status: &str,
        buzz_review_denial: Option<&PolicyDenialDetail>,
        remote_writes_blocked: bool,
        paused: bool,
        pending_branch_update: bool,
        pending_pr_close: bool,
        resume_permitted: bool,
    ) -> Option<PolicyDenialDetail> {
        let (mode, head) = match Self::evaluate_common_pr_action_guards(
            "publish_pr",
            run,
            profile,
            owner,
            remote_writes_blocked,
            paused,
            pending_branch_update,
            pending_pr_close,
        ) {
            Ok(v) => v,
            Err(denial) => return Some(denial),
        };
        if mode == PaseoPrTargetMode::PersonOnlyApproval {
            if let Some(denial) = buzz_review_denial {
                return Some(denial.clone());
            }
        }
        let next_if_resumable = if resume_permitted {
            "resume_pr"
        } else {
            "enqueue_fresh_run"
        };

        if run.stage != "pr_open" {
            if mode == PaseoPrTargetMode::PersonOnlyApproval {
                return Some(PolicyDenialDetail {
                    code: "stage_not_pr_open",
                    bound: "run.stage".to_owned(),
                    reason: format!(
                        "Approval targets cannot promote via publish_pr from stage `{}`; only an existing reviewed draft PR in pr_open can be promoted.",
                        run.stage
                    ),
                    required_actor: "operator",
                    next_action: next_if_resumable,
                });
            }
            // Review mode: `queue_publish` only accepts `ready` (non-feedback) or `publication_attention`.
            let can_queue = (run.stage == "ready" && run.feedback_parent.is_none())
                || run.stage == "publication_attention";
            if !can_queue {
                return Some(PolicyDenialDetail {
                    code: "stage_not_publishable",
                    bound: "run.stage".to_owned(),
                    reason: format!(
                        "Run in stage `{}` cannot be published via publish_pr.",
                        run.stage
                    ),
                    required_actor: "operator",
                    next_action: next_if_resumable,
                });
            }
            if let Err(err) = self.buzz_intake().require_review(&run.id, &head).await {
                return Some(PolicyDenialDetail {
                    code: "missing_review_proof",
                    bound: "review.proof".to_owned(),
                    reason: err.to_string(),
                    required_actor: "operator",
                    next_action: next_if_resumable,
                });
            }
            return None;
        }

        if let Some(denial) = buzz_review_denial {
            return Some(denial.clone());
        }
        let (Some(url), Some(pr_ref)) = (run.pr_url.as_deref(), pr_ref) else {
            return Some(PolicyDenialDetail {
                code: "missing_draft_pr",
                bound: "run.pr_url".to_owned(),
                reason: "Use the original run with an existing draft PR.".to_owned(),
                required_actor: "operator",
                next_action: "check_pr_status",
            });
        };
        let Some(pr) = pr_meta else {
            return Some(PolicyDenialDetail {
                code: "github_unavailable",
                bound: "github.status".to_owned(),
                reason: format!("Live GitHub PR status is unavailable ({github_status})."),
                required_actor: "operator",
                next_action: "refresh_pr_status",
            });
        };
        if pr.state == PullRequestState::Open && !pr.is_draft && pr.head_ref_oid == head {
            return Some(PolicyDenialDetail {
                code: "pr_already_ready",
                bound: "pr.draft".to_owned(),
                reason: "PR is already promoted and ready for review.".to_owned(),
                required_actor: "human_owner",
                next_action: "merge_pr",
            });
        }
        if !live_pr_matches_run_head(pr, run, profile, url, pr_ref.number(), &head, true) {
            return Some(PolicyDenialDetail {
                code: "stale_revision",
                bound: "pr.head".to_owned(),
                reason: "Draft, branch or commit changed. Refresh the original run.".to_owned(),
                required_actor: "operator",
                next_action: "enqueue_fresh_run",
            });
        }
        if let Err(err) = Self::exact_proof(&self.deps.db, run, profile, &head).await {
            return Some(PolicyDenialDetail {
                code: "missing_review_proof",
                bound: "review.proof".to_owned(),
                reason: err.to_string(),
                required_actor: "operator",
                next_action: next_if_resumable,
            });
        }
        None
    }

    async fn evaluate_dequeued_recovery_denial(
        &self,
        entry: &LandQueueEntry,
        profile: &TargetProfile,
        url: &str,
        pr: &LandingPrInfo,
    ) -> Option<PolicyDenialDetail> {
        use crate::land_queue::merge_recovery as recovery;
        let reason = entry
            .failure_card
            .as_ref()
            .map(|c| c.summary.as_str())
            .unwrap_or(entry.reason.as_str());
        if !recovery::recoverable_reason(reason) {
            return Some(PolicyDenialDetail {
                code: "dequeued_not_recoverable",
                bound: "land_queue.recovery".to_owned(),
                reason: "The landing was dequeued for a reason that needs a fix or fresh review before merging."
                    .to_owned(),
                required_actor: "operator",
                next_action: "enqueue_fresh_run",
            });
        }
        let Some(rebased) = entry.rebased_head.as_deref() else {
            return Some(PolicyDenialDetail {
                code: "dequeued_not_recoverable",
                bound: "land_queue.recovery".to_owned(),
                reason: "No controller rebase was recorded for this dequeued landing.".to_owned(),
                required_actor: "operator",
                next_action: "enqueue_fresh_run",
            });
        };
        if entry.patch_id.is_none() {
            return Some(PolicyDenialDetail {
                code: "dequeued_not_recoverable",
                bound: "land_queue.recovery".to_owned(),
                reason: "No patch identity was recorded for this dequeued landing.".to_owned(),
                required_actor: "operator",
                next_action: "enqueue_fresh_run",
            });
        }
        let used = recovery::recovery_requests(&self.deps.db, entry.id).await;
        if used >= recovery::MAX_RECOVERY_REQUESTS {
            return Some(PolicyDenialDetail {
                code: "recovery_limit_reached",
                bound: "land_queue.recovery".to_owned(),
                reason: format!(
                    "Recovery limit reached ({used} of {}). A person must inspect the PR and queue it again.",
                    recovery::MAX_RECOVERY_REQUESTS
                ),
                required_actor: "human_owner",
                next_action: "inspect_land_queue",
            });
        }
        if !(pr.url == url
            && pr.state == PullRequestState::Open
            && !pr.is_draft
            && pr.is_cross_repository == Some(false)
            && pr.base_ref_name == profile.branch
            && pr.head_ref_name == entry.branch
            && pr.head_ref_oid == rebased)
        {
            return Some(PolicyDenialDetail {
                code: "stale_revision",
                bound: "pr.head".to_owned(),
                reason: "PR head or branch no longer matches the controller's recorded rebase for recovery."
                    .to_owned(),
                required_actor: "operator",
                next_action: "enqueue_fresh_run",
            });
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_merge_pr_eligibility(
        &self,
        run: &RunRow,
        profile: &TargetProfile,
        owner: &str,
        pr_meta: Option<&LandingPrInfo>,
        pr_ref: Option<&PrRef>,
        land_entry_lookup: std::result::Result<Option<&LandQueueEntry>, ()>,
        github_status: &str,
        buzz_review_denial: Option<&PolicyDenialDetail>,
        routed_bound: Option<&Value>,
        remote_writes_blocked: bool,
        paused: bool,
        pending_branch_update: bool,
        pending_pr_close: bool,
        publish_permitted: bool,
        resume_permitted: bool,
    ) -> Option<PolicyDenialDetail> {
        let (mode, head) = match Self::evaluate_common_pr_action_guards(
            "merge_pr",
            run,
            profile,
            owner,
            remote_writes_blocked,
            paused,
            pending_branch_update,
            pending_pr_close,
        ) {
            Ok(v) => v,
            Err(denial) => return Some(denial),
        };
        if self.deps.config.land_dry_run {
            return Some(PolicyDenialDetail {
                code: "land_dry_run",
                bound: "controller.land_dry_run".to_owned(),
                reason: "Landing is in dry-run mode. No live merge can be requested.".to_owned(),
                required_actor: "operator",
                next_action: "check_controller_config",
            });
        }
        if let Some(routed) = routed_bound {
            return Some(PolicyDenialDetail {
                code: "policy_bound_human_merge_required",
                bound: routed["bound"].as_str().unwrap_or("auto_bounds").to_owned(),
                reason: routed["reason"]
                    .as_str()
                    .unwrap_or("Auto-merge bound requires human merge.")
                    .to_owned(),
                required_actor: "human_owner",
                next_action: "merge_manually_on_github",
            });
        }
        let next_if_resumable = if resume_permitted {
            "resume_pr"
        } else {
            "enqueue_fresh_run"
        };
        if let Some(denial) = buzz_review_denial {
            return Some(denial.clone());
        }
        if run.stage != "pr_open" {
            return Some(PolicyDenialDetail {
                code: "stage_not_pr_open",
                bound: "run.stage".to_owned(),
                reason: format!(
                    "Run in stage `{}` cannot be merged via merge_pr; only an eligible reviewed PR in pr_open can be enqueued.",
                    run.stage
                ),
                required_actor: "operator",
                next_action: next_if_resumable,
            });
        }
        if let Err(err) = Self::exact_proof(&self.deps.db, run, profile, &head).await {
            return Some(PolicyDenialDetail {
                code: "missing_review_proof",
                bound: "review.proof".to_owned(),
                reason: err.to_string(),
                required_actor: "operator",
                next_action: next_if_resumable,
            });
        }
        let (Some(url), Some(pr_ref)) = (run.pr_url.as_deref(), pr_ref) else {
            return Some(PolicyDenialDetail {
                code: "missing_pr",
                bound: "run.pr_url".to_owned(),
                reason: "Use the original run with an existing PR.".to_owned(),
                required_actor: "operator",
                next_action: "check_pr_status",
            });
        };
        let Some(pr) = pr_meta else {
            return Some(PolicyDenialDetail {
                code: "github_unavailable",
                bound: "github.status".to_owned(),
                reason: format!("Live GitHub PR status is unavailable ({github_status})."),
                required_actor: "operator",
                next_action: "refresh_pr_status",
            });
        };
        if pr.state == PullRequestState::Open && pr.is_draft {
            return Some(PolicyDenialDetail {
                code: "pr_is_draft",
                bound: "pr.draft".to_owned(),
                reason: "PR is still a draft. Promote it with publish_pr before requesting human approval.".to_owned(),
                required_actor: "operator",
                next_action: if publish_permitted {
                    "publish_pr"
                } else {
                    next_if_resumable
                },
            });
        }
        let repo = pr_ref.repo().path().as_str();
        let number = pr_ref.number();
        let latest_entry = match land_entry_lookup {
            Ok(entry) => entry,
            Err(()) => return Some(land_queue_lookup_failed_denial()),
        };
        if let Some(entry) = latest_entry.filter(|entry| {
            entry.run_id.as_deref() == Some(run.id.as_str())
                && entry.queued_head == head
                && entry.state == order_up_core::land_queue::LandQueueState::Dequeued
        }) {
            return self
                .evaluate_dequeued_recovery_denial(entry, profile, url, pr)
                .await;
        }
        if !live_pr_matches_run_head(pr, run, profile, url, number, &head, false) {
            return Some(PolicyDenialDetail {
                code: "stale_revision",
                bound: "pr.head".to_owned(),
                reason: "PR head or branch changed from the reviewed commit.".to_owned(),
                required_actor: "operator",
                next_action: "enqueue_fresh_run",
            });
        }
        if mode == PaseoPrTargetMode::PersonOnlyApproval {
            let entries_lookup = self
                .deps
                .db
                .read_handle()
                .list_land_queue(Some(repo), Some(number), None, false, 1)
                .await;
            return land_queue_entries_denial(entries_lookup, &run.id, &head);
        }
        None
    }

    pub(super) async fn rpc_git_enqueue(
        &self,
        req: &crate::rpc::GitEnqueueRpcRequest,
    ) -> Result<Value> {
        if req.run_id.is_empty() {
            bail!("Missing required field `run_id`");
        }
        if req.head.is_empty() {
            bail!("Missing required field `head`");
        }
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(&req.run_id)
            .await?
            .context("Run not found")?;
        let id = self
            .enroll_git(&run, &req.head, true)
            .await?
            .context("No eligible change")?;
        Ok(json!({"id":id,"message":"Queued for verification in The Pass."}))
    }

    pub(super) async fn rpc_git_dequeue(
        &self,
        req: &crate::rpc::GitDequeueRpcRequest,
    ) -> Result<Value> {
        ensure!(req.id > 0, "Missing queue id");
        ensure!(
            self.deps.db.dequeue_git(req.id).await?,
            "Entry cannot be dequeued"
        );
        Ok(json!({"message":"Removed from The Pass."}))
    }

    pub(super) async fn git_paused(&self) -> Result<bool> {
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
        for run in self
            .deps
            .db
            .read_handle()
            .active_runs_in_stages(&["ready", "pr_open"])
            .await?
        {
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
        let inline_work = {
            let mut state = self.lock_tick_state();
            if self.is_shutting_down()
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
                Some(work)
            } else {
                state.git_queue_task = Some(tokio::spawn(work));
                None
            }
        };
        if let Some(work) = inline_work {
            work.await;
        }
    }

    pub(super) async fn git_queue_status(&self) -> Result<Value> {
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
            let run_id = req.parse_review_receipt().ok().map(|proof| proof.run_id);
            rows.push(GitQueueStatusRow::Enqueued {
                id: entry.id,
                run_id,
                target: req.target.clone(),
                target_ref: req.target_ref.clone(),
                source_ref: req.source_ref.clone(),
                source_head: req.source_head.clone(),
                state: entry.state,
                candidate: entry.candidate.clone(),
                position,
                message: entry.message.clone(),
                rebuilds: entry.rebuilds,
            });
        }
        rows.extend(self.eligible_queue_rows().await?);
        Ok(serde_json::to_value(GitQueueStatusResponse {
            git_queue: rows,
        })?)
    }

    /// Use the same permission, head, policy and queue checks as the owner's Pass cards.
    pub(crate) async fn expediter_pass_heads(&self) -> Result<BTreeMap<String, String>> {
        Ok(self
            .eligible_queue_rows()
            .await?
            .into_iter()
            .filter_map(|row| match row {
                GitQueueStatusRow::Eligible {
                    run_id,
                    source_head,
                    can_approve,
                    can_enqueue,
                    ..
                } if (can_approve || can_enqueue) && !source_head.is_empty() => {
                    Some((run_id, source_head))
                }
                _ => None,
            })
            .collect())
    }

    async fn eligible_queue_rows(&self) -> Result<Vec<GitQueueStatusRow>> {
        let targets = self.deps.config.load_registry();
        let mut rows = Vec::new();
        if targets
            .targets
            .values()
            .any(|p| p.uses_git_queue() || p.merge.mode != MergeMode::Manual)
        {
            for run in self
                .deps
                .db
                .read_handle()
                .active_runs_in_stages(&["ready", "pr_open"])
                .await?
            {
                let Some(profile) = targets.targets.get(&run.target_id) else {
                    continue;
                };
                if !eligible(&run, profile) {
                    continue;
                }
                let Some(head) = &run.head else { continue };
                // The PR watcher advances published_head while preserving the
                // reviewed commit in head. An old approval cannot land the new tip.
                if (!profile.uses_git_queue()
                    && run.published_head.as_deref().is_some_and(|tip| tip != head))
                    || run.profile_hash != profile.digest()
                    || self
                        .deps
                        .db
                        .pending_pr_branch_update(&run.id, run.attempt)
                        .await?
                        .is_some()
                {
                    continue;
                }
                if self.was_queued(&run, profile, head).await? {
                    continue;
                }
                let state = if profile.merge.mode == MergeMode::Approval {
                    EligibleRunState::Approval
                } else {
                    EligibleRunState::Ready
                };
                rows.push(GitQueueStatusRow::Eligible {
                    run_id: run.id.clone(),
                    target: run.target_id.clone(),
                    target_ref: profile.branch.clone(),
                    source_ref: PipelineContext::run_branch_name(&run),
                    source_head: head.clone(),
                    state,
                    can_enqueue: profile.merge.mode == MergeMode::Manual,
                    can_approve: person(&self.deps.config.owner, profile).is_some(),
                });
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::error::AdapterError;

    #[test]
    fn revision_status_distinguishes_unavailable_ownership_from_no_owner() {
        let status = |snapshot| {
            revision_owner_for_status(
                snapshot,
                "demo",
                "https://github.com/acme/demo/pull/7",
                "order-up/demo",
                None,
            )
        };
        let unavailable = order_up_core::OrderUpError::Database("private diagnostic".into());
        assert_eq!(
            status(Err(unavailable)).unwrap_err().to_string(),
            "Active revision ownership unavailable"
        );
        assert_eq!(status(Ok(Vec::new())).unwrap(), None);
    }

    #[test]
    fn enrollment_binds_the_normalized_pr_to_the_configured_repository() {
        let url = "https://github.com/Acme/Tool.Kit/pull/42/";
        let pr = pr_for_repository(url, "ACME/tool.kit").unwrap();
        assert_eq!(pr.repo().path().as_str(), "acme/tool.kit");
        assert_eq!(pr.number(), 42);

        for repository in ["other/tool.kit", "acme/other", "acme/tool.kit "] {
            let err = pr_for_repository(url, repository).unwrap_err();
            assert_eq!(err.to_string(), "PR repository changed");
            assert!(err.downcast_ref::<AdapterError>().is_none());
        }
    }

    #[test]
    fn enrollment_preserves_malformed_pr_errors_before_repository_checks() {
        for (suffix, message) in [
            ("o/r/pulls/42", "Expected a GitHub pull request URL"),
            ("o/r/pull/42//", "Expected a GitHub pull request URL"),
            (
                "o/../pull/18446744073709551616",
                "Expected a GitHub pull request URL",
            ),
            (
                "o/r/pull/18446744073709551616",
                "Invalid pull request number",
            ),
        ] {
            let url = format!("https://github.com/{suffix}");
            let err = pr_for_repository(&url, "acme/tool.kit").unwrap_err();
            assert_eq!(err.to_string(), message);
            assert!(matches!(
                err.downcast_ref::<AdapterError>(),
                Some(AdapterError::Malformed { .. })
            ));
        }
    }

    #[test]
    fn git_publication_state_preserves_wire_json_and_rejects_mixed_flags() {
        let pending = GitPublicationState::Pending {
            source_ref: "order-up/feat".into(),
            head: "a".repeat(40),
        };
        let pending_json = serde_json::to_value(&pending).unwrap();
        assert_eq!(
            pending_json,
            json!({"source_ref": "order-up/feat", "head": "a".repeat(40), "pushed": false})
        );
        assert_eq!(
            serde_json::from_value::<GitPublicationState>(pending_json).unwrap(),
            pending
        );

        let pushed = GitPublicationState::Pushed {
            source_ref: "order-up/feat".into(),
            head: "a".repeat(40),
        };
        let pushed_json = serde_json::to_value(&pushed).unwrap();
        assert_eq!(
            pushed_json,
            json!({"source_ref": "order-up/feat", "head": "a".repeat(40), "pushed": true})
        );
        assert_eq!(
            serde_json::from_value::<GitPublicationState>(pushed_json).unwrap(),
            pushed
        );

        let failed_json = serde_json::to_value(GitPublicationState::Failed).unwrap();
        assert_eq!(failed_json, json!({"failed": true}));
        assert_eq!(
            serde_json::from_value::<GitPublicationState>(failed_json).unwrap(),
            GitPublicationState::Failed
        );

        assert!(serde_json::from_value::<GitPublicationState>(
            json!({"failed": true, "pushed": true})
        )
        .is_err());
        assert!(serde_json::from_value::<GitPublicationState>(json!({"pushed": true})).is_err());
    }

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

    #[test]
    fn paseo_pr_target_mode_scopes_approval_actions_to_enrolled_person_only_auto_open_forge_targets(
    ) {
        use order_up_core::config::ProjectRegistry;

        let load = |extra: &str| {
            let raw = format!(
                "version = 2\n[targets.demo]\nname = 'Demo'\nproject = 'DEMO'\n\
                 repository = 'example/demo'\nbranch = 'main'\ndeployment = 'test'\n{extra}\n"
            );
            ProjectRegistry::from_toml_str(&raw)
                .unwrap()
                .targets
                .remove("demo")
                .unwrap()
        };

        let review = load("merge = 'review'");
        for action in ["publish_pr", "merge_pr", "resume_pr"] {
            assert_eq!(
                paseo_pr_target_mode(action, "operator", &review).unwrap(),
                PaseoPrTargetMode::Review
            );
        }

        let person_approval =
            load("merge = 'approval'\napprovers = ['person:operator', 'person:alice']");
        assert_eq!(
            paseo_pr_target_mode("publish_pr", "operator", &person_approval).unwrap(),
            PaseoPrTargetMode::PersonOnlyApproval
        );
        assert_eq!(
            paseo_pr_target_mode("merge_pr", "operator", &person_approval).unwrap(),
            PaseoPrTargetMode::PersonOnlyApproval
        );
        assert_eq!(
            paseo_pr_target_mode("resume_pr", "operator", &person_approval).unwrap(),
            PaseoPrTargetMode::PersonOnlyApproval
        );

        for (label, profile, owner) in [
            (
                "auto_open_pr disabled",
                load("merge = 'approval'\napprovers = ['person:operator']\nauto_open_pr = false"),
                "operator",
            ),
            (
                "operator not enrolled",
                load("merge = 'approval'\napprovers = ['person:other']"),
                "operator",
            ),
            (
                "mixed approvers",
                load("merge = 'approval'\napprovers = ['person:operator', 'agent:second']"),
                "operator",
            ),
            (
                "agent-only approver",
                load("merge = 'approval'\napprovers = ['agent:second']"),
                "operator",
            ),
            ("manual mode", load("merge = 'manual'"), "operator"),
            (
                "git queue approval",
                load(
                    "land = 'fast-forward'\nremote = '/tmp/demo.git'\n\
                     merge = 'approval'\napprovers = ['person:operator']",
                ),
                "operator",
            ),
        ] {
            for action in ["publish_pr", "merge_pr", "resume_pr"] {
                let err = paseo_pr_target_mode(action, owner, &profile)
                    .unwrap_err()
                    .to_string();
                assert!(
                    err.contains("review-based merging"),
                    "{label} ({action}) unexpectedly returned: {err}"
                );
            }
            if profile.uses_git_queue() {
                assert!(
                    paseo_pr_target_mode("verify_pr", owner, &profile).is_err(),
                    "{label} (verify_pr) must refuse git queue target"
                );
            } else {
                assert_eq!(
                    paseo_pr_target_mode("verify_pr", owner, &profile).unwrap(),
                    PaseoPrTargetMode::ReadOnlyVerify,
                    "{label} (verify_pr) must map to ReadOnlyVerify on forge target"
                );
            }
        }
    }

    #[test]
    fn named_buzz_review_denial_fails_closed_on_binding_and_lookup_error() {
        assert_eq!(named_buzz_review_denial::<(), &str>(Ok(None)), None);

        let bound = named_buzz_review_denial::<(), &str>(Ok(Some(())))
            .expect("existing named buzz_review must deny");
        assert_eq!(bound.code, "named_buzz_review");
        assert_eq!(bound.bound, "buzz.review");
        assert_eq!(bound.required_actor, "human_owner");

        let err = named_buzz_review_denial::<(), &str>(Err("sqlite locked: /private/path.db"))
            .expect("buzz_review lookup failure must fail closed");
        assert_eq!(err.code, "buzz_review_lookup_failed");
        assert_eq!(err.bound, "buzz.review");
        assert_eq!(err.required_actor, "operator");
        assert_eq!(err.next_action, "refresh_pr_status");
        assert!(
            !err.reason.contains("/private/path.db") && !err.reason.contains("sqlite"),
            "lookup failure denial must not leak raw DB diagnostics: {}",
            err.reason
        );
    }

    #[test]
    fn land_queue_entries_denial_fails_closed_on_lookup_error_and_detects_active_or_settled() {
        use order_up_core::land_queue::LandQueueState;

        let make_entry =
            |run_id: Option<&str>, queued_head: &str, state: LandQueueState| LandQueueEntry {
                id: 7,
                repository: "example/demo".into(),
                target_id: "demo".into(),
                pr_number: 42,
                pr_url: "https://github.com/example/demo/pull/42".into(),
                branch: "order-up/feat".into(),
                base_branch: "main".into(),
                queued_head: queued_head.into(),
                rebased_head: None,
                patch_id: None,
                run_id: run_id.map(str::to_owned),
                state,
                reason: String::new(),
                failing_checks: Vec::new(),
                failure_card: None,
                batch_id: None,
                queued_by: "person:operator".into(),
                queued_at: "2027-01-01T00:00:00Z".into(),
                updated_at: "2027-01-01T00:00:00Z".into(),
                depends_on_pr: None,
                stack_base: None,
            };

        let head = "a".repeat(40);
        let other_head = "b".repeat(40);

        let err = land_queue_entries_denial::<&str>(
            Err("database disk image is malformed"),
            "run-1",
            &head,
        )
        .expect("land queue lookup error must fail closed");
        assert_eq!(err.code, "land_queue_lookup_failed");
        assert_eq!(err.bound, "land_queue");
        assert_eq!(err.next_action, "refresh_pr_status");
        assert!(
            !err.reason.contains("malformed"),
            "lookup failure denial must not leak raw DB diagnostics: {}",
            err.reason
        );

        assert_eq!(
            land_queue_entries_denial::<&str>(Ok(Vec::new()), "run-1", &head),
            None
        );

        let active = land_queue_entries_denial::<&str>(
            Ok(vec![make_entry(
                Some("other-run"),
                &other_head,
                LandQueueState::Queued,
            )]),
            "run-1",
            &head,
        )
        .expect("active land queue entry must deny");
        assert_eq!(active.code, "already_in_land_queue");
        assert_eq!(active.bound, "land_queue");

        let settled_same_head = land_queue_entries_denial::<&str>(
            Ok(vec![make_entry(
                Some("run-1"),
                &head,
                LandQueueState::Merged,
            )]),
            "run-1",
            &head,
        )
        .expect("settled entry for same run and head must deny");
        assert_eq!(settled_same_head.code, "already_in_land_queue");

        assert_eq!(
            land_queue_entries_denial::<&str>(
                Ok(vec![make_entry(
                    Some("run-1"),
                    &other_head,
                    LandQueueState::Dequeued,
                )]),
                "run-1",
                &head,
            ),
            None
        );
    }
    #[test]
    fn git_enroll_outcome_reports_exact_policy_bound_instead_of_land_queue_misdirection() {
        let err = GitEnrollOutcome::HumanMergeRequired {
            bound: "exclude_paths".to_owned(),
            reason: "Auto-merge skipped [exclude_paths]: touches `migrations/001.sql`.".to_owned(),
        }
        .require_enqueued()
        .unwrap_err()
        .to_string();
        assert!(err.contains("exclude_paths"), "{err}");
        assert!(err.contains("required_actor=human_owner"), "{err}");
        assert!(
            err.contains("next_action=merge_manually_on_github"),
            "{err}"
        );
        assert!(!err.contains("Check the Land Queue"), "{err}");
    }

    #[test]
    fn lint_graduation_task_is_excluded_from_paseo_approval_and_auto_enrollment() {
        use order_up_core::config::ProjectRegistry;

        let mut run = RunRow {
            id: "run-lint-1".to_owned(),
            issue_id: 1,
            identifier: "LINT-1".to_owned(),
            title: "Graduate recurring lint check".to_owned(),
            instructions: String::new(),
            fingerprint: "f".repeat(64),
            stage: "pr_open".to_owned(),
            attempt: 1,
            created: "2026-12-15T00:00:00Z".to_owned(),
            updated: "2026-12-15T00:00:00Z".to_owned(),
            head: Some("b".repeat(40)),
            tree: Some("c".repeat(40)),
            agent_id: None,
            summary: String::new(),
            pr_url: Some("https://github.com/example/demo/pull/10".to_owned()),
            cancel: 0,
            base: Some("a".repeat(40)),
            target_id: "demo".to_owned(),
            profile_hash: "p".repeat(64),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(
                json!({
                    "inputs": {
                        "kind": LINT_GRADUATION_TASK,
                        "target_id": "demo",
                        "rule_ref": "no-direct-unwrap",
                    }
                })
                .to_string(),
            ),
            feedback_parent: None,
            published_head: None,
            published_branch: None,
            order_id: None,
        };
        let profile = ProjectRegistry::from_toml_str(
            "version = 2\n[targets.demo]\nname = 'Demo'\nproject = 'DEMO'\n\
             repository = 'example/demo'\nbranch = 'main'\ndeployment = 'test'\n\
             merge = 'review'\n",
        )
        .unwrap()
        .targets
        .remove("demo")
        .unwrap();

        assert!(is_approval_paseo_excluded_task(&run));
        assert!(!eligible(&run, &profile));

        // Scheduled test-suite weeding draft PRs are also strictly excluded from
        // auto-promotion and auto-landing.
        run.task_spec = Some(
            json!({
                "inputs": {
                    "kind": TEST_WEEDING_TASK,
                    "target_id": "demo",
                    "audit_fingerprint": "f".repeat(64),
                }
            })
            .to_string(),
        );
        assert!(is_approval_paseo_excluded_task(&run));
        assert!(!eligible(&run, &profile));

        // Post-staging draft revert PRs are also strictly draft-only and excluded.
        run.task_spec = Some(
            json!({
                "inputs": {
                    "kind": POST_STAGING_REVERT_TASK,
                    "offending_sha": "a".repeat(40),
                    "failing_stage": "staging-smoke",
                }
            })
            .to_string(),
        );
        assert!(is_approval_paseo_excluded_task(&run));
        assert!(!eligible(&run, &profile));

        // Control: an ordinary implementation run on the same merge=review profile IS eligible.
        run.task_spec = None;
        assert!(!is_approval_paseo_excluded_task(&run));
        assert!(eligible(&run, &profile));
    }
}
