//! Controller-owned per-repository Land Queue (`queued -> rebasing -> verifying
//! -> waiting_checks -> merging -> merged | dequeued`).
//!
//! Absorbs the agent rebase-and-re-gate loop on `builder`:
//! - Strict per-repository serialization (one active landing operation per target).
//! - Rebases queued PRs onto the latest `origin/<base>`, pushes with `--force-with-lease`,
//!   verifies the exact rebased SHA through the credential-free `order-up-verifier`
//!   (scoped `quick` + `verification`), posts the required commit status, waits for
//!   GitHub checks, and merges via the normal branch-protected merge API (never `--admin`).
//! - Optional small-batch mode (`land_batch_size` >= 2) stacks consecutive queued PRs
//!   for one verification run and automatically falls back via binary bisection on failure.
//! - Dequeues cleanly with structured `reason` + `failing_checks` if a PR receives new
//!   commits after queueing ("stop pushing once queued"), hits a rebase conflict, fails
//!   verification, or fails required checks.

#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::json;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use uuid::Uuid;

use order_up_adapters::command::CommandRunner;
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::git::{GitOps, RebaseOutcome, RebaseRequest};
use order_up_adapters::github::{GitHub, LandingPrInfo, PrMergeMethod, PullRequestState};
use order_up_adapters::verifier::{
    VerificationOutcome, Verifier, VerifierLimits, VerifierPhase, VerifierRequest,
};
use order_up_core::assumptions::parse_assumptions;
use order_up_core::config::{
    LandStrategy, MergeMethod, MergeMode, ProjectRegistry, RuntimeMode, TargetProfile,
};
use order_up_core::forge::PrRef;
use order_up_core::format_utc_seconds;
use order_up_core::land_queue::{
    bisect_batch, can_land_verified_batch_member, can_promote_speculative_lane,
    can_promote_verification_receipt, coalesce_decision, decide_blocked_child,
    decide_exec_error_retry, plan_culprit, plan_land_batch, plan_speculative_train,
    resolve_speculative_train, retry_command_for_stage, scrub_secrets, uncovered_batch_stages,
    CoalesceDecision, CulpritPlan, ExecErrorDecision, FailureCard, FailureKind, LandQueueEntry,
    LandQueueState, ParentPrState, SpeculativeLaneOutcome, SpeculativeLaneState, StackDecision,
    VerificationReceiptSource, VerificationTier, MAX_CONFLICT_RECOVERIES,
};
use order_up_core::lessons::{run_task_kind, BOOTSTRAP_VERIFICATION_TASK, SKILL_CONSOLIDATE_TASK};
use order_up_core::test_health::{
    decide_flaky_retry, extract_failing_tests_from_log, FlakyRetryDecision, TestHealthStatus,
};
use order_up_db::{
    LandQueueHeadGuardOutcome, OrderUpWriteDb, QueueLandConflictOutcome,
    QueueLandConflictRecoveryRequest, RecordSpeculativeLaneRequest, RecordTestOutcomeRequest,
    RecordVerificationReceiptRequest, UpdateLandQueueStateRequest,
};

use self::merge_recovery::MergeFailure;
use crate::config::ControllerConfig;
use crate::stages::{glob_match, plan_from_repo_with_fallback};
use crate::worktree_hygiene::{spawn_post_merge_prune, WorktreeHygieneRuntime};

mod admission;
use admission::advance_waiting_checks;
pub mod external_feedback;
mod fast_forward;
pub(crate) mod merge_recovery;
pub mod typestate;

fn to_pr_merge_method(method: MergeMethod) -> PrMergeMethod {
    match method {
        MergeMethod::Squash => PrMergeMethod::Squash,
        MergeMethod::Merge => PrMergeMethod::Merge,
        MergeMethod::Rebase => PrMergeMethod::Rebase,
    }
}

/// True when the Land Queue should prefer GitHub's server-side `update-branch`
/// (which produces a GitHub-signed merge commit) over an unsigned local rebase.
fn should_use_github_update_branch(
    enforce_signing: bool,
    signing_key: Option<&Path>,
    profile: &TargetProfile,
) -> bool {
    let require_signed_commits = profile
        .merge
        .active_auto_bounds()
        .is_some_and(|b| b.require_signed_commits);
    !enforce_signing
        && signing_key.is_none()
        && require_signed_commits
        && profile.effective_merge_method() != MergeMethod::Rebase
}

enum GithubBranchUpdateOutcome {
    Updated {
        new_head: String,
        effective_patch_id: String,
    },
    FallbackToLocalRebase,
    Stopped(AdvanceOutcome),
}

#[allow(clippy::too_many_arguments)]
async fn try_github_update_branch(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    work_dir: &Path,
    remote_url: &str,
    latest_base: &str,
    pr_head: &str,
    recorded_patch_id: Option<&str>,
    enforced_patch_id: Option<&str>,
    mut effective_patch_id: String,
    cancel: &CancellationToken,
) -> Result<GithubBranchUpdateOutcome> {
    // Re-verify active state and expected effective head before requesting a
    // server-side GitHub branch update so cancelled or drifted entries are never mutated.
    match deps
        .db
        .update_land_queue_state_if_effective_head(
            UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::Rebasing,
                rebased_head: None,
                patch_id: None,
                reason: Some(format!(
                    "Updating `{}` on GitHub onto `{}` to preserve signed commits.",
                    entry.branch,
                    short(latest_base),
                )),
                failing_checks: Some(Vec::new()),
                batch_id: None,
                failure_card: None,
            },
            pr_head.to_owned(),
        )
        .await?
    {
        LandQueueHeadGuardOutcome::Updated => {}
        LandQueueHeadGuardOutcome::NotActive => {
            return Ok(GithubBranchUpdateOutcome::Stopped(
                AdvanceOutcome::Cancelled,
            ));
        }
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            return Err(effective_head_drift_refusal(
                "before GitHub update-branch",
                &actual_effective_head,
                pr_head,
            ));
        }
    }

    match deps
        .github
        .update_pr_branch(&entry.repository, entry.pr_number, pr_head)
        .await
    {
        Ok(resp) if resp.accepted => {}
        Ok(resp) => {
            tracing::warn!(
                entry_id = entry.id,
                repo = %entry.repository,
                pr = entry.pr_number,
                message = ?resp.message,
                "order-up land queue: GitHub update-branch was not accepted; falling back to local rebase"
            );
            return Ok(GithubBranchUpdateOutcome::FallbackToLocalRebase);
        }
        Err(err) => {
            tracing::warn!(
                entry_id = entry.id,
                repo = %entry.repository,
                pr = entry.pr_number,
                error = %err,
                "order-up land queue: GitHub update-branch unavailable or failed; falling back to local rebase"
            );
            return Ok(GithubBranchUpdateOutcome::FallbackToLocalRebase);
        }
    }

    // GitHub's update-branch returns 202 Accepted asynchronously; fetch until the remote
    // branch advances past `pr_head` within a bounded backoff window.
    let mut new_head = None;
    for attempt in 0..=SKILL_POST_PUSH_REINSPECT_DELAYS.len() {
        if cancel.is_cancelled() {
            return Ok(GithubBranchUpdateOutcome::Stopped(
                AdvanceOutcome::Cancelled,
            ));
        }
        if attempt > 0 {
            if let Some(delay) = SKILL_POST_PUSH_REINSPECT_DELAYS.get(attempt - 1) {
                tokio::select! {
                    _ = cancel.cancelled() => {
                        return Ok(GithubBranchUpdateOutcome::Stopped(AdvanceOutcome::Cancelled));
                    }
                    _ = tokio::time::sleep(*delay) => {}
                }
            }
        }
        if let Ok(fetched) = deps
            .git
            .fetch_branch(work_dir, remote_url, &entry.branch)
            .await
        {
            if fetched != pr_head {
                new_head = Some(fetched);
                break;
            }
        }
    }

    let Some(new_head) = new_head else {
        tracing::warn!(
            entry_id = entry.id,
            repo = %entry.repository,
            pr = entry.pr_number,
            head = %short(pr_head),
            "order-up land queue: GitHub update-branch did not advance remote head in time; falling back to local rebase"
        );
        return Ok(GithubBranchUpdateOutcome::FallbackToLocalRebase);
    };

    // Durably record the controller-triggered head before advancing state so an
    // interrupted tick recognizes `new_head` as our own update.
    store_pending_push_head(deps, entry.id, &new_head).await?;
    record_controller_head(deps, entry.id, pr_head).await?;

    let post_patch_id = deps.git.patch_id(work_dir, latest_base, &new_head).await?;
    if let Some(expected) = enforced_patch_id {
        if post_patch_id != expected {
            clear_pending_push_head(deps, entry.id).await;
            let reason = format!(
                "PATCH_CHANGED: GitHub update-branch on `{}` onto `{}` changed the reviewed patch ({} != {}); fresh verification and independent review required.",
                short(pr_head),
                short(latest_base),
                short(&post_patch_id),
                short(expected),
            );
            fail_merge(
                deps,
                entry,
                &new_head,
                FailureKind::Other,
                reason,
                0,
                Some("Request a fresh independent review on the current PR head (kind=\"review\") or inspect the diff before re-queuing.".to_owned()),
            )
            .await;
            return Ok(GithubBranchUpdateOutcome::Stopped(AdvanceOutcome::Dequeued));
        }
    } else if !post_patch_id.is_empty() {
        effective_patch_id = post_patch_id;
    }

    let persisted = deps
        .db
        .update_land_queue_state_if_effective_head(
            UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::Rebasing,
                rebased_head: Some(new_head.clone()),
                patch_id: if recorded_patch_id.is_some() {
                    None
                } else {
                    (!effective_patch_id.is_empty()).then_some(effective_patch_id.clone())
                },
                reason: None,
                failing_checks: None,
                batch_id: None,
                failure_card: None,
            },
            pr_head.to_owned(),
        )
        .await?;
    clear_pending_push_head(deps, entry.id).await;
    match persisted {
        LandQueueHeadGuardOutcome::Updated => Ok(GithubBranchUpdateOutcome::Updated {
            new_head,
            effective_patch_id,
        }),
        LandQueueHeadGuardOutcome::NotActive => Ok(GithubBranchUpdateOutcome::Stopped(
            AdvanceOutcome::Cancelled,
        )),
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => Err(effective_head_drift_refusal(
            "after GitHub update-branch",
            &actual_effective_head,
            pr_head,
        )),
    }
}

/// Dependencies required by the Land Queue processor.
#[derive(Clone)]
pub struct LandQueueDeps {
    pub config: Arc<ControllerConfig>,
    pub db: Arc<OrderUpWriteDb>,
    pub github: Arc<dyn GitHub>,
    pub verifier: Arc<dyn Verifier>,
    pub git: GitOps,
    pub runner: Arc<dyn CommandRunner>,
    pub inputs_dir: Arc<Path>,
    pub enforce_signing: bool,
    pub worktree_hygiene: Arc<WorktreeHygieneRuntime>,
    /// Raw attempt bound for conflict recovery (`crate::cook::attempt_ceiling`).
    pub attempt_ceiling: order_up_core::model::AttemptCeiling,
    /// Optional injected genuinely isolated read-only evaluator for external PR
    /// feedback (overrides config-driven `BwrapIsolatedFeedbackEvaluator` when set).
    pub external_feedback_evaluator: Option<Arc<dyn external_feedback::ExternalFeedbackEvaluator>>,
}

/// Summary of one Land Queue tick across all enrolled repositories.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LandQueueTickReport {
    pub merged: usize,
    pub dequeued: usize,
    pub advanced: usize,
}

/// How long the observed-CI fetch's report may still answer the named gate.
/// Short enough that a required job cannot plausibly change state inside it,
/// long enough that a poll which does not stall shares the one request.
const MAX_SHARED_REPORT_AGE: Duration = Duration::from_secs(3);
const DEQUEUED_RECONCILE_LIMIT: i64 = 20;
const DEQUEUED_RECONCILE_MIN_AGE_SECS: i64 = 60;
const DEQUEUED_RECONCILE_MAX_AGE_SECS: i64 = 7 * 24 * 3600;
const DEQUEUED_RECONCILE_COOLDOWN: Duration = Duration::from_secs(300);
/// Bounded GraphQL `headRefOid` reinspection backoff used ONLY right after a
/// successful controller `force_push_lease` when GitHub still reports the
/// exact immediately replaced OID with unchanged PR identity (LAB-496).
const SKILL_POST_PUSH_REINSPECT_DELAYS: [Duration; 5] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_millis(1000),
    Duration::from_millis(1500),
    Duration::from_millis(2000),
];

/// One repository's queued landing work (one or more enrolled targets referencing the same
/// canonical repository, executed sequentially within the repository task).
pub struct RepositoryLandWork {
    pub repo_key: String,
    pub target_ids: BTreeSet<String>,
    pub entry_ids: BTreeSet<i64>,
    target_work: Vec<(String, Option<TargetProfile>, Vec<LandQueueEntry>)>,
}

/// Filter describing live in-flight landing tasks across repositories, target IDs, and entry IDs
/// so a registry reload (`projects.toml`) can never double-dispatch an active landing operation.
#[derive(Debug, Default)]
pub struct InFlightLandFilter {
    pub repos: BTreeSet<String>,
    pub targets: BTreeSet<String>,
    pub entries: BTreeSet<i64>,
}

impl InFlightLandFilter {
    pub fn is_in_flight(&self, entry: &LandQueueEntry) -> bool {
        self.repos.contains(&canonical_entry_repository(entry))
            || self.targets.contains(&entry.target_id)
            || self.entries.contains(&entry.id)
    }
}

const MAX_DEQUEUED_RECONCILE_CACHE: usize = 4096;

/// Bounded, self-pruning cooldown table for external PR reconciliation of
/// recently dequeued land-queue entries. Prunes expired entries and evicts the
/// oldest entry FIFO when at capacity so memory stays bounded across long-lived
/// controller processes.
#[derive(Debug)]
pub(crate) struct DequeuedReconcileThrottle {
    cap: usize,
    entries: HashMap<i64, Instant>,
    order: VecDeque<(i64, Instant)>,
}

impl Default for DequeuedReconcileThrottle {
    fn default() -> Self {
        Self::new(MAX_DEQUEUED_RECONCILE_CACHE)
    }
}

impl DequeuedReconcileThrottle {
    fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    /// Returns `true` if `entry_id` may be checked at `now` (and records `now`),
    /// or `false` if it was already checked within `cooldown`.
    fn allow_and_record(&mut self, entry_id: i64, now: Instant, cooldown: Duration) -> bool {
        if self
            .entries
            .get(&entry_id)
            .is_some_and(|last| now.saturating_duration_since(*last) < cooldown)
        {
            return false;
        }
        self.prune_expired(now, cooldown);
        self.entries.insert(entry_id, now);
        self.order.push_back((entry_id, now));
        while self.entries.len() > self.cap {
            let Some((oldest_id, oldest_ts)) = self.order.pop_front() else {
                break;
            };
            if self.entries.get(&oldest_id) == Some(&oldest_ts) {
                self.entries.remove(&oldest_id);
            }
        }
        // Compact stale duplicate queue nodes if repeated refreshes accumulate.
        if self.order.len() > self.cap.saturating_mul(2) {
            self.order
                .retain(|(id, ts)| self.entries.get(id) == Some(ts));
        }
        true
    }

    fn prune_expired(&mut self, now: Instant, cooldown: Duration) {
        while let Some(&(oldest_id, oldest_ts)) = self.order.front() {
            if now.saturating_duration_since(oldest_ts) < cooldown {
                break;
            }
            self.order.pop_front();
            if self.entries.get(&oldest_id) == Some(&oldest_ts) {
                self.entries.remove(&oldest_id);
            }
        }
    }

    fn remove(&mut self, entry_id: i64) {
        self.entries.remove(&entry_id);
    }
}

/// Reconcile recent `dequeued` entries against GitHub so PRs merged or closed outside
/// the land queue transition cleanly to `merged` / `cancelled` instead of lingering as stale alerts,
/// reusing a caller-owned cooldown table across ticks.
pub(crate) async fn reconcile_dequeued_entries_with_throttle(
    deps: &LandQueueDeps,
    registry: &ProjectRegistry,
    cancel: CancellationToken,
    throttle: &mut DequeuedReconcileThrottle,
) -> Result<usize> {
    reconcile_dequeued_entries_with_policy(
        deps,
        registry,
        cancel,
        DEQUEUED_RECONCILE_MIN_AGE_SECS,
        DEQUEUED_RECONCILE_COOLDOWN,
        Some(throttle),
    )
    .await
}

/// Immediate unthrottled dequeued-entry reconciliation for deterministic tests and manual syncs.
#[doc(hidden)]
pub async fn reconcile_dequeued_entries_now(
    deps: &LandQueueDeps,
    registry: &ProjectRegistry,
    cancel: CancellationToken,
) -> Result<usize> {
    reconcile_dequeued_entries_with_policy(deps, registry, cancel, 0, Duration::ZERO, None).await
}

async fn reconcile_dequeued_entries_with_policy(
    deps: &LandQueueDeps,
    registry: &ProjectRegistry,
    cancel: CancellationToken,
    min_age_secs: i64,
    cooldown: Duration,
    throttle: Option<&mut DequeuedReconcileThrottle>,
) -> Result<usize> {
    let entries = deps
        .db
        .recent_dequeued_land_queue(DEQUEUED_RECONCILE_LIMIT)
        .await?;
    Ok(reconcile_dequeued_entries_loop(
        entries,
        registry,
        cancel,
        min_age_secs,
        cooldown,
        throttle,
        Instant::now,
        |repo, pr_number| {
            let github = Arc::clone(&deps.github);
            async move { github.inspect_pr_for_landing(&repo, pr_number).await }
        },
        |entry_id, new_state, rebased_head, reason| {
            let db = deps.db.clone();
            async move {
                db.reconcile_dequeued_land_entry(entry_id, new_state, rebased_head, reason)
                    .await
                    .unwrap_or(false)
            }
        },
    )
    .await)
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_dequeued_entries_loop<C, I, IFut, A, AFut>(
    entries: Vec<LandQueueEntry>,
    registry: &ProjectRegistry,
    cancel: CancellationToken,
    min_age_secs: i64,
    cooldown: Duration,
    mut throttle: Option<&mut DequeuedReconcileThrottle>,
    mut clock: C,
    mut inspect_pr: I,
    mut apply_transition: A,
) -> usize
where
    C: FnMut() -> Instant,
    I: FnMut(String, u64) -> IFut,
    IFut: std::future::Future<Output = AdapterResult<LandingPrInfo>>,
    A: FnMut(i64, LandQueueState, Option<String>, String) -> AFut,
    AFut: std::future::Future<Output = bool>,
{
    if entries.is_empty() {
        return 0;
    }

    let now_utc = OffsetDateTime::now_utc();
    let mut reconciled = 0usize;

    for entry in entries {
        if cancel.is_cancelled() {
            break;
        }
        if !registry.targets.contains_key(&entry.target_id) {
            continue;
        }
        if let Ok(updated) = OffsetDateTime::parse(&entry.updated_at, &Rfc3339) {
            let age_secs = (now_utc - updated).whole_seconds();
            if age_secs < min_age_secs || age_secs > DEQUEUED_RECONCILE_MAX_AGE_SECS {
                continue;
            }
        }
        if !cooldown.is_zero() {
            if let Some(cache) = throttle.as_deref_mut() {
                if !cache.allow_and_record(entry.id, clock(), cooldown) {
                    continue;
                }
            }
        }

        let info = match inspect_pr(entry.repository.clone(), entry.pr_number).await {
            Ok(info) => info,
            Err(err) => {
                tracing::debug!(
                    entry_id = entry.id,
                    repo = %entry.repository,
                    pr = entry.pr_number,
                    error = %err,
                    "order-up land queue: dequeued PR reconciliation check skipped"
                );
                continue;
            }
        };

        let transition = match info.state {
            PullRequestState::Merged => Some((
                LandQueueState::Merged,
                Some(info.head_ref_oid),
                "Merged externally after dequeue.".to_owned(),
            )),
            PullRequestState::Closed => Some((
                LandQueueState::Cancelled,
                None,
                "PR closed after dequeue.".to_owned(),
            )),
            PullRequestState::Open => None,
        };

        if let Some((new_state, rebased_head, reason)) = transition {
            if apply_transition(entry.id, new_state, rebased_head, reason).await {
                reconciled += 1;
                if let Some(cache) = throttle.as_deref_mut() {
                    cache.remove(entry.id);
                }
            }
        }
    }

    reconciled
}

/// Canonical lowercase repository key for an active land-queue entry.
///
/// Keyed by the immutable `entry.repository` stored in SQLite rather than `projects.toml`
/// so registry reloads while a landing task is in flight cannot shift an entry's bucket.
pub fn canonical_entry_repository(entry: &LandQueueEntry) -> String {
    entry.repository.to_ascii_lowercase()
}

/// Sort due repository work items fairly: never-dispatched (`None`) first, then
/// least-recently-dispatched (`Some(seq)`), tie-breaking deterministically by `repo_key`.
pub(crate) fn order_repositories_fairly(
    work_items: &mut [RepositoryLandWork],
    last_dispatched: &BTreeMap<String, u64>,
) {
    work_items.sort_by(|a, b| {
        let a_seq = last_dispatched.get(&a.repo_key).copied();
        let b_seq = last_dispatched.get(&b.repo_key).copied();
        a_seq.cmp(&b_seq).then_with(|| a.repo_key.cmp(&b.repo_key))
    });
}

/// Plan per-repository landing work for repositories not currently in flight.
///
/// Purely SQLite-backed (performs no GitHub network calls) so `Controller::run_tick`
/// never blocks on network I/O while scheduling idle repositories.
#[tracing::instrument(skip_all, name = "land.plan")]
pub async fn plan_idle_repository_land_work(
    deps: &LandQueueDeps,
    registry: &ProjectRegistry,
    in_flight: &InFlightLandFilter,
) -> Result<Vec<RepositoryLandWork>> {
    let active = deps.db.active_land_queue().await?;
    let idle_active: Vec<LandQueueEntry> = active
        .into_iter()
        .filter(|e| !in_flight.is_in_flight(e))
        .collect();
    if idle_active.is_empty() {
        return Ok(Vec::new());
    }

    let by_repo = group_entries_by_repository(idle_active);
    Ok(by_repo
        .into_iter()
        .map(|(repo_key, target_groups)| {
            let mut target_ids = BTreeSet::new();
            let mut entry_ids = BTreeSet::new();
            let target_work = target_groups
                .into_iter()
                .map(|(target_id, entries)| {
                    target_ids.insert(target_id.clone());
                    for entry in &entries {
                        entry_ids.insert(entry.id);
                    }
                    let profile = registry.targets.get(&target_id).cloned();
                    (target_id, profile, entries)
                })
                .collect();
            RepositoryLandWork {
                repo_key,
                target_ids,
                entry_ids,
                target_work,
            }
        })
        .collect())
}

/// Execute all target queues belonging to a single repository strictly sequentially,
/// reconciling any `blocked` stack children for this repository first.
#[tracing::instrument(skip_all, name = "land.repository", fields(repo = %work.repo_key, targets = work.target_ids.len()))]
pub async fn run_repository_land_work(
    deps: &LandQueueDeps,
    registry: &ProjectRegistry,
    work: RepositoryLandWork,
    cancel: CancellationToken,
) -> LandQueueTickReport {
    let mut repo_report = LandQueueTickReport::default();
    let has_blocked = work
        .target_work
        .iter()
        .any(|(_, _, entries)| entries.iter().any(|e| e.state == LandQueueState::Blocked));
    let target_work = if has_blocked && !cancel.is_cancelled() {
        let repo_entries: Vec<&LandQueueEntry> = work
            .target_work
            .iter()
            .flat_map(|(_, _, entries)| entries.iter())
            .collect();
        let changed =
            reconcile_blocked_children(deps, registry, &repo_entries, &mut repo_report).await;
        if changed {
            match deps.db.active_land_queue().await {
                Ok(active) => {
                    let refreshed: Vec<LandQueueEntry> = active
                        .into_iter()
                        .filter(|e| {
                            work.entry_ids.contains(&e.id)
                                && canonical_entry_repository(e) == work.repo_key
                        })
                        .collect();
                    group_entries_by_repository(refreshed)
                        .remove(&work.repo_key)
                        .unwrap_or_default()
                        .into_iter()
                        .map(|(target_id, entries)| {
                            let profile = registry.targets.get(&target_id).cloned();
                            (target_id, profile, entries)
                        })
                        .collect()
                }
                Err(err) => {
                    tracing::warn!(
                        repo = %work.repo_key,
                        error = %err,
                        "order-up land queue: failed to reload active entries after blocked-child reconciliation"
                    );
                    work.target_work
                }
            }
        } else {
            work.target_work
        }
    } else {
        work.target_work
    };

    for (target_id, profile, entries) in target_work {
        if cancel.is_cancelled() {
            break;
        }
        let target_span =
            tracing::info_span!("land.target", target_id = %target_id, entries = entries.len());
        let sub =
            process_target_land_queue(deps, &target_id, profile.as_ref(), entries, cancel.clone())
                .instrument(target_span)
                .await;
        if sub.merged > 0 && !cancel.is_cancelled() {
            if let Some(ref prof) = profile {
                let _ = spawn_post_merge_prune(
                    &deps.config,
                    Arc::clone(&deps.db),
                    Arc::clone(&deps.worktree_hygiene),
                    &target_id,
                    prof,
                );
            }
        }
        repo_report.merged += sub.merged;
        repo_report.dequeued += sub.dequeued;
        repo_report.advanced += sub.advanced;
    }
    repo_report
}

/// Single-tick integration-test entry point using an isolated per-call throttle.
/// Production [`crate::Controller`] ticks call [`process_land_queue_tick_with_throttle`]
/// with the controller-owned [`DequeuedReconcileThrottle`].
#[doc(hidden)]
pub async fn process_land_queue_tick(
    deps: &LandQueueDeps,
    registry: &Arc<ProjectRegistry>,
    cancel: CancellationToken,
) -> Result<LandQueueTickReport> {
    let mut throttle = DequeuedReconcileThrottle::default();
    process_land_queue_tick_with_throttle(deps, registry, cancel, Some(&mut throttle)).await
}

/// Controller-owned variant reusing a persistent cooldown throttle across inline ticks.
/// Passing `None` skips dequeued reconciliation when a background reconcile task is already active.
#[tracing::instrument(skip_all, name = "land.tick")]
pub(crate) async fn process_land_queue_tick_with_throttle(
    deps: &LandQueueDeps,
    registry: &Arc<ProjectRegistry>,
    cancel: CancellationToken,
    throttle: Option<&mut DequeuedReconcileThrottle>,
) -> Result<LandQueueTickReport> {
    if let Some(throttle) = throttle {
        let _ = reconcile_dequeued_entries_with_throttle(deps, registry, cancel.clone(), throttle)
            .await;
    }
    let work_items =
        plan_idle_repository_land_work(deps, registry, &InFlightLandFilter::default()).await?;
    let mut report = LandQueueTickReport::default();
    if work_items.is_empty() {
        return Ok(report);
    }

    let mut join_set = tokio::task::JoinSet::new();
    for work in work_items {
        if cancel.is_cancelled() {
            break;
        }
        let deps_c = deps.clone();
        let registry_c = Arc::clone(registry);
        let cancel_c = cancel.clone();
        join_set.spawn(async move {
            if cancel_c.is_cancelled() {
                return LandQueueTickReport::default();
            }
            run_repository_land_work(&deps_c, &registry_c, work, cancel_c).await
        });
    }

    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok(repo_report) => {
                report.merged += repo_report.merged;
                report.dequeued += repo_report.dequeued;
                report.advanced += repo_report.advanced;
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "order-up land queue: repository landing task panicked"
                );
            }
        }
    }

    Ok(report)
}

/// Group active entries by canonical lowercase `entry.repository`, then by `target_id`.
fn group_entries_by_repository(
    active: Vec<LandQueueEntry>,
) -> BTreeMap<String, Vec<(String, Vec<LandQueueEntry>)>> {
    let mut by_repo_and_target: BTreeMap<String, BTreeMap<String, Vec<LandQueueEntry>>> =
        BTreeMap::new();
    for entry in active {
        let repo_key = canonical_entry_repository(&entry);
        by_repo_and_target
            .entry(repo_key)
            .or_default()
            .entry(entry.target_id.clone())
            .or_default()
            .push(entry);
    }

    by_repo_and_target
        .into_iter()
        .map(|(repo_key, by_target)| (repo_key, by_target.into_iter().collect()))
        .collect()
}

/// Process at most one active landing operation for a single enrolled repository target.
async fn process_target_land_queue(
    deps: &LandQueueDeps,
    target_id: &str,
    profile: Option<&TargetProfile>,
    entries: Vec<LandQueueEntry>,
    cancel: CancellationToken,
) -> LandQueueTickReport {
    let mut report = LandQueueTickReport::default();
    if cancel.is_cancelled() {
        return report;
    }
    let Some(profile) = profile else {
        // Target no longer enrolled: dequeue waiting entries cleanly.
        for entry in entries {
            dequeue_entry(
                deps,
                &entry,
                FailureKind::Other,
                format!("Target `{target_id}` is no longer enrolled"),
                Vec::new(),
                false,
            )
            .await;
            report.dequeued += 1;
        }
        return report;
    };

    if profile.uses_git_queue() {
        for entry in entries {
            dequeue_entry(
                deps,
                &entry,
                FailureKind::Other,
                "Target now requires a reviewed Git queue entry".into(),
                Vec::new(),
                false,
            )
            .await;
            report.dequeued += 1;
        }
        return report;
    }

    if profile.merge.mode != MergeMode::Manual {
        for entry in &entries {
            if let Err(error) =
                crate::controller::verify_land_policy(&deps.db, profile, entry).await
            {
                dequeue_entry(
                    deps,
                    entry,
                    FailureKind::Other,
                    format!("Review or approval is no longer valid: {error}"),
                    Vec::new(),
                    false,
                )
                .await;
                report.dequeued += 1;
                return report;
            }
        }
    }

    // 1. If any entry is already in `waiting_checks`, advance it first.
    if let Some(waiting) = entries
        .iter()
        .find(|e| e.state == LandQueueState::WaitingChecks)
    {
        match advance_waiting_checks(deps, profile, waiting, &cancel).await {
            Ok(AdvanceOutcome::Merged) => report.merged += 1,
            Ok(AdvanceOutcome::Dequeued) => report.dequeued += 1,
            Ok(AdvanceOutcome::Requeued) => report.advanced += 1,
            Ok(AdvanceOutcome::Waiting | AdvanceOutcome::Cancelled) => {}
            Err(err) => {
                if handle_waiting_checks_poll_error(
                    deps,
                    waiting,
                    err,
                    &cancel,
                    "waiting_checks poll",
                )
                .await
                    == AdvanceOutcome::Dequeued
                {
                    report.dequeued += 1;
                }
            }
        }
        return report;
    }

    // 2. Recover any interrupted `rebasing` / `verifying` / `merging` entry by checking
    //    whether this exact target candidate merged on GitHub, dequeuing on external
    //    head/base mismatch so wrong-head or wrong-base merges never count as target
    //    landings, otherwise returning it to `queued`.
    if let Some(in_progress) = entries.iter().find(|e| {
        matches!(
            e.state,
            LandQueueState::Rebasing | LandQueueState::Verifying | LandQueueState::Merging
        )
    }) {
        if let Ok(info) = deps
            .github
            .inspect_pr_for_landing(&in_progress.repository, in_progress.pr_number)
            .await
        {
            if info.state == PullRequestState::Merged {
                match classify_interrupted_merged_pr(
                    in_progress,
                    &profile.branch,
                    &info.head_ref_oid,
                    &info.base_ref_name,
                ) {
                    InterruptedMergeRecovery::ConfirmedTargetLanding => {
                        if deps
                            .db
                            .update_land_queue_state(UpdateLandQueueStateRequest {
                                id: in_progress.id,
                                state: LandQueueState::Merged,
                                rebased_head: Some(info.head_ref_oid),
                                patch_id: None,
                                reason: Some("Merged on GitHub.".to_owned()),
                                failing_checks: None,
                                batch_id: None,
                                failure_card: None,
                            })
                            .await
                            .unwrap_or(false)
                        {
                            clear_entry_transient_state(&deps.db, in_progress.id).await;
                        }
                        report.merged += 1;
                        return report;
                    }
                    InterruptedMergeRecovery::ExternalMismatch {
                        expected_head,
                        expected_base_branch,
                        observed_head,
                        observed_base_branch,
                    } => {
                        let reason = format!(
                            "EXTERNAL_MERGE_MISMATCH: interrupted {:?} entry merged externally on `{}` with head `{}` (expected `{}` / `{}`); not counted as a verified target landing.",
                            in_progress.state,
                            observed_base_branch,
                            short(&observed_head),
                            expected_base_branch,
                            short(&expected_head),
                        );
                        dequeue_entry(
                            deps,
                            in_progress,
                            FailureKind::Other,
                            reason.clone(),
                            Vec::new(),
                            true,
                        )
                        .await;
                        clear_entry_transient_state(&deps.db, in_progress.id).await;
                        let _ = deps
                            .db
                            .invalidate_speculative_lanes_for_entry(in_progress.id, reason)
                            .await;
                        report.dequeued += 1;
                        return report;
                    }
                }
            }
        }
        let _ = deps
            .db
            .invalidate_interrupted_speculative_lanes_for_repo(
                in_progress.repository.clone(),
                "Recovered interrupted landing attempt; invalidating in-flight speculative lanes."
                    .to_owned(),
            )
            .await;
        if deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: in_progress.id,
                state: LandQueueState::Queued,
                rebased_head: None,
                patch_id: None,
                reason: Some("Recovered interrupted landing attempt; retrying.".to_owned()),
                failing_checks: None,
                batch_id: Some(None),
                failure_card: None,
            })
            .await
            .unwrap_or(false)
        {
            clear_batch_waiting_receipt(deps, in_progress.id).await;
        }
        report.advanced += 1;
        return report;
    }

    // 3. If the leading queued entry already has a `passed` speculative lane receipt,
    //    promote consecutive ready entries in order before launching a new wave.
    let queued_entries: Vec<&LandQueueEntry> = entries
        .iter()
        .filter(|e| e.state == LandQueueState::Queued)
        .collect();
    // Fast-forward needs a single, exactly verified SHA. A controller-owned
    // head rewrite must also stay tied to one reviewed entry in automatic modes.
    if profile.merge.land == LandStrategy::FastForward || profile.merge.mode != MergeMode::Manual {
        if let Some(&first) = queued_entries.first() {
            run_single_entry_with_retry(
                deps,
                profile,
                first,
                cancel,
                &mut report,
                "single verified head",
            )
            .await;
        }
        return report;
    }
    if let Some(&first_queued) = queued_entries.first() {
        if deps
            .db
            .latest_passed_speculative_lane(first_queued.id)
            .await
            .ok()
            .flatten()
            .is_some()
        {
            for &candidate in &queued_entries {
                if cancel.is_cancelled() {
                    break;
                }
                let has_receipt = deps
                    .db
                    .latest_passed_speculative_lane(candidate.id)
                    .await
                    .ok()
                    .flatten()
                    .is_some();
                if !has_receipt {
                    break;
                }
                match run_single_entry_with_retry(
                    deps,
                    profile,
                    candidate,
                    cancel.clone(),
                    &mut report,
                    "speculative promotion step",
                )
                .await
                {
                    SingleRunOutcome::Merged => {}
                    SingleRunOutcome::Dequeued
                    | SingleRunOutcome::Waiting
                    | SingleRunOutcome::Requeued => break,
                }
            }
            return report;
        }
    }

    // 3b. If any queued entry has an unreconciled `land_pending_push:{id}` from an earlier
    //     ambiguous `force_push_lease`, route the leading entry serially before batch or
    //     speculative-train planning so it is reconciled rather than falsely dequeued.
    if let Some(&first_queued) = queued_entries.first() {
        let mut has_pending_push = false;
        for &candidate in &queued_entries {
            if load_pending_push_head(deps, candidate.id).await.is_some() {
                has_pending_push = true;
                break;
            }
        }
        if has_pending_push {
            let _ = run_single_entry_with_retry(
                deps,
                profile,
                first_queued,
                cancel.clone(),
                &mut report,
                "pending-push reconciliation step",
            )
            .await;
            return report;
        }
    }
    drop(queued_entries);

    // 4. Optional speculative parallel landing lanes (`land_speculative_lanes` >= 2, no upper
    //    ceiling; defaults to 4 in remote mode and 1 on single-host builders).
    //    Resumed stack children (`stack_base`) and `skill-consolidate` PRs never join batches
    //    or speculative trains: they land strictly serially as singletons.
    let plannable = filter_plannable_entries(deps, entries).await;
    // A speculative or combined tip cannot supply an Actions check for each published SHA.
    let named_check = deps.config.required_actions_checks(profile).is_some();
    let spec_lanes = if named_check {
        1
    } else {
        deps.config.land_speculative_lanes.max(1)
    };
    if spec_lanes >= 2 {
        let train_indices = plan_speculative_train(&plannable, spec_lanes);
        if train_indices.len() >= 2 {
            let mut slots: Vec<Option<LandQueueEntry>> = plannable.into_iter().map(Some).collect();
            let train: Vec<LandQueueEntry> = train_indices
                .into_iter()
                .filter_map(|idx| slots[idx].take())
                .collect();
            let train_span = tracing::info_span!(
                "land.speculative",
                repo = %profile.repository,
                candidates = train.len()
            );
            match process_speculative_train(deps, profile, &train, cancel.clone())
                .instrument(train_span)
                .await
            {
                Ok(sub) => {
                    report.merged += sub.merged;
                    report.dequeued += sub.dequeued;
                    report.advanced += sub.advanced;
                }
                Err(err) if cancel.is_cancelled() => {
                    tracing::info!(
                        target = %target_id,
                        error = %err,
                        "order-up land queue: speculative train interrupted by controller shutdown; preserving active entries"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        target = %target_id,
                        error = %err,
                        "order-up land queue: speculative train failed; resetting pending entries"
                    );
                    let _ = deps
                        .db
                        .invalidate_interrupted_speculative_lanes_for_repo(
                            train[0].repository.clone(),
                            format!("Speculative train errored: {err}"),
                        )
                        .await;
                    let train_ids: Vec<i64> = train.iter().map(|e| e.id).collect();
                    reset_non_settled_entries(
                        deps,
                        &train_ids,
                        "Speculative train errored; returned to queue.",
                    )
                    .await;
                    report.advanced += 1;
                }
            }
            return report;
        }
    }

    // 5. Plan next serial entry or optional small batch (batch_size >= 1, no upper ceiling).
    let batch_size = if named_check {
        1
    } else {
        deps.config.land_batch_size.max(1)
    };
    let batch_indices = plan_land_batch(&plannable, batch_size);
    if batch_indices.is_empty() {
        return report;
    }
    if let CoalesceDecision::Wait { remaining_secs } = coalesce_decision(
        &plannable,
        batch_size,
        deps.config.land_coalesce_secs,
        OffsetDateTime::now_utc(),
    ) {
        tracing::debug!(
            target = %target_id,
            remaining_secs,
            "order-up land queue: coalescing short batch"
        );
        return report;
    }
    let mut slots: Vec<Option<LandQueueEntry>> = plannable.into_iter().map(Some).collect();
    let batch: Vec<LandQueueEntry> = batch_indices
        .into_iter()
        .filter_map(|idx| slots[idx].take())
        .collect();

    if batch.len() >= 2 {
        let batch_ids: Vec<i64> = batch.iter().map(|e| e.id).collect();
        let batch_span = tracing::info_span!("land.batch", size = batch.len());
        match Box::pin(process_batch(deps, profile, batch, cancel.clone()))
            .instrument(batch_span)
            .await
        {
            Ok(sub) => {
                report.merged += sub.merged;
                report.dequeued += sub.dequeued;
                report.advanced += sub.advanced;
            }
            Err(err) if cancel.is_cancelled() => {
                tracing::info!(
                    target = %target_id,
                    error = %err,
                    "order-up land queue: batch execution interrupted by controller shutdown; preserving active entries"
                );
            }
            Err(err) => {
                tracing::warn!(
                    target = %target_id,
                    error = %err,
                    "order-up land queue: batch execution failed; falling back to single-PR landing"
                );
                reset_non_settled_entries(
                    deps,
                    &batch_ids,
                    "Batch check errored; split into individual landing runs.",
                )
                .await;
                report.advanced += 1;
            }
        }
    } else {
        let _ = run_single_entry_with_retry(
            deps,
            profile,
            &batch[0],
            cancel.clone(),
            &mut report,
            "single-PR landing step",
        )
        .await;
    }

    report
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdvanceOutcome {
    Merged,
    Dequeued,
    Waiting,
    Cancelled,
    Requeued,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SingleRunOutcome {
    Merged,
    Dequeued,
    Waiting,
    Requeued,
}

const POLICY_REFUSAL_MARKERS: &[&str] = &[
    "Verification policy changes require manual review",
    "Verification policy changed",
    "Controller and verifier stage policies differ",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LandExecErrorClass {
    Cancelled,
    PolicyRefusal,
    Conflict,
    Transient,
}

fn classify_land_exec_error(err: &anyhow::Error, cancel: &CancellationToken) -> LandExecErrorClass {
    if cancel.is_cancelled()
        || err.chain().any(|cause| {
            matches!(
                cause.downcast_ref::<AdapterError>(),
                Some(AdapterError::Cancelled { .. })
            )
        })
    {
        return LandExecErrorClass::Cancelled;
    }
    let full_msg = format!("{err:#}");
    if full_msg.contains("REBASE_CONFLICT:") {
        return LandExecErrorClass::Conflict;
    }
    if err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<AdapterError>(),
            Some(AdapterError::Refused { .. })
        )
    }) || POLICY_REFUSAL_MARKERS.iter().any(|m| full_msg.contains(m))
    {
        return LandExecErrorClass::PolicyRefusal;
    }
    LandExecErrorClass::Transient
}

fn detect_policy_refusal_in_log(log_path: &Path) -> Option<&'static str> {
    let mut file = std::fs::File::open(log_path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(8192);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::with_capacity((len - start) as usize);
    file.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    POLICY_REFUSAL_MARKERS
        .iter()
        .copied()
        .find(|marker| text.contains(marker))
}

fn map_verifier_run_error(err: AdapterError, log_path: &Path) -> AdapterError {
    if matches!(
        err,
        AdapterError::Refused { .. }
            | AdapterError::Cancelled { .. }
            | AdapterError::SandboxInfra { .. }
    ) {
        return err;
    }
    if let Some(marker) = detect_policy_refusal_in_log(log_path) {
        return AdapterError::refused(None, marker);
    }
    err
}

fn exec_error_setting_key(entry_id: i64) -> String {
    format!("land_exec_errors:{entry_id}")
}

fn pending_push_setting_key(entry_id: i64) -> String {
    format!("land_pending_push:{entry_id}")
}

fn controller_heads_setting_key(entry_id: i64) -> String {
    format!("land_controller_heads:{entry_id}")
}

/// Bounded controller-owned head history across all permitted base advances
/// (`merge_recovery::MAX_BASE_ADVANCES`) plus initial / recovery headroom.
const MAX_CONTROLLER_HEAD_HISTORY: usize = merge_recovery::MAX_BASE_ADVANCES as usize + 3;

fn skill_verification_binding_key(entry_id: i64) -> String {
    format!("land_skill_verification_binding:{entry_id}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SkillConsolidateVerificationBinding {
    run_id: String,
    attempt: i64,
    base_sha: String,
    verified_head: String,
    profile_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SkillAdmissionOutcome {
    Valid,
    RequeueForBaseDrift {
        verified_base: String,
        live_base: String,
    },
    Refuse(String),
}

/// Remember the verified head before merging it, so that settlement can tell
/// Order Up's own rebase from a replaced head. A failed write never affects the
/// merge, but it can leave the run's lessons unconsolidated for good.
async fn record_verified_landing_head(deps: &LandQueueDeps, entry: &LandQueueEntry, head: &str) {
    let Some(run_id) = entry.run_id.as_deref() else {
        return;
    };
    if let Err(error) = deps
        .db
        .set_setting(order_up_db::verified_landing_head_key(run_id), json!(head))
        .await
    {
        tracing::warn!(entry_id = entry.id, %error, "could not record the verified landing head");
    }
}

async fn load_pending_push_head(deps: &LandQueueDeps, entry_id: i64) -> Option<String> {
    deps.db
        .setting_value(&pending_push_setting_key(entry_id))
        .await
        .ok()
        .flatten()
        .and_then(|v| v.as_str().map(str::to_owned))
        .filter(|s| !s.is_empty())
}

async fn store_pending_push_head(deps: &LandQueueDeps, entry_id: i64, head: &str) -> Result<()> {
    deps.db
        .set_setting(pending_push_setting_key(entry_id), json!(head))
        .await
        .map_err(|err| anyhow::anyhow!("failed to persist pending push head: {err}"))
}

async fn clear_pending_push_head(deps: &LandQueueDeps, entry_id: i64) {
    let _ = deps
        .db
        .delete_setting(pending_push_setting_key(entry_id))
        .await;
}

async fn load_controller_heads(deps: &LandQueueDeps, entry_id: i64) -> Result<Vec<String>> {
    let Some(value) = deps
        .db
        .setting_value(&controller_heads_setting_key(entry_id))
        .await?
    else {
        return Ok(Vec::new());
    };
    let mut heads = Vec::new();
    match value {
        serde_json::Value::Array(items) => {
            for item in items {
                if let Some(sha) = item.as_str().filter(|s| is_full_hex_sha(s)) {
                    if !heads.iter().any(|h| h == sha) {
                        heads.push(sha.to_owned());
                    }
                }
            }
        }
        serde_json::Value::String(sha) if is_full_hex_sha(&sha) => {
            heads.push(sha);
        }
        _ => {}
    }
    Ok(heads)
}

async fn record_controller_head(deps: &LandQueueDeps, entry_id: i64, head: &str) -> Result<()> {
    if !is_full_hex_sha(head) {
        return Ok(());
    }
    let mut heads = load_controller_heads(deps, entry_id).await?;
    if !heads.iter().any(|h| h == head) {
        heads.push(head.to_owned());
        if heads.len() > MAX_CONTROLLER_HEAD_HISTORY {
            let overflow = heads.len() - MAX_CONTROLLER_HEAD_HISTORY;
            heads.drain(0..overflow);
        }
    }
    deps.db
        .set_setting(controller_heads_setting_key(entry_id), json!(heads))
        .await
        .map_err(|err| anyhow::anyhow!("failed to persist controller head history: {err}"))
}

async fn store_skill_verification_binding_if_effective_head(
    deps: &LandQueueDeps,
    entry_id: i64,
    expected_effective_head: &str,
    binding: &SkillConsolidateVerificationBinding,
) -> Result<LandQueueHeadGuardOutcome> {
    let encoded = serde_json::to_value(binding)?;
    deps.db
        .set_setting_if_land_queue_effective_head(
            entry_id,
            expected_effective_head.to_owned(),
            skill_verification_binding_key(entry_id),
            encoded,
        )
        .await
        .map_err(|err| anyhow::anyhow!("failed to persist skill verification binding: {err}"))
}

pub(super) fn effective_head_drift_refusal(
    phase: &str,
    actual: &str,
    expected: &str,
) -> anyhow::Error {
    anyhow::Error::new(AdapterError::refused(
        None,
        format!(
            "Verification policy changes require manual review: live queue effective head drifted {phase} ({} != {})",
            short(actual),
            short(expected),
        ),
    ))
}

async fn clear_skill_verification_binding(deps: &LandQueueDeps, entry_id: i64) {
    let _ = deps
        .db
        .delete_setting(skill_verification_binding_key(entry_id))
        .await;
}

/// Remove all transient per-entry Land Queue settings (`land_exec_errors:{id}`,
/// `land_pending_push:{id}`, `land_controller_heads:{id}`,
/// `land_skill_verification_binding:{id}`, `land_batch_waiting_receipt:{id}`,
/// `land_merge_recovery:{id}`, and `land_fast_forward:{id}`) when an entry
/// reaches a terminal state (merged, dequeued, or cancelled).
pub(crate) async fn clear_entry_transient_state(db: &OrderUpWriteDb, entry_id: i64) {
    let _ = db.delete_setting(exec_error_setting_key(entry_id)).await;
    let _ = db.delete_setting(pending_push_setting_key(entry_id)).await;
    let _ = db
        .delete_setting(controller_heads_setting_key(entry_id))
        .await;
    let _ = db
        .delete_setting(skill_verification_binding_key(entry_id))
        .await;
    let _ = db.delete_setting(batch_waiting_receipt_key(entry_id)).await;
    merge_recovery::clear(db, entry_id).await;
    let _ = db
        .delete_setting(format!("land_fast_forward:{entry_id}"))
        .await;
}

async fn load_exec_error_count(deps: &LandQueueDeps, entry: &LandQueueEntry) -> Result<u32> {
    let key = exec_error_setting_key(entry.id);
    let Some(val) = deps.db.setting_value(&key).await? else {
        return Ok(0);
    };
    let stored_head = val.get("head").and_then(|v| v.as_str()).unwrap_or_default();
    if stored_head != entry.queued_head {
        return Ok(0);
    }
    Ok(val
        .get("count")
        .and_then(|v| v.as_u64())
        .and_then(|n| u32::try_from(n).ok())
        .unwrap_or(0))
}

async fn store_exec_error_count(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    count: u32,
) -> Result<()> {
    let key = exec_error_setting_key(entry.id);
    deps.db
        .set_setting(
            key,
            json!({
                "head": entry.queued_head,
                "count": count,
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("failed to persist land exec error count: {err}"))
}

async fn clear_exec_error_count(deps: &LandQueueDeps, entry_id: i64) {
    let _ = deps
        .db
        .delete_setting(exec_error_setting_key(entry_id))
        .await;
}

async fn dequeue_exec_error_fail_closed(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    scrubbed_err: &str,
    persistence_note: &str,
    retries_spent: u32,
) -> SingleRunOutcome {
    let reason = format!(
        "Landing execution error (retry accounting unavailable; dequeued fail-closed): {scrubbed_err}"
    );
    let mut card = FailureCard::new(
        FailureKind::Other,
        reason.clone(),
        requeue_command_for(entry),
    );
    card.head = Some(
        entry
            .rebased_head
            .clone()
            .unwrap_or_else(|| entry.queued_head.clone()),
    );
    card.retries = retries_spent;
    card.notes = Some(persistence_note.to_owned());
    dequeue_entry_with_card(deps, entry, reason, Vec::new(), true, card).await;
    SingleRunOutcome::Dequeued
}

async fn reload_entry_for_card(deps: &LandQueueDeps, entry: &LandQueueEntry) -> LandQueueEntry {
    deps.db
        .latest_land_entry_for_pr(&entry.repository, entry.pr_number)
        .await
        .ok()
        .flatten()
        .filter(|latest| latest.id == entry.id)
        .unwrap_or_else(|| entry.clone())
}

async fn handle_single_entry_error(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    err: anyhow::Error,
    cancel: &CancellationToken,
    context: &str,
) -> SingleRunOutcome {
    let latest = reload_entry_for_card(deps, entry).await;
    let class = classify_land_exec_error(&err, cancel);
    let scrubbed_err = scrub_secrets(&format!("{err:#}"));
    match class {
        LandExecErrorClass::Cancelled => {
            tracing::info!(
                entry_id = latest.id,
                pr = latest.pr_number,
                context,
                "order-up land queue: landing interrupted; returning entry to queued"
            );
            let _ = deps
                .db
                .update_land_queue_state(UpdateLandQueueStateRequest {
                    id: latest.id,
                    state: LandQueueState::Queued,
                    rebased_head: None,
                    patch_id: None,
                    reason: Some("Landing interrupted; returned to queue.".to_owned()),
                    failing_checks: None,
                    batch_id: Some(None),
                    failure_card: None,
                })
                .await;
            SingleRunOutcome::Requeued
        }
        LandExecErrorClass::Conflict => {
            tracing::warn!(
                entry_id = latest.id,
                pr = latest.pr_number,
                context,
                error = %scrubbed_err,
                "order-up land queue: permanent conflict; dequeuing"
            );
            dequeue_entry(
                deps,
                &latest,
                FailureKind::Conflict,
                scrubbed_err,
                Vec::new(),
                true,
            )
            .await;
            SingleRunOutcome::Dequeued
        }
        LandExecErrorClass::PolicyRefusal => {
            tracing::warn!(
                entry_id = latest.id,
                pr = latest.pr_number,
                context,
                error = %scrubbed_err,
                "order-up land queue: permanent policy refusal; dequeuing immediately"
            );
            let reason = format!("POLICY_REFUSAL: {scrubbed_err}");
            let mut card = FailureCard::new(
                FailureKind::Other,
                reason.clone(),
                requeue_command_for(&latest),
            );
            card.head = Some(
                latest
                    .rebased_head
                    .clone()
                    .unwrap_or_else(|| latest.queued_head.clone()),
            );
            card.notes = Some(
                "Permanent policy refusal; manual review required before re-queueing.".to_owned(),
            );
            dequeue_entry_with_card(deps, &latest, reason, Vec::new(), true, card).await;
            SingleRunOutcome::Dequeued
        }
        LandExecErrorClass::Transient => {
            let prior_errors = match load_exec_error_count(deps, &latest).await {
                Ok(count) => count,
                Err(db_err) => {
                    tracing::warn!(
                        entry_id = latest.id,
                        pr = latest.pr_number,
                        context,
                        db_error = %db_err,
                        error = %scrubbed_err,
                        "order-up land queue: failed to read retry counter; dequeuing fail-closed"
                    );
                    return dequeue_exec_error_fail_closed(
                        deps,
                        &latest,
                        &scrubbed_err,
                        "Could not read execution-error retry count from database; dequeued fail-closed.",
                        0,
                    )
                    .await;
                }
            };
            match decide_exec_error_retry(prior_errors, deps.config.land_exec_error_retries) {
                ExecErrorDecision::Requeue {
                    attempt,
                    max_attempts,
                } => {
                    // Persist the incremented retry counter BEFORE returning the entry to `queued`
                    // so a persistence failure can never cause unbounded retries.
                    if let Err(db_err) = store_exec_error_count(deps, &latest, attempt).await {
                        tracing::warn!(
                            entry_id = latest.id,
                            pr = latest.pr_number,
                            context,
                            db_error = %db_err,
                            error = %scrubbed_err,
                            "order-up land queue: failed to persist retry counter; dequeuing fail-closed"
                        );
                        return dequeue_exec_error_fail_closed(
                            deps,
                            &latest,
                            &scrubbed_err,
                            "Could not persist execution-error retry count; dequeued fail-closed.",
                            prior_errors,
                        )
                        .await;
                    }
                    match deps
                        .db
                        .update_land_queue_state(UpdateLandQueueStateRequest {
                            id: latest.id,
                            state: LandQueueState::Queued,
                            rebased_head: None,
                            patch_id: None,
                            reason: Some(format!(
                                "Transient landing execution error (attempt {attempt}/{max_attempts}); requeued for automatic retry: {scrubbed_err}"
                            )),
                            failing_checks: None,
                            batch_id: Some(None),
                            failure_card: None,
                        })
                        .await
                    {
                        Ok(true) => {
                            tracing::warn!(
                                entry_id = latest.id,
                                pr = latest.pr_number,
                                context,
                                attempt,
                                max_attempts,
                                error = %scrubbed_err,
                                "order-up land queue: transient execution error; requeuing for automatic retry"
                            );
                            SingleRunOutcome::Requeued
                        }
                        Ok(false) => {
                            // Entry was concurrently cancelled or settled; do not keep stale retry state.
                            clear_exec_error_count(deps, latest.id).await;
                            clear_pending_push_head(deps, latest.id).await;
                            SingleRunOutcome::Waiting
                        }
                        Err(db_err) => {
                            // Keep the incremented retry count (fail-closed) since the entry
                            // remains retryable on the next tick.
                            tracing::warn!(
                                entry_id = latest.id,
                                pr = latest.pr_number,
                                context,
                                attempt,
                                max_attempts,
                                db_error = %db_err,
                                error = %scrubbed_err,
                                "order-up land queue: failed to transition entry back to queued; retaining incremented retry count"
                            );
                            SingleRunOutcome::Waiting
                        }
                    }
                }
                ExecErrorDecision::Dequeue { retries_spent } => {
                    tracing::warn!(
                        entry_id = latest.id,
                        pr = latest.pr_number,
                        context,
                        retries_spent,
                        error = %scrubbed_err,
                        "order-up land queue: execution error retries exhausted; dequeuing"
                    );
                    let reason = if retries_spent > 0 {
                        format!(
                            "Landing execution error after {retries_spent} automatic retries: {scrubbed_err}"
                        )
                    } else {
                        format!("Landing execution error: {scrubbed_err}")
                    };
                    let mut card = FailureCard::new(
                        FailureKind::Other,
                        reason.clone(),
                        requeue_command_for(&latest),
                    );
                    card.head = Some(
                        latest
                            .rebased_head
                            .clone()
                            .unwrap_or_else(|| latest.queued_head.clone()),
                    );
                    card.retries = retries_spent;
                    if retries_spent > 0 {
                        card.notes = Some(format!(
                            "Automatic execution-error retries spent: {retries_spent}; transient error persisted."
                        ));
                    }
                    dequeue_entry_with_card(deps, &latest, reason, Vec::new(), true, card).await;
                    SingleRunOutcome::Dequeued
                }
            }
        }
    }
}

async fn handle_waiting_checks_poll_error(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    err: anyhow::Error,
    cancel: &CancellationToken,
    context: &str,
) -> AdvanceOutcome {
    let class = classify_land_exec_error(&err, cancel);
    let scrubbed_err = scrub_secrets(&format!("{err:#}"));
    match class {
        LandExecErrorClass::Cancelled => {
            tracing::info!(
                entry_id = entry.id,
                pr = entry.pr_number,
                context,
                "order-up land queue: waiting_checks poll interrupted; keeping waiting_checks"
            );
            AdvanceOutcome::Waiting
        }
        LandExecErrorClass::PolicyRefusal | LandExecErrorClass::Conflict => {
            if handle_single_entry_error(deps, entry, err, cancel, context).await
                == SingleRunOutcome::Dequeued
            {
                AdvanceOutcome::Dequeued
            } else {
                AdvanceOutcome::Waiting
            }
        }
        LandExecErrorClass::Transient => {
            let latest = reload_entry_for_card(deps, entry).await;
            let prior_errors = match load_exec_error_count(deps, &latest).await {
                Ok(count) => count,
                Err(db_err) => {
                    tracing::warn!(
                        entry_id = latest.id,
                        pr = latest.pr_number,
                        context,
                        db_error = %db_err,
                        error = %scrubbed_err,
                        "order-up land queue: failed to read waiting_checks retry counter; dequeuing fail-closed"
                    );
                    dequeue_exec_error_fail_closed(
                        deps,
                        &latest,
                        &scrubbed_err,
                        "Could not read execution-error retry count from database; dequeued fail-closed.",
                        0,
                    )
                    .await;
                    return AdvanceOutcome::Dequeued;
                }
            };
            match decide_exec_error_retry(prior_errors, deps.config.land_exec_error_retries) {
                ExecErrorDecision::Requeue {
                    attempt,
                    max_attempts,
                } => {
                    if let Err(db_err) = store_exec_error_count(deps, &latest, attempt).await {
                        tracing::warn!(
                            entry_id = latest.id,
                            pr = latest.pr_number,
                            context,
                            db_error = %db_err,
                            error = %scrubbed_err,
                            "order-up land queue: failed to persist waiting_checks retry counter; dequeuing fail-closed"
                        );
                        dequeue_exec_error_fail_closed(
                            deps,
                            &latest,
                            &scrubbed_err,
                            "Could not persist execution-error retry count; dequeued fail-closed.",
                            prior_errors,
                        )
                        .await;
                        return AdvanceOutcome::Dequeued;
                    }
                    let reason = format!(
                        "Transient waiting_checks poll error (attempt {attempt}/{max_attempts}); will retry on next tick: {scrubbed_err}"
                    );
                    match deps
                        .db
                        .update_land_queue_state(UpdateLandQueueStateRequest {
                            id: latest.id,
                            state: LandQueueState::WaitingChecks,
                            rebased_head: None,
                            patch_id: None,
                            reason: Some(reason),
                            failing_checks: None,
                            batch_id: None,
                            failure_card: None,
                        })
                        .await
                    {
                        Ok(true) => {
                            tracing::warn!(
                                entry_id = latest.id,
                                pr = latest.pr_number,
                                context,
                                attempt,
                                max_attempts,
                                error = %scrubbed_err,
                                "order-up land queue: transient waiting_checks poll error; retrying on next tick"
                            );
                            AdvanceOutcome::Waiting
                        }
                        Ok(false) => {
                            clear_exec_error_count(deps, latest.id).await;
                            AdvanceOutcome::Waiting
                        }
                        Err(db_err) => {
                            // Keep the incremented retry count (fail-closed) since the entry
                            // remains in `waiting_checks` and will be retried on the next tick.
                            tracing::warn!(
                                entry_id = latest.id,
                                pr = latest.pr_number,
                                context,
                                attempt,
                                max_attempts,
                                db_error = %db_err,
                                error = %scrubbed_err,
                                "order-up land queue: failed to update waiting_checks reason; retaining incremented retry count"
                            );
                            AdvanceOutcome::Waiting
                        }
                    }
                }
                ExecErrorDecision::Dequeue { retries_spent } => {
                    tracing::warn!(
                        entry_id = latest.id,
                        pr = latest.pr_number,
                        context,
                        retries_spent,
                        error = %scrubbed_err,
                        "order-up land queue: waiting_checks poll retries exhausted; dequeuing"
                    );
                    let reason = if retries_spent > 0 {
                        format!(
                            "Landing execution error after {retries_spent} automatic retries: {scrubbed_err}"
                        )
                    } else {
                        format!("Landing execution error: {scrubbed_err}")
                    };
                    let mut card = FailureCard::new(
                        FailureKind::Other,
                        reason.clone(),
                        requeue_command_for(&latest),
                    );
                    card.head = Some(
                        latest
                            .rebased_head
                            .clone()
                            .unwrap_or_else(|| latest.queued_head.clone()),
                    );
                    card.retries = retries_spent;
                    if retries_spent > 0 {
                        card.notes = Some(format!(
                            "Automatic execution-error retries spent: {retries_spent}; transient error persisted."
                        ));
                    }
                    dequeue_entry_with_card(deps, &latest, reason, Vec::new(), true, card).await;
                    AdvanceOutcome::Dequeued
                }
            }
        }
    }
}

async fn run_single_entry_with_retry(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    cancel: CancellationToken,
    report: &mut LandQueueTickReport,
    context: &str,
) -> SingleRunOutcome {
    let entry_span = tracing::info_span!("land.entry", entry_id = entry.id, pr = entry.pr_number);
    match Box::pin(process_single_entry(deps, profile, entry, cancel.clone()))
        .instrument(entry_span)
        .await
    {
        Ok(AdvanceOutcome::Merged) => {
            clear_exec_error_count(deps, entry.id).await;
            clear_pending_push_head(deps, entry.id).await;
            report.merged += 1;
            SingleRunOutcome::Merged
        }
        Ok(AdvanceOutcome::Dequeued) => {
            report.dequeued += 1;
            SingleRunOutcome::Dequeued
        }
        Ok(AdvanceOutcome::Requeued) => {
            report.advanced += 1;
            SingleRunOutcome::Requeued
        }
        Ok(AdvanceOutcome::Waiting | AdvanceOutcome::Cancelled) => SingleRunOutcome::Waiting,
        Err(err) => match handle_single_entry_error(deps, entry, err, &cancel, context).await {
            SingleRunOutcome::Requeued => {
                report.advanced += 1;
                SingleRunOutcome::Requeued
            }
            SingleRunOutcome::Dequeued => {
                report.dequeued += 1;
                SingleRunOutcome::Dequeued
            }
            other => other,
        },
    }
}

async fn initial_waiting_checks_poll(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    updated: &LandQueueEntry,
    cancel: &CancellationToken,
    context: &str,
) -> Result<AdvanceOutcome> {
    match Box::pin(advance_waiting_checks(deps, profile, updated, cancel)).await {
        Ok(outcome) => Ok(outcome),
        Err(err) => Ok(handle_waiting_checks_poll_error(deps, updated, err, cancel, context).await),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchWaitingReceipt {
    expected_base_tree: String,
    policy_hash: String,
    batch_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verified_head: Option<String>,
}

fn batch_waiting_receipt_key(entry_id: i64) -> String {
    format!("land_batch_waiting_receipt:{entry_id}")
}

async fn save_batch_waiting_receipt(
    deps: &LandQueueDeps,
    entry_id: i64,
    receipt: &BatchWaitingReceipt,
) -> Result<()> {
    deps.db
        .set_setting(
            batch_waiting_receipt_key(entry_id),
            serde_json::to_value(receipt)?,
        )
        .await?;
    Ok(())
}

async fn clear_batch_waiting_receipt(deps: &LandQueueDeps, entry_id: i64) {
    let _ = deps
        .db
        .delete_setting(batch_waiting_receipt_key(entry_id))
        .await;
}

enum WaitingReceiptCheck {
    NotBatch,
    Valid {
        verified_head: String,
        proof: typestate::BaseAndPolicyProof,
    },
    Requeue {
        batch_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum InterruptedMergeRecovery {
    ConfirmedTargetLanding,
    ExternalMismatch {
        expected_head: String,
        expected_base_branch: String,
        observed_head: String,
        observed_base_branch: String,
    },
}

/// Classifies an interrupted `Rebasing` / `Verifying` / `Merging` entry observed as
/// `PullRequestState::Merged` on GitHub during restart recovery.
///
/// Requires exact base-branch match (against both `target_branch` and `entry.base_branch`)
/// and, for interrupted `Merging` entries, exact head SHA match so wrong-head or wrong-base
/// external merges are never counted as verified target landings.
fn classify_interrupted_merged_pr(
    entry: &LandQueueEntry,
    target_branch: &str,
    observed_head: &str,
    observed_base_branch: &str,
) -> InterruptedMergeRecovery {
    let expected_head = entry.rebased_head.as_deref().unwrap_or(&entry.queued_head);
    let base_matches =
        observed_base_branch == target_branch && observed_base_branch == entry.base_branch;
    let head_matches = entry.state != LandQueueState::Merging || observed_head == expected_head;
    if base_matches && head_matches {
        InterruptedMergeRecovery::ConfirmedTargetLanding
    } else {
        InterruptedMergeRecovery::ExternalMismatch {
            expected_head: expected_head.to_owned(),
            expected_base_branch: target_branch.to_owned(),
            observed_head: observed_head.to_owned(),
            observed_base_branch: observed_base_branch.to_owned(),
        }
    }
}

/// Validates persisted batch receipt identity (`batch_id`, `verified_head`, base tree,
/// policy hash) against the queue entry before trusting it for merge authorization.
///
/// Fails closed whenever `entry.batch_id` or `receipt.verified_head` is missing or
/// mismatched so legacy/unproven receipts requeue for fresh verification.
fn validate_batch_receipt_identity(
    receipt: &BatchWaitingReceipt,
    entry: &LandQueueEntry,
    expected_head: &str,
) -> Option<String> {
    if receipt.expected_base_tree.len() != 40 || receipt.policy_hash.is_empty() {
        return None;
    }
    let entry_batch_id = entry.batch_id.as_deref()?;
    if entry_batch_id != receipt.batch_id {
        return None;
    }
    let receipt_head = receipt.verified_head.as_deref()?;
    if receipt_head != expected_head {
        return None;
    }
    Some(receipt_head.to_owned())
}

/// Revalidate a persisted `BatchWaitingReceipt` against live `origin/<profile.branch>`
/// and current `.order-up.toml` policy right before merging a `WaitingChecks` batch PR.
/// Fails closed if a batch entry (`entry.batch_id.is_some()`) is missing its receipt
/// or has a malformed/drifted receipt.
async fn revalidate_batch_waiting_receipt(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
) -> Result<WaitingReceiptCheck> {
    let Some(raw) = deps
        .db
        .setting_value(&batch_waiting_receipt_key(entry.id))
        .await?
    else {
        return match &entry.batch_id {
            Some(batch_id) => Ok(WaitingReceiptCheck::Requeue {
                batch_id: batch_id.clone(),
            }),
            None => Ok(WaitingReceiptCheck::NotBatch),
        };
    };
    let Ok(receipt) = serde_json::from_value::<BatchWaitingReceipt>(raw) else {
        return Ok(WaitingReceiptCheck::Requeue {
            batch_id: entry.batch_id.clone().unwrap_or_default(),
        });
    };
    let expected_head = entry.rebased_head.as_deref().unwrap_or(&entry.queued_head);
    let Some(verified_head) = validate_batch_receipt_identity(&receipt, entry, expected_head)
    else {
        return Ok(WaitingReceiptCheck::Requeue {
            batch_id: receipt.batch_id,
        });
    };

    let remote_url = deps
        .config
        .repositories
        .get(&entry.target_id)
        .cloned()
        .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));
    let work_dir = deps
        .config
        .state
        .join("land")
        .join(&entry.target_id)
        .join(format!("wait-check-{}", entry.id));
    if work_dir.exists() {
        let _ = std::fs::remove_dir_all(&work_dir);
    }
    let _work_dir_guard = WorkDirGuard(work_dir.clone());
    deps.git
        .prepare_checkout(
            &deps.config.state,
            &entry.target_id,
            &profile.repository,
            &profile.branch,
            &remote_url,
            &work_dir,
        )
        .await?;
    let live_base = deps.git.rev_parse(&work_dir, "HEAD").await?;
    let live_base_tree = deps
        .git
        .rev_parse(&work_dir, &format!("{live_base}^{{tree}}"))
        .await?;
    let fallback = deps.config.resolve_target_manifest(profile);
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let live_policy = plan_from_repo_with_fallback(
        deps.runner.as_ref(),
        &work_dir,
        &live_base,
        deps.config.types_dir.as_deref(),
        fallback_ref,
    )
    .await?;

    if live_base_tree == receipt.expected_base_tree && live_policy.hash == receipt.policy_hash {
        Ok(WaitingReceiptCheck::Valid {
            verified_head,
            proof: typestate::BaseAndPolicyProof::BatchReceipt {
                verified_base_tree: receipt.expected_base_tree,
                live_base_tree,
                verified_policy_hash: receipt.policy_hash,
                live_policy_hash: live_policy.hash,
            },
        })
    } else {
        Ok(WaitingReceiptCheck::Requeue {
            batch_id: receipt.batch_id,
        })
    }
}

struct ReadyPrEvidence {
    head_ref_oid: String,
    base_ref_name: String,
    squash_commit_body: Option<String>,
}

enum WaitingPrStatus {
    Settled(AdvanceOutcome),
    PendingChecks,
    AmbiguousReviewDecision,
    ReadyToMerge(ReadyPrEvidence),
}

/// Validate live GitHub PR metadata for a `WaitingChecks` entry.
/// Returns `ReadyToMerge` when the PR is open, unmoved, targeting `profile.branch`,
/// non-conflicting, and all required checks are green; `PendingChecks` when checks are
/// still pending; or `Settled(outcome)` when merged/dequeued.
async fn validate_waiting_pr_info(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
    info: &order_up_adapters::github::LandingPrInfo,
) -> Result<WaitingPrStatus> {
    if info.state == PullRequestState::Merged {
        if !info.base_ref_name.is_empty()
            && (info.base_ref_name != profile.branch || info.base_ref_name != entry.base_branch)
        {
            dequeue_entry(
                deps,
                entry,
                FailureKind::Other,
                format!(
                    "EXTERNAL_MERGE_MISMATCH: PR was merged into `{}` instead of target branch `{}`; not counted as a verified target landing.",
                    info.base_ref_name, profile.branch
                ),
                Vec::new(),
                true,
            )
            .await;
            clear_entry_transient_state(&deps.db, entry.id).await;
            let _ = deps
                .db
                .invalidate_speculative_lanes_for_entry(
                    entry.id,
                    "PR merged into non-target base branch.".to_owned(),
                )
                .await;
            return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Dequeued));
        }
        if let Err(err) = deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::Merged,
                rebased_head: Some(info.head_ref_oid.clone()),
                patch_id: None,
                reason: Some("Merged on GitHub.".to_owned()),
                failing_checks: None,
                batch_id: None,
                failure_card: None,
            })
            .await
        {
            tracing::warn!(
                entry_id = entry.id,
                pr = entry.pr_number,
                error = %err,
                "order-up land queue: PR already merged on GitHub but persisting Merged state failed; will retry on next tick"
            );
            return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Waiting));
        }
        clear_entry_transient_state(&deps.db, entry.id).await;
        let _ = deps
            .db
            .invalidate_speculative_lanes_for_entry(entry.id, "PR merged on GitHub.".to_owned())
            .await;
        return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Merged));
    }
    if info.state == PullRequestState::Closed {
        dequeue_entry(
            deps,
            entry,
            FailureKind::Other,
            "PR was closed.".to_owned(),
            Vec::new(),
            false,
        )
        .await;
        return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Dequeued));
    }
    if info.is_draft {
        dequeue_entry(
            deps,
            entry,
            FailureKind::Other,
            "PR was converted back to draft.".to_owned(),
            Vec::new(),
            true,
        )
        .await;
        return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Dequeued));
    }
    if info.base_ref_name != entry.base_branch
        || info.base_ref_name != profile.branch
        || (profile.merge.land == LandStrategy::FastForward && info.head_ref_name != entry.branch)
    {
        dequeue_entry(
            deps,
            entry,
            FailureKind::Other,
            format!(
                "PR base branch changed to `{}` (expected `{}`); retarget to `{}` and re-queue.",
                info.base_ref_name, profile.branch, profile.branch
            ),
            Vec::new(),
            true,
        )
        .await;
        return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Dequeued));
    }
    if info.head_ref_oid != expected_head {
        dequeue_entry(
            deps,
            entry,
            FailureKind::PushedAfterQueue,
            format!(
                "Branch received new commits after queueing (expected {}, found {}); re-queue when ready.",
                &expected_head[..expected_head.len().min(8)],
                &info.head_ref_oid[..info.head_ref_oid.len().min(8)]
            ),
            Vec::new(),
            true,
        )
        .await;
        return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Dequeued));
    }
    if !info.checks.failed.is_empty() {
        dequeue_entry(
            deps,
            entry,
            FailureKind::ChecksFailed,
            "CHECKS_FAILED: required checks failed on rebased commit.".to_owned(),
            info.checks.failed.clone(),
            true,
        )
        .await;
        return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Dequeued));
    }
    if info.mergeable.eq_ignore_ascii_case("CONFLICTING") {
        dequeue_entry(
            deps,
            entry,
            FailureKind::Conflict,
            "PR has merge conflicts against base branch; restack locally and re-queue.".to_owned(),
            Vec::new(),
            true,
        )
        .await;
        return Ok(WaitingPrStatus::Settled(AdvanceOutcome::Dequeued));
    }
    if info.review_decision.is_invalid() {
        return Ok(WaitingPrStatus::AmbiguousReviewDecision);
    }
    if info.checks.pending > 0 {
        return Ok(WaitingPrStatus::PendingChecks);
    }
    Ok(WaitingPrStatus::ReadyToMerge(ReadyPrEvidence {
        head_ref_oid: info.head_ref_oid.clone(),
        base_ref_name: info.base_ref_name.clone(),
        squash_commit_body: info.squash_commit_body.clone(),
    }))
}

async fn requeue_drifted_waiting_batch_entry(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    expected_head: &str,
    drifted_batch_id: String,
) -> Result<AdvanceOutcome> {
    // Persist the `Queued` transition atomically against `expected_head` BEFORE deleting
    // the waiting receipt so a transient DB write error leaves the receipt intact and a
    // drifted effective head is refused without overwriting `rebased_head`.
    match deps
        .db
        .update_land_queue_state_if_effective_head(
            UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::Queued,
                rebased_head: Some(expected_head.to_owned()),
                patch_id: None,
                reason: Some(
                    "Base branch or verification policy drifted while waiting for checks; returning to queue for fresh verification."
                        .to_owned(),
                ),
                failing_checks: Some(Vec::new()),
                batch_id: Some((!drifted_batch_id.is_empty()).then_some(drifted_batch_id)),
                failure_card: None,
            },
            expected_head.to_owned(),
        )
        .await?
    {
        LandQueueHeadGuardOutcome::Updated => {
            clear_batch_waiting_receipt(deps, entry.id).await;
            Ok(AdvanceOutcome::Requeued)
        }
        LandQueueHeadGuardOutcome::NotActive => {
            clear_batch_waiting_receipt(deps, entry.id).await;
            clear_skill_verification_binding(deps, entry.id).await;
            Ok(AdvanceOutcome::Cancelled)
        }
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            clear_batch_waiting_receipt(deps, entry.id).await;
            clear_skill_verification_binding(deps, entry.id).await;
            let reason = format!(
                "POLICY_REFUSAL: Verification policy changes require manual review (live queue effective head drifted while requeuing waiting batch entry: {} != {}).",
                short(&actual_effective_head),
                short(expected_head),
            );
            dequeue_entry(
                deps,
                entry,
                FailureKind::Other,
                reason.clone(),
                Vec::new(),
                true,
            )
            .await;
            merge_recovery::emit_event(&deps.db, entry, "policy_stopped", reason, true).await;
            Ok(AdvanceOutcome::Dequeued)
        }
    }
}

/// A queue tick holds a snapshot of projects.toml. Never authorize a write
/// from that snapshot if the target changed, disappeared or cannot be read.
async fn ensure_live_land_target(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
) -> Result<()> {
    anyhow::ensure!(
        !crate::builder_watcher::is_builder_reserved(deps.config.builder_slot_helper.as_deref())
            .await
            && !deps
                .db
                .read_handle()
                .read_execution_hold_strict()
                .await?
                .is_held(),
        "Execution is paused"
    );
    let config = Arc::clone(&deps.config);
    let registry = tokio::task::spawn_blocking(move || config.try_load_registry())
        .await?
        .map_err(|_| anyhow::anyhow!("Target enrollment could not be verified"))?;
    anyhow::ensure!(
        registry.targets.get(&entry.target_id) == Some(profile),
        "Target enrollment changed"
    );
    Ok(())
}

#[tracing::instrument(skip_all, name = "land.forge", fields(entry_id = entry.id, pr = entry.pr_number))]
async fn land_on_forge(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    ready_evidence: ReadyPrEvidence,
    live_info: &LandingPrInfo,
    proof: typestate::VerificationBindingProof,
) -> Result<AdvanceOutcome> {
    let expected_head = entry.rebased_head.as_deref().unwrap_or(&entry.queued_head);
    let patch_binding = if let Some(expected_patch) =
        entry.patch_id.as_deref().filter(|s| !s.is_empty())
    {
        if expected_head != entry.queued_head {
            match verify_rebased_patch_identity(deps, profile, entry, expected_head, expected_patch)
                .await
            {
                Ok(Some(live_patch)) => typestate::ReviewedPatchBinding::Verified {
                    patch_id: live_patch,
                },
                Ok(None) => {
                    return Ok(fail_merge(
                        deps,
                        entry,
                        expected_head,
                        FailureKind::Other,
                        format!(
                            "PATCH_CHANGED: live head `{}` no longer matches the originally reviewed patch `{}`; fresh verification and independent review required.",
                            short(expected_head),
                            short(expected_patch)
                        ),
                        0,
                        Some("Request a fresh independent review on the current PR head (kind=\"review\") before merging.".to_owned()),
                    )
                    .await);
                }
                Err(err) => {
                    let transient = err.chain().any(|cause| {
                        matches!(
                            cause.downcast_ref::<AdapterError>(),
                            Some(AdapterError::Unavailable { .. } | AdapterError::Timeout { .. })
                        )
                    });
                    if transient {
                        return Ok(
                            handle_merge_refusal(deps, profile, entry, expected_head, err).await,
                        );
                    }
                    return Ok(fail_merge(
                        deps,
                        entry,
                        expected_head,
                        FailureKind::Other,
                        format!(
                            "PATCH_CHANGED: could not verify reviewed patch identity for `{}`: {err}",
                            short(expected_head)
                        ),
                        0,
                        Some("Request a fresh independent review on the current PR head (kind=\"review\") before merging.".to_owned()),
                    )
                    .await);
                }
            }
        } else {
            typestate::ReviewedPatchBinding::UnrebasedHead
        }
    } else {
        typestate::ReviewedPatchBinding::NotRecorded
    };

    // Bind real validator outputs (live PR head/base, independently computed
    // reviewed patch identity, batch/single-entry base & policy proof, required
    // checks, and review policy) into the linear `VerifiedCandidate` typestate.
    let verified_candidate = typestate::PendingCandidate::from_entry(entry, &profile.branch)
        .bind_rebased(typestate::RebasedHeadProof {
            live_head: ready_evidence.head_ref_oid,
            base_branch: ready_evidence.base_ref_name,
            patch_binding,
        })
        .and_then(|rebased| rebased.bind_verification(proof))
        .map_err(|err| anyhow::anyhow!("land queue typestate violation: {err}"))?;

    let transition = match external_feedback::begin_merge(
        deps,
        profile,
        entry,
        expected_head,
        &verified_candidate,
        live_info,
    )
    .await?
    {
        Ok(transition) => transition,
        Err(AdvanceOutcome::Waiting) => return Ok(AdvanceOutcome::Waiting),
        Err(outcome) => {
            clear_batch_waiting_receipt(deps, entry.id).await;
            clear_skill_verification_binding(deps, entry.id).await;
            return Ok(outcome);
        }
    };
    match transition {
        LandQueueHeadGuardOutcome::Updated => {}
        LandQueueHeadGuardOutcome::NotActive => {
            clear_batch_waiting_receipt(deps, entry.id).await;
            clear_skill_verification_binding(deps, entry.id).await;
            return Ok(AdvanceOutcome::Cancelled);
        }
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            clear_batch_waiting_receipt(deps, entry.id).await;
            clear_skill_verification_binding(deps, entry.id).await;
            let reason = format!(
                "POLICY_REFUSAL: Verification policy changes require manual review (live queue effective head drifted before merge: {} != {}).",
                short(&actual_effective_head),
                short(expected_head),
            );
            dequeue_entry(
                deps,
                entry,
                FailureKind::Other,
                reason.clone(),
                Vec::new(),
                true,
            )
            .await;
            merge_recovery::emit_event(&deps.db, entry, "policy_stopped", reason, true).await;
            return Ok(AdvanceOutcome::Dequeued);
        }
    }

    let merge_method = to_pr_merge_method(profile.effective_merge_method());
    let commit_body_owned = if merge_method == PrMergeMethod::Rebase {
        None
    } else {
        let verified_by =
            crate::git_queue::verified_by_trailer_for_land_entry(&deps.db, entry, expected_head)
                .await;
        let existing = if merge_method == PrMergeMethod::Squash {
            ready_evidence.squash_commit_body.as_deref()
        } else {
            None
        };
        Some(order_up_core::git_queue::append_verified_by_trailer(
            existing,
            &verified_by,
        ))
    };
    let commit_body = commit_body_owned.as_deref();
    record_verified_landing_head(deps, entry, expected_head).await;
    match verified_candidate
        .execute_merge(|auth| async move {
            deps.github
                .merge_pr(
                    auth.repository(),
                    auth.pr_number(),
                    auth.expected_head(),
                    merge_method,
                    commit_body,
                )
                .await
                .map_err(Into::into)
        })
        .await
    {
        typestate::MergeExecutionOutcome::Landed(_landed) => {
            if let Err(err) = deps
                .db
                .update_land_queue_state(UpdateLandQueueStateRequest {
                    id: entry.id,
                    state: LandQueueState::Merged,
                    rebased_head: None,
                    patch_id: None,
                    reason: Some(format!("Merged verified commit `{expected_head}`.")),
                    failing_checks: Some(Vec::new()),
                    batch_id: None,
                    failure_card: None,
                })
                .await
            {
                tracing::warn!(
                    entry_id = entry.id,
                    pr = entry.pr_number,
                    error = %err,
                    "order-up land queue: GitHub merge succeeded but persisting Merged state failed; will reconcile on next tick"
                );
                return Ok(AdvanceOutcome::Waiting);
            }
            if let Ok(recovery) = merge_recovery::load(deps, entry.id).await {
                if recovery.retries + recovery.advances > 0 {
                    merge_recovery::emit_event(
                        &deps.db,
                        entry,
                        "merged",
                        format!(
                            "Merged `{}` after {} merge retries and {} base advances.",
                            &expected_head[..expected_head.len().min(8)],
                            recovery.retries,
                            recovery.advances
                        ),
                        false,
                    )
                    .await;
                }
            }
            clear_entry_transient_state(&deps.db, entry.id).await;
            Ok(AdvanceOutcome::Merged)
        }
        typestate::MergeExecutionOutcome::Uncertain(uncertain) => {
            Ok(reconcile_uncertain_merge(deps, profile, entry, expected_head, uncertain).await)
        }
    }
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(8)]
}

/// Reconcile an ambiguous forge merge via [`typestate::UncertainMerge::reconcile`]:
/// re-read live GitHub state once, distinguish confirmed landing of this exact
/// verified candidate from an external merge of a different candidate, and route
/// non-landed outcomes into durable refusal recovery.
async fn reconcile_uncertain_merge(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
    uncertain: typestate::UncertainMerge,
) -> AdvanceOutcome {
    let live = deps
        .github
        .inspect_pr_for_landing(&entry.repository, entry.pr_number)
        .await
        .ok();
    let probe = match live.as_ref() {
        Some(info) => match info.state {
            PullRequestState::Merged => typestate::LiveMergeProbe::Merged {
                observed_head: info.head_ref_oid.clone(),
                observed_base_branch: info.base_ref_name.clone(),
            },
            PullRequestState::Closed => typestate::LiveMergeProbe::ClosedNotMerged,
            PullRequestState::Open => typestate::LiveMergeProbe::StillOpen {
                live_head: info.head_ref_oid.clone(),
                base_moved: info.merge_state_status.eq_ignore_ascii_case("BEHIND"),
            },
        },
        None => typestate::LiveMergeProbe::ProbeUnavailable,
    };

    match uncertain.reconcile(probe) {
        typestate::ReconciledMergeOutcome::ConfirmedLanded(landed) => {
            if let Err(err) = deps
                .db
                .update_land_queue_state(UpdateLandQueueStateRequest {
                    id: landed.entry_id(),
                    state: LandQueueState::Merged,
                    rebased_head: Some(landed.merged_head().to_owned()),
                    patch_id: None,
                    reason: Some("Merged on GitHub.".to_owned()),
                    failing_checks: None,
                    batch_id: None,
                    failure_card: None,
                })
                .await
            {
                tracing::warn!(
                    entry_id = landed.entry_id(),
                    pr = landed.pr_number(),
                    error = %err,
                    "order-up land queue: uncertain merge confirmed on GitHub but persisting Merged state failed; will retry on next tick"
                );
                return AdvanceOutcome::Waiting;
            }
            clear_entry_transient_state(&deps.db, entry.id).await;
            let _ = deps
                .db
                .invalidate_speculative_lanes_for_entry(entry.id, "PR merged on GitHub.".to_owned())
                .await;
            AdvanceOutcome::Merged
        }
        typestate::ReconciledMergeOutcome::ExternallyMergedDifferentCandidate(mismatch) => {
            tracing::warn!(
                entry_id = mismatch.entry_id,
                pr = mismatch.pr_number,
                expected_head = %mismatch.expected_head,
                observed_head = %mismatch.observed_head,
                expected_base = %mismatch.expected_base_branch,
                observed_base = %mismatch.observed_base_branch,
                "order-up land queue: PR merged externally with different head or base than verified candidate"
            );
            let reason = format!(
                "EXTERNAL_MERGE_MISMATCH: PR merged externally on `{}` with head `{}` (expected `{}` / `{}`); not counted as a verified target landing.",
                mismatch.observed_base_branch,
                short(&mismatch.observed_head),
                mismatch.expected_base_branch,
                short(&mismatch.expected_head),
            );
            dequeue_entry(
                deps,
                entry,
                FailureKind::Other,
                reason.clone(),
                Vec::new(),
                true,
            )
            .await;
            clear_entry_transient_state(&deps.db, entry.id).await;
            let _ = deps
                .db
                .invalidate_speculative_lanes_for_entry(entry.id, reason)
                .await;
            AdvanceOutcome::Dequeued
        }
        typestate::ReconciledMergeOutcome::Closed(recovery)
        | typestate::ReconciledMergeOutcome::MustReenter(recovery) => {
            handle_merge_refusal_with_live(
                deps,
                profile,
                entry,
                expected_head,
                recovery.error,
                live,
            )
            .await
        }
    }
}

/// Decide what a refused (or ambiguous) merge means. Always re-reads GitHub first so a merge
/// that actually happened is reconciled instead of dequeued, then classifies the refusal:
/// pending checks and transient errors retry with persisted backoff, a moved base re-enters
/// the normal rebase/verify/wait cycle, and denials or exhausted budgets dequeue with context.
async fn handle_merge_refusal(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
    err: anyhow::Error,
) -> AdvanceOutcome {
    let live = deps
        .github
        .inspect_pr_for_landing(&entry.repository, entry.pr_number)
        .await
        .ok();
    handle_merge_refusal_with_live(deps, profile, entry, expected_head, err, live).await
}

async fn handle_merge_refusal_with_live(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
    err: anyhow::Error,
    live: Option<LandingPrInfo>,
) -> AdvanceOutcome {
    let scrubbed = scrub_secrets(&format!("{err:#}"));
    let mut failure = merge_recovery::classify_merge_error(&err);
    if let Some(info) = live {
        // Reconcile an ambiguous outcome, and let every external change (merged, closed,
        // draft, retargeted, new head, failed checks) settle through the normal waiting
        // rules. Mergeability is handled below so a conflict gets the rebase remediation.
        let conflicting = info.mergeable.eq_ignore_ascii_case("CONFLICTING");
        let behind = info.merge_state_status.eq_ignore_ascii_case("BEHIND");
        let mut settled = info;
        settled.mergeable = "UNKNOWN".to_owned();
        match validate_waiting_pr_info(deps, profile, entry, expected_head, &settled).await {
            Ok(WaitingPrStatus::Settled(outcome)) => return outcome,
            Ok(WaitingPrStatus::PendingChecks) if failure == MergeFailure::Ambiguous => {
                failure = MergeFailure::PendingChecks;
            }
            Ok(WaitingPrStatus::AmbiguousReviewDecision) if failure == MergeFailure::Ambiguous => {
                failure = MergeFailure::Transient;
            }
            _ => {}
        }
        if conflicting && failure != MergeFailure::Denied {
            failure = MergeFailure::Conflict;
        } else if matches!(
            failure,
            MergeFailure::PendingChecks | MergeFailure::Ambiguous
        ) && (behind
            || base_advanced_past_head(deps, profile, entry, expected_head).await)
        {
            // Pending checks or an ambiguous "not mergeable" refusal can hide a base
            // that advanced after our rebase: detect the advance and rebase again.
            failure = MergeFailure::BaseMoved;
        } else if failure == MergeFailure::Ambiguous {
            failure = MergeFailure::Denied;
        }
    } else if failure == MergeFailure::Ambiguous {
        failure = MergeFailure::Transient;
    }

    let mut recovery = match merge_recovery::load(deps, entry.id).await {
        Ok(state) => state,
        Err(db_err) => {
            tracing::warn!(entry_id = entry.id, error = %db_err, "order-up land queue: cannot read merge recovery state; dequeuing fail-closed");
            return fail_merge(
                deps,
                entry,
                expected_head,
                FailureKind::Other,
                format!(
                    "{} {scrubbed} (recovery state unreadable; dequeued fail-closed)",
                    merge_recovery::EXHAUSTED_PREFIX
                ),
                0,
                None,
            )
            .await;
        }
    };
    let now = deps.db.now().unix_timestamp();
    if recovery.first_at == 0 {
        recovery.first_at = now;
    }
    recovery.note_head(expected_head);
    recovery.last_kind = format!("{failure:?}");
    recovery.last_error = scrubbed.chars().take(400).collect();

    match failure {
        MergeFailure::CheckFailed => {
            return fail_merge(
                deps,
                entry,
                expected_head,
                FailureKind::ChecksFailed,
                format!(
                    "CHECKS_FAILED: GitHub reports a required check failed on {}: {scrubbed}",
                    short(expected_head)
                ),
                recovery.retries + recovery.advances,
                None,
            )
            .await;
        }
        MergeFailure::Denied => {
            return fail_merge(
                deps,
                entry,
                expected_head,
                FailureKind::Other,
                format!("{} {scrubbed}", merge_recovery::DENIED_PREFIX),
                recovery.retries + recovery.advances,
                Some("GitHub refused the controller's merge on permission, branch-protection or review policy. The queue never bypasses these. Ask a repository admin to fix the policy or merge manually; do not re-queue until then.".to_owned()),
            )
            .await;
        }
        MergeFailure::Other => {
            return fail_merge(
                deps,
                entry,
                expected_head,
                FailureKind::Other,
                format!("{} {scrubbed}", merge_recovery::LEGACY_PREFIX),
                recovery.retries + recovery.advances,
                None,
            )
            .await;
        }
        MergeFailure::PendingChecks | MergeFailure::Transient => {
            recovery.retries += 1;
            if recovery.retries > merge_recovery::MAX_MERGE_RETRIES {
                return exhaust_merge(deps, entry, expected_head, &recovery, &scrubbed).await;
            }
            recovery.next_at = now + merge_recovery::MergeRecovery::backoff_secs(recovery.retries);
            if let Err(db_err) = merge_recovery::store(deps, entry.id, &recovery).await {
                tracing::warn!(entry_id = entry.id, error = %db_err, "order-up land queue: cannot persist merge retry; dequeuing fail-closed");
                return exhaust_merge(deps, entry, expected_head, &recovery, &scrubbed).await;
            }
            let reason = format!(
                "Merge of `{}` refused ({:?}); waiting and retrying ({}/{}): {scrubbed}",
                short(expected_head),
                failure,
                recovery.retries,
                merge_recovery::MAX_MERGE_RETRIES
            );
            match hold_waiting(
                deps,
                entry,
                expected_head,
                LandQueueState::WaitingChecks,
                reason.clone(),
            )
            .await
            {
                LandQueueHeadGuardOutcome::Updated => {
                    merge_recovery::emit_event(&deps.db, entry, "retry", reason, false).await;
                    AdvanceOutcome::Waiting
                }
                LandQueueHeadGuardOutcome::NotActive => AdvanceOutcome::Waiting,
                LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                    actual_effective_head,
                } => {
                    clear_batch_waiting_receipt(deps, entry.id).await;
                    clear_skill_verification_binding(deps, entry.id).await;
                    let refusal = format!(
                        "POLICY_REFUSAL: Verification policy changes require manual review (live queue effective head drifted during merge retry: {} != {}).",
                        short(&actual_effective_head),
                        short(expected_head),
                    );
                    dequeue_entry(
                        deps,
                        entry,
                        FailureKind::Other,
                        refusal.clone(),
                        Vec::new(),
                        true,
                    )
                    .await;
                    merge_recovery::emit_event(&deps.db, entry, "policy_stopped", refusal, true)
                        .await;
                    AdvanceOutcome::Dequeued
                }
            }
        }
        MergeFailure::BaseMoved | MergeFailure::Conflict | MergeFailure::Ambiguous => {
            recovery.advances += 1;
            if recovery.advances > merge_recovery::MAX_BASE_ADVANCES {
                return exhaust_merge(deps, entry, expected_head, &recovery, &scrubbed).await;
            }
            recovery.next_at = 0;
            if let Err(db_err) = merge_recovery::store(deps, entry.id, &recovery).await {
                tracing::warn!(entry_id = entry.id, error = %db_err, "order-up land queue: cannot persist base advance; dequeuing fail-closed");
                return exhaust_merge(deps, entry, expected_head, &recovery, &scrubbed).await;
            }
            // Re-enter the normal cycle: lease-guarded rebase onto the new base, renewed
            // verification, then a wait for the required checks of the updated SHA.
            let reason = format!(
                "Base moved or merge refused for `{}` ({:?}); rebasing, reverifying and re-waiting ({}/{}): {scrubbed}",
                short(expected_head),
                failure,
                recovery.advances,
                merge_recovery::MAX_BASE_ADVANCES
            );
            match hold_waiting(
                deps,
                entry,
                expected_head,
                LandQueueState::Queued,
                reason.clone(),
            )
            .await
            {
                LandQueueHeadGuardOutcome::Updated => {
                    merge_recovery::emit_event(&deps.db, entry, "advance", reason, false).await;
                    AdvanceOutcome::Requeued
                }
                LandQueueHeadGuardOutcome::NotActive => AdvanceOutcome::Waiting,
                LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                    actual_effective_head,
                } => {
                    clear_batch_waiting_receipt(deps, entry.id).await;
                    clear_skill_verification_binding(deps, entry.id).await;
                    let refusal = format!(
                        "POLICY_REFUSAL: Verification policy changes require manual review (live queue effective head drifted during base-advance recovery: {} != {}).",
                        short(&actual_effective_head),
                        short(expected_head),
                    );
                    dequeue_entry(
                        deps,
                        entry,
                        FailureKind::Other,
                        refusal.clone(),
                        Vec::new(),
                        true,
                    )
                    .await;
                    merge_recovery::emit_event(&deps.db, entry, "policy_stopped", refusal, true)
                        .await;
                    AdvanceOutcome::Dequeued
                }
            }
        }
    }
}

/// Verify that `expected_head` on the PR branch still carries the originally reviewed
/// `expected_patch` against the current target branch base.
async fn verify_rebased_patch_identity(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
    expected_patch: &str,
) -> Result<Option<String>> {
    let remote_url = deps
        .config
        .repositories
        .get(&entry.target_id)
        .cloned()
        .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));
    let work_dir = deps
        .config
        .state
        .join("land")
        .join(&entry.target_id)
        .join(format!("entry-{}-patch-check", entry.id));
    let _ = std::fs::remove_dir_all(&work_dir);
    let _guard = WorkDirGuard(work_dir.clone());
    deps.git
        .prepare_checkout(
            &deps.config.state,
            &entry.target_id,
            &profile.repository,
            &profile.branch,
            &remote_url,
            &work_dir,
        )
        .await?;
    let fetched = deps
        .git
        .fetch_branch(&work_dir, &remote_url, &entry.branch)
        .await?;
    if fetched != expected_head {
        return Ok(None);
    }
    let base = deps.git.merge_base(&work_dir, "HEAD", &fetched).await?;
    let live_patch = deps.git.patch_id(&work_dir, &base, &fetched).await?;
    Ok((!live_patch.is_empty() && live_patch == expected_patch).then_some(live_patch))
}

/// Whether the target branch tip is no longer an ancestor of the verified head. Probe
/// failures answer `false`: the GitHub `BEHIND` signal and the retry bound still apply.
async fn base_advanced_past_head(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
) -> bool {
    let remote_url = deps
        .config
        .repositories
        .get(&entry.target_id)
        .cloned()
        .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));
    let work_dir = deps
        .config
        .state
        .join("land")
        .join(&entry.target_id)
        .join(format!("entry-{}-probe", entry.id));
    let _ = std::fs::remove_dir_all(&work_dir);
    let _guard = WorkDirGuard(work_dir.clone());
    let probe = async {
        deps.git
            .prepare_checkout(
                &deps.config.state,
                &entry.target_id,
                &profile.repository,
                &profile.branch,
                &remote_url,
                &work_dir,
            )
            .await?;
        let base_tip = deps.git.rev_parse(&work_dir, "HEAD").await?;
        let fetched = deps
            .git
            .fetch_branch(&work_dir, &remote_url, &entry.branch)
            .await?;
        if fetched != expected_head {
            return Ok::<_, anyhow::Error>(false);
        }
        Ok(!deps
            .git
            .is_ancestor(&work_dir, &base_tip, expected_head)
            .await?)
    };
    probe.await.unwrap_or(false)
}

/// Return the entry to `state` (from `merging`) keeping the head it was verified at,
/// guarded atomically against `COALESCE(rebased_head, queued_head) = expected_head`.
async fn hold_waiting(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    expected_head: &str,
    state: LandQueueState,
    reason: String,
) -> LandQueueHeadGuardOutcome {
    let outcome = deps
        .db
        .update_land_queue_state_if_effective_head(
            UpdateLandQueueStateRequest {
                id: entry.id,
                state,
                rebased_head: Some(expected_head.to_owned()),
                patch_id: None,
                reason: Some(reason),
                failing_checks: Some(Vec::new()),
                batch_id: if state == LandQueueState::Queued {
                    Some(None)
                } else {
                    None
                },
                failure_card: None,
            },
            expected_head.to_owned(),
        )
        .await
        .unwrap_or(LandQueueHeadGuardOutcome::NotActive);
    // Clear any prior skill verification binding ONLY AFTER the `Queued` transition is
    // durably persisted so a failed transition never leaves a waiting entry unguarded.
    if outcome == LandQueueHeadGuardOutcome::Updated && state == LandQueueState::Queued {
        clear_skill_verification_binding(deps, entry.id).await;
    }
    outcome
}

async fn exhaust_merge(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    expected_head: &str,
    recovery: &merge_recovery::MergeRecovery,
    scrubbed: &str,
) -> AdvanceOutcome {
    let spent = recovery.retries.saturating_sub(1) + recovery.advances.saturating_sub(1);
    let notes = format!(
        "Spent {} merge retries and {} base advances over heads [{}]; last refusal ({}): {}. Recover with the Paseo merge request for this run (same PR, gates restored) or fix the cause and re-queue.",
        recovery.retries,
        recovery.advances,
        recovery.lineage.iter().map(|h| short(h)).collect::<Vec<_>>().join(" -> "),
        recovery.last_kind,
        recovery.last_error
    );
    fail_merge(
        deps,
        entry,
        expected_head,
        FailureKind::Other,
        format!(
            "{} merge retry budget spent for {}: {scrubbed}",
            merge_recovery::EXHAUSTED_PREFIX,
            short(expected_head)
        ),
        spent,
        Some(notes),
    )
    .await
}

async fn fail_merge(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    expected_head: &str,
    kind: FailureKind,
    reason: String,
    retries: u32,
    notes: Option<String>,
) -> AdvanceOutcome {
    let mut card = FailureCard::new(kind, reason.clone(), requeue_command_for(entry));
    card.head = Some(expected_head.to_owned());
    card.retries = retries;
    card.notes = notes;
    let failing = if kind == FailureKind::ChecksFailed {
        vec!["required checks".to_owned()]
    } else {
        Vec::new()
    };
    dequeue_entry_with_card(deps, entry, reason.clone(), failing, true, card).await;
    merge_recovery::emit_event(&deps.db, entry, "dequeued", reason, true).await;
    AdvanceOutcome::Dequeued
}

async fn process_single_entry(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    cancel: CancellationToken,
) -> Result<AdvanceOutcome> {
    let info = deps
        .github
        .inspect_pr_for_landing(&entry.repository, entry.pr_number)
        .await?;
    if info.state == PullRequestState::Merged {
        if !info.base_ref_name.is_empty()
            && (info.base_ref_name != profile.branch || info.base_ref_name != entry.base_branch)
        {
            dequeue_entry(
                deps,
                entry,
                FailureKind::Other,
                format!(
                    "EXTERNAL_MERGE_MISMATCH: PR was merged into `{}` instead of target branch `{}`; not counted as a verified target landing.",
                    info.base_ref_name, profile.branch
                ),
                Vec::new(),
                true,
            )
            .await;
            clear_entry_transient_state(&deps.db, entry.id).await;
            let _ = deps
                .db
                .invalidate_speculative_lanes_for_entry(
                    entry.id,
                    "PR merged into non-target base branch.".to_owned(),
                )
                .await;
            return Ok(AdvanceOutcome::Dequeued);
        }
        if let Err(err) = deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::Merged,
                rebased_head: Some(info.head_ref_oid),
                patch_id: None,
                reason: Some("Already merged on GitHub.".to_owned()),
                failing_checks: None,
                batch_id: None,
                failure_card: None,
            })
            .await
        {
            tracing::warn!(
                entry_id = entry.id,
                pr = entry.pr_number,
                error = %err,
                "order-up land queue: PR already merged on GitHub but persisting Merged state failed; will retry on next tick"
            );
            return Ok(AdvanceOutcome::Waiting);
        }
        clear_entry_transient_state(&deps.db, entry.id).await;
        return Ok(AdvanceOutcome::Merged);
    }
    if info.state == PullRequestState::Closed {
        dequeue_entry(
            deps,
            entry,
            FailureKind::Other,
            "PR was closed.".to_owned(),
            Vec::new(),
            false,
        )
        .await;
        return Ok(AdvanceOutcome::Dequeued);
    }
    if info.is_draft {
        dequeue_entry(
            deps,
            entry,
            FailureKind::Other,
            "PR is still a draft; mark ready for review and re-queue.".to_owned(),
            Vec::new(),
            true,
        )
        .await;
        return Ok(AdvanceOutcome::Dequeued);
    }
    if info.base_ref_name != entry.base_branch
        || info.base_ref_name != profile.branch
        || (profile.merge.land == LandStrategy::FastForward && info.head_ref_name != entry.branch)
    {
        dequeue_entry(
            deps,
            entry,
            FailureKind::Other,
            format!(
                "PR base branch changed to `{}` (expected `{}`); retarget to `{}` and re-queue.",
                info.base_ref_name, profile.branch, profile.branch
            ),
            Vec::new(),
            true,
        )
        .await;
        return Ok(AdvanceOutcome::Dequeued);
    }
    if profile.merge.land == LandStrategy::FastForward && info.is_cross_repository != Some(false) {
        let error = anyhow::anyhow!("Fast-forward requires a PR branch in the target repository");
        return Ok(fast_forward::stop(deps, entry, error).await);
    }
    if info.review_decision.is_invalid() {
        return Ok(AdvanceOutcome::Waiting);
    }
    let mut current_entry = entry.clone();
    let mut pending_push = load_pending_push_head(deps, entry.id).await;
    let mut expected_initial_head = current_entry
        .rebased_head
        .as_deref()
        .unwrap_or(&current_entry.queued_head)
        .to_owned();
    if info.head_ref_oid != expected_initial_head {
        if pending_push.as_deref() == Some(info.head_ref_oid.as_str()) {
            // Prior ambiguous `force_push_lease` actually updated the remote branch:
            // atomically advance `rebased_head` from `expected_initial_head` -> `info.head_ref_oid`,
            // clearing the pending marker as recovered only on `Updated`.
            match deps
                .db
                .update_land_queue_state_if_effective_head(
                    UpdateLandQueueStateRequest {
                        id: entry.id,
                        state: entry.state,
                        rebased_head: Some(info.head_ref_oid.clone()),
                        patch_id: None,
                        reason: None,
                        failing_checks: None,
                        batch_id: None,
                        failure_card: None,
                    },
                    expected_initial_head.clone(),
                )
                .await?
            {
                LandQueueHeadGuardOutcome::Updated => {
                    clear_pending_push_head(deps, entry.id).await;
                    pending_push = None;
                    current_entry.rebased_head = Some(info.head_ref_oid.clone());
                    expected_initial_head = info.head_ref_oid;
                }
                LandQueueHeadGuardOutcome::NotActive => {
                    clear_pending_push_head(deps, entry.id).await;
                    return Ok(AdvanceOutcome::Cancelled);
                }
                LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                    actual_effective_head,
                } => {
                    return Err(effective_head_drift_refusal(
                        "during pending-push recovery",
                        &actual_effective_head,
                        &expected_initial_head,
                    ));
                }
            }
        } else {
            dequeue_entry(
                deps,
                entry,
                FailureKind::PushedAfterQueue,
                format!(
                    "Branch received new commits after queueing (queued {}, current {}); re-queue when ready.",
                    &expected_initial_head[..expected_initial_head.len().min(8)],
                    &info.head_ref_oid[..info.head_ref_oid.len().min(8)]
                ),
                Vec::new(),
                true,
            )
            .await;
            return Ok(AdvanceOutcome::Dequeued);
        }
    }

    let entered_rebasing = deps
        .db
        .update_land_queue_state(UpdateLandQueueStateRequest {
            id: entry.id,
            state: LandQueueState::Rebasing,
            rebased_head: None,
            patch_id: None,
            reason: Some(format!(
                "Rebasing `{}` onto `{}`.",
                entry.branch, profile.branch
            )),
            failing_checks: Some(Vec::new()),
            // Clear any prior batch_id now that this PR is landing on the single-entry path
            // so `advance_waiting_checks` does not expect a batch waiting receipt.
            batch_id: Some(None),
            failure_card: None,
        })
        .await?;
    if !entered_rebasing {
        return Ok(AdvanceOutcome::Waiting);
    }

    let remote_url = deps
        .config
        .repositories
        .get(&entry.target_id)
        .cloned()
        .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));

    let work_dir = deps
        .config
        .state
        .join("land")
        .join(&entry.target_id)
        .join(format!("entry-{}", entry.id));
    if work_dir.exists() {
        let _ = std::fs::remove_dir_all(&work_dir);
    }
    let _work_dir_guard = WorkDirGuard(work_dir.clone());
    deps.git
        .prepare_checkout(
            &deps.config.state,
            &entry.target_id,
            &profile.repository,
            &profile.branch,
            &remote_url,
            &work_dir,
        )
        .await?;
    let latest_base = deps.git.rev_parse(&work_dir, "HEAD").await?;
    let pr_head = deps
        .git
        .fetch_branch(&work_dir, &remote_url, &entry.branch)
        .await?;
    if pr_head != expected_initial_head {
        if pending_push.as_deref() == Some(pr_head.as_str()) {
            // GitHub API returned a stale head while `git fetch` observes our prior ambiguous push:
            // atomically advance `rebased_head` from `expected_initial_head` -> `pr_head`,
            // clearing the pending marker as recovered only on `Updated`.
            match deps
                .db
                .update_land_queue_state_if_effective_head(
                    UpdateLandQueueStateRequest {
                        id: entry.id,
                        state: LandQueueState::Rebasing,
                        rebased_head: Some(pr_head.clone()),
                        patch_id: None,
                        reason: None,
                        failing_checks: None,
                        batch_id: None,
                        failure_card: None,
                    },
                    expected_initial_head.clone(),
                )
                .await?
            {
                LandQueueHeadGuardOutcome::Updated => {
                    clear_pending_push_head(deps, entry.id).await;
                    current_entry.rebased_head = Some(pr_head.clone());
                }
                LandQueueHeadGuardOutcome::NotActive => {
                    clear_pending_push_head(deps, entry.id).await;
                    return Ok(AdvanceOutcome::Cancelled);
                }
                LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                    actual_effective_head,
                } => {
                    return Err(effective_head_drift_refusal(
                        "during fetch pending-push recovery",
                        &actual_effective_head,
                        &expected_initial_head,
                    ));
                }
            }
        } else {
            dequeue_entry(
                deps,
                entry,
                FailureKind::PushedAfterQueue,
                "Remote PR branch moved while starting rebase; re-queue when ready.".to_owned(),
                Vec::new(),
                true,
            )
            .await;
            return Ok(AdvanceOutcome::Dequeued);
        }
    } else if pending_push.is_some() {
        clear_pending_push_head(deps, entry.id).await;
    }

    if profile.merge.land == LandStrategy::FastForward {
        return match Box::pin(fast_forward::prepare(
            deps,
            profile,
            &current_entry,
            &work_dir,
            &remote_url,
            &latest_base,
            &pr_head,
            cancel.clone(),
        ))
        .await
        {
            Ok(outcome) => Ok(outcome),
            Err(_) if cancel.is_cancelled() => Ok(AdvanceOutcome::Cancelled),
            Err(error) => Ok(fast_forward::stop(deps, entry, error).await),
        };
    }

    let old_base =
        stack_aware_old_base(deps, &work_dir, &latest_base, &pr_head, &current_entry).await?;
    let pre_rebase_tree = deps
        .git
        .rev_parse(&work_dir, &format!("{pr_head}^{{tree}}"))
        .await?;
    let pre_patch_id = deps.git.patch_id(&work_dir, &old_base, &pr_head).await?;
    let recorded_patch_id = current_entry.patch_id.as_deref().filter(|s| !s.is_empty());
    let enforced_patch_id = recorded_patch_id
        .or_else(|| current_entry.run_id.as_ref().map(|_| pre_patch_id.as_str()))
        .filter(|s| !s.is_empty());
    let mut effective_patch_id: String = recorded_patch_id
        .unwrap_or(pre_patch_id.as_str())
        .to_owned();

    let (active_head, pushed_replaced_head) = if old_base == latest_base {
        if let Some(recorded) = recorded_patch_id {
            if pre_patch_id != recorded {
                let reason = format!(
                    "PATCH_CHANGED: live head `{}` no longer matches the originally reviewed patch ({} != {}); fresh verification and independent review required.",
                    short(&pr_head),
                    short(&pre_patch_id),
                    short(recorded),
                );
                fail_merge(
                    deps,
                    entry,
                    &pr_head,
                    FailureKind::Other,
                    reason,
                    0,
                    Some("Request a fresh independent review on the current PR head (kind=\"review\") or inspect the diff before re-queuing.".to_owned()),
                )
                .await;
                return Ok(AdvanceOutcome::Dequeued);
            }
        }
        deps.git.checkout_detach(&work_dir, &pr_head).await?;
        (pr_head.clone(), None)
    } else {
        let github_updated = if should_use_github_update_branch(
            deps.enforce_signing,
            deps.config.signing_key.as_deref(),
            profile,
        ) {
            match try_github_update_branch(
                deps,
                entry,
                &work_dir,
                &remote_url,
                &latest_base,
                &pr_head,
                recorded_patch_id,
                enforced_patch_id,
                effective_patch_id.clone(),
                &cancel,
            )
            .await?
            {
                GithubBranchUpdateOutcome::Updated {
                    new_head,
                    effective_patch_id: updated_patch,
                } => {
                    effective_patch_id = updated_patch;
                    Some((new_head, Some(pr_head.clone())))
                }
                GithubBranchUpdateOutcome::FallbackToLocalRebase => None,
                GithubBranchUpdateOutcome::Stopped(outcome) => return Ok(outcome),
            }
        } else {
            None
        };

        if let Some(result) = github_updated {
            result
        } else {
            match deps
                .git
                .rebase_onto(
                    &work_dir,
                    RebaseRequest {
                        onto: &latest_base,
                        upstream_base: &old_base,
                        head: &pr_head,
                        sign: deps.enforce_signing,
                        signing_key: deps.config.signing_key.as_deref(),
                        signoff: profile.signoff,
                    },
                )
                .await?
            {
                RebaseOutcome::Clean { new_head } => {
                    let mut replaced_head = None;
                    if new_head != pr_head {
                        // Verify the rebased diff still matches the originally reviewed/verified
                        // patch before force-pushing or advancing. A silent 3-way merge change
                        // on a reviewed run PR or across successive base advances must stop for
                        // fresh independent review. For a manually queued PR undergoing its first
                        // land-queue rebase before initial verification, record the post-rebase
                        // patch so subsequent recovery rebases enforce that verified patch.
                        let post_patch_id = deps
                            .git
                            .patch_id(&work_dir, &latest_base, &new_head)
                            .await?;
                        if let Some(expected) = enforced_patch_id {
                            if post_patch_id != expected {
                                let reason = format!(
                                "PATCH_CHANGED: rebasing `{}` onto `{}` changed the reviewed patch ({} != {}); fresh verification and independent review required.",
                                short(&pr_head),
                                short(&latest_base),
                                short(&post_patch_id),
                                short(expected),
                            );
                                fail_merge(
                                deps,
                                entry,
                                &pr_head,
                                FailureKind::Other,
                                reason,
                                0,
                                Some("Request a fresh independent review on the current PR head (kind=\"review\") or inspect the diff before re-queuing.".to_owned()),
                            )
                            .await;
                                return Ok(AdvanceOutcome::Dequeued);
                            }
                        } else if !post_patch_id.is_empty() {
                            effective_patch_id = post_patch_id;
                        }
                        // Re-verify active state and expected effective head immediately before
                        // pushing so a cancelled or drifted PR branch is never force-pushed on GitHub.
                        match deps
                            .db
                            .update_land_queue_state_if_effective_head(
                                UpdateLandQueueStateRequest {
                                    id: entry.id,
                                    state: LandQueueState::Rebasing,
                                    rebased_head: None,
                                    patch_id: None,
                                    reason: Some(format!(
                                        "Pushing rebased commit `{}` to `{}`.",
                                        &new_head[..new_head.len().min(8)],
                                        entry.branch
                                    )),
                                    failing_checks: Some(Vec::new()),
                                    batch_id: None,
                                    failure_card: None,
                                },
                                pr_head.clone(),
                            )
                            .await?
                        {
                            LandQueueHeadGuardOutcome::Updated => {}
                            LandQueueHeadGuardOutcome::NotActive => {
                                return Ok(AdvanceOutcome::Cancelled);
                            }
                            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                                actual_effective_head,
                            } => {
                                return Err(effective_head_drift_refusal(
                                    "before force-push",
                                    &actual_effective_head,
                                    &pr_head,
                                ));
                            }
                        }
                        // Record the intended push SHA and the immediately preceding controller-owned
                        // head durably BEFORE pushing so an ambiguous `force_push_lease` failure or a
                        // successive rebase after `pr_watch` updates `published_head` stays recognized.
                        store_pending_push_head(deps, entry.id, &new_head).await?;
                        record_controller_head(deps, entry.id, &pr_head).await?;
                        deps.git
                            .force_push_lease(&work_dir, &new_head, &entry.branch, &pr_head)
                            .await?;
                        replaced_head = Some(pr_head.clone());
                        // Atomically advance `rebased_head` from `pr_head` -> `new_head` immediately
                        // after push, preserving the originally reviewed `patch_id` across rebases.
                        let persisted = deps
                            .db
                            .update_land_queue_state_if_effective_head(
                                UpdateLandQueueStateRequest {
                                    id: entry.id,
                                    state: LandQueueState::Rebasing,
                                    rebased_head: Some(new_head.clone()),
                                    patch_id: if recorded_patch_id.is_some() {
                                        None
                                    } else {
                                        (!effective_patch_id.is_empty())
                                            .then_some(effective_patch_id.clone())
                                    },
                                    reason: None,
                                    failing_checks: None,
                                    batch_id: None,
                                    failure_card: None,
                                },
                                pr_head.clone(),
                            )
                            .await?;
                        clear_pending_push_head(deps, entry.id).await;
                        match persisted {
                            LandQueueHeadGuardOutcome::Updated => {}
                            LandQueueHeadGuardOutcome::NotActive => {
                                return Ok(AdvanceOutcome::Cancelled);
                            }
                            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                                actual_effective_head,
                            } => {
                                return Err(effective_head_drift_refusal(
                                    "after force-push",
                                    &actual_effective_head,
                                    &pr_head,
                                ));
                            }
                        }
                    }
                    (new_head, replaced_head)
                }
                RebaseOutcome::Conflict {
                    detail,
                    conflicting_files,
                    conflict_diff,
                } => {
                    handle_direct_rebase_conflict(
                        deps,
                        profile,
                        entry,
                        &work_dir,
                        &old_base,
                        &latest_base,
                        &pr_head,
                        &detail,
                        conflicting_files,
                        conflict_diff,
                        false,
                    )
                    .await;
                    return Ok(AdvanceOutcome::Dequeued);
                }
            }
        }
    };

    // Ensure HEAD points at active_head before checking receipts or bundling.
    let current_head = deps.git.rev_parse(&work_dir, "HEAD").await?;
    if current_head != active_head {
        deps.git.checkout_detach(&work_dir, &active_head).await?;
    }

    let actual_tree = deps
        .git
        .rev_parse(&work_dir, &format!("{active_head}^{{tree}}"))
        .await?;
    let fallback = deps.config.resolve_target_manifest(profile);
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let current_policy = plan_from_repo_with_fallback(
        deps.runner.as_ref(),
        &work_dir,
        &latest_base,
        deps.config.types_dir.as_deref(),
        fallback_ref,
    )
    .await?;
    let profile_hash = profile.digest();

    // Classify live protected verification-policy paths BEFORE every promotion route
    // (speculative lanes, unified verification receipts, and delta-carry receipts).
    // Protected changes (including trusted `skill-consolidate` PRs) must always run
    // fresh verification and never promote speculative or prior receipt passes.
    let diff_paths_for_receipt = deps
        .git
        .diff_name_only(&work_dir, &latest_base, &active_head)
        .await?;
    let has_protected_paths =
        !crate::integrity::protected_paths(&diff_paths_for_receipt).is_empty();

    // Cryptographic fail-closed speculative lane promotion: if a previously `Passed`
    // speculative lane verified the exact same git tree SHA and `.order-up.toml` policy
    // digest for this `(entry_id, queued_head)` and touches no protected paths, promote
    // directly without re-running verification.
    if let Ok(Some(spec_lane)) = deps.db.latest_passed_speculative_lane(entry.id).await {
        if !has_protected_paths
            && deps.config.can_reuse_verification()
            && can_promote_speculative_lane(&spec_lane, entry, &actual_tree, &current_policy.hash)
        {
            match deps
                .db
                .update_land_queue_state_if_effective_head(
                    UpdateLandQueueStateRequest {
                        id: entry.id,
                        state: LandQueueState::Verifying,
                        rebased_head: Some(active_head.clone()),
                        patch_id: (!effective_patch_id.is_empty())
                            .then_some(effective_patch_id.clone()),
                        reason: Some(format!(
                            "Promoting verified speculative lane #{} (tree `{}`).",
                            spec_lane.lane_index,
                            &actual_tree[..actual_tree.len().min(8)]
                        )),
                        failing_checks: Some(Vec::new()),
                        batch_id: None,
                        failure_card: None,
                    },
                    active_head.clone(),
                )
                .await?
            {
                LandQueueHeadGuardOutcome::Updated => {}
                LandQueueHeadGuardOutcome::NotActive => return Ok(AdvanceOutcome::Cancelled),
                LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                    actual_effective_head,
                } => {
                    return Err(effective_head_drift_refusal(
                        "before speculative status authorization",
                        &actual_effective_head,
                        &active_head,
                    ));
                }
            }
            if let Some(status_context) = profile.effective_status_context() {
                deps.github
                    .set_commit_status(
                        &profile.repository,
                        &active_head,
                        "success",
                        status_context,
                        "Configured builder checks passed (speculative lane promoted)",
                    )
                    .await?;
            }
            match deps
                .db
                .update_land_queue_state_if_effective_head(
                    UpdateLandQueueStateRequest {
                        id: entry.id,
                        state: LandQueueState::WaitingChecks,
                        rebased_head: Some(active_head.clone()),
                        patch_id: None,
                        reason: Some(format!(
                            "Promoted verified speculative lane #{} (tree `{}`); waiting for required GitHub checks.",
                            spec_lane.lane_index,
                            &actual_tree[..actual_tree.len().min(8)]
                        )),
                        failing_checks: Some(Vec::new()),
                        batch_id: None,
                        failure_card: None,
                    },
                    active_head.clone(),
                )
                .await?
            {
                LandQueueHeadGuardOutcome::Updated => {}
                LandQueueHeadGuardOutcome::NotActive => {
                    clear_exec_error_count(deps, entry.id).await;
                    return Ok(AdvanceOutcome::Cancelled);
                }
                LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                    actual_effective_head,
                } => {
                    clear_exec_error_count(deps, entry.id).await;
                    return Err(effective_head_drift_refusal(
                        "before speculative waiting_checks",
                        &actual_effective_head,
                        &active_head,
                    ));
                }
            }
            // Promotion succeeded; reset any prior verification/promotion error count before
            // starting bounded `waiting_checks` polling.
            clear_exec_error_count(deps, entry.id).await;
            let _ = deps
                .db
                .update_speculative_lane_state(
                    spec_lane.id,
                    SpeculativeLaneState::Promoted,
                    format!(
                        "Promoted rebased commit `{active_head}` matching tree `{actual_tree}`."
                    ),
                )
                .await;
            current_entry.rebased_head = Some(active_head);
            current_entry.patch_id = (!effective_patch_id.is_empty()).then_some(effective_patch_id);
            current_entry.state = LandQueueState::WaitingChecks;
            current_entry.batch_id = None;
            return initial_waiting_checks_poll(
                deps,
                profile,
                &current_entry,
                &cancel,
                "speculative promotion",
            )
            .await;
        } else {
            let invalidation_reason = if has_protected_paths {
                "Diff touches protected verification-policy paths; re-verifying fresh."
            } else {
                "Base branch or verification policy drifted before promotion; re-verifying."
            };
            let _ = deps
                .db
                .update_speculative_lane_state(
                    spec_lane.id,
                    SpeculativeLaneState::Invalidated,
                    invalidation_reason.to_owned(),
                )
                .await;
        }
    }

    // Cryptographic fail-closed unified receipt promotion (LAB-165): if any trusted
    // Order Up verification path (pipeline, `order-up-pr verify`, prior Land Queue run,
    // batch, or speculative lane) already verified this exact `(target_id, base_sha,
    // tree_sha, policy_hash, profile_hash)` at `Pr` or `Full` tier, and the diff touches
    // no protected verification-policy paths, promote immediately without re-running
    // the verifier from scratch.
    // A tree-equivalent pass can come from another SHA or an earlier forge-CI configuration.
    if !has_protected_paths && deps.config.can_reuse_verification() {
        if let Ok(Some(receipt)) = deps
            .db
            .latest_verification_receipt(
                &entry.target_id,
                &latest_base,
                &actual_tree,
                &current_policy.hash,
                &profile_hash,
            )
            .await
        {
            if crate::integrity::protected_paths(&receipt.changed_paths).is_empty()
                && can_promote_verification_receipt(
                    &receipt,
                    &entry.target_id,
                    &latest_base,
                    &actual_tree,
                    &current_policy.hash,
                    &profile_hash,
                    VerificationTier::Pr,
                )
            {
                let short_tree = &actual_tree[..actual_tree.len().min(8)];
                match deps
                    .db
                    .update_land_queue_state_if_effective_head(
                        UpdateLandQueueStateRequest {
                            id: entry.id,
                            state: LandQueueState::Verifying,
                            rebased_head: Some(active_head.clone()),
                            patch_id: (!effective_patch_id.is_empty())
                                .then_some(effective_patch_id.clone()),
                            reason: Some(format!(
                                "Promoting verified receipt #{} ({}; tree `{short_tree}`).",
                                receipt.id,
                                receipt.source.as_str(),
                            )),
                            failing_checks: Some(Vec::new()),
                            batch_id: None,
                            failure_card: None,
                        },
                        active_head.clone(),
                    )
                    .await?
                {
                    LandQueueHeadGuardOutcome::Updated => {}
                    LandQueueHeadGuardOutcome::NotActive => return Ok(AdvanceOutcome::Cancelled),
                    LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                        actual_effective_head,
                    } => {
                        return Err(effective_head_drift_refusal(
                            "before receipt status authorization",
                            &actual_effective_head,
                            &active_head,
                        ));
                    }
                }
                if let Some(status_context) = profile.effective_status_context() {
                    deps.github
                        .set_commit_status(
                            &profile.repository,
                            &active_head,
                            "success",
                            status_context,
                            "Configured builder checks passed (verified receipt promoted)",
                        )
                        .await?;
                }
                match deps
                    .db
                    .update_land_queue_state_if_effective_head(
                        UpdateLandQueueStateRequest {
                            id: entry.id,
                            state: LandQueueState::WaitingChecks,
                            rebased_head: Some(active_head.clone()),
                            patch_id: None,
                            reason: Some(format!(
                                "Promoted verified receipt #{} ({}; tree `{short_tree}`); waiting for required GitHub checks.",
                                receipt.id,
                                receipt.source.as_str(),
                            )),
                            failing_checks: Some(Vec::new()),
                            batch_id: None,
                            failure_card: None,
                        },
                        active_head.clone(),
                    )
                    .await?
                {
                    LandQueueHeadGuardOutcome::Updated => {}
                    LandQueueHeadGuardOutcome::NotActive => {
                        clear_exec_error_count(deps, entry.id).await;
                        return Ok(AdvanceOutcome::Cancelled);
                    }
                    LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                        actual_effective_head,
                    } => {
                        clear_exec_error_count(deps, entry.id).await;
                        return Err(effective_head_drift_refusal(
                            "before receipt waiting_checks",
                            &actual_effective_head,
                            &active_head,
                        ));
                    }
                }
                clear_exec_error_count(deps, entry.id).await;
                current_entry.rebased_head = Some(active_head);
                current_entry.patch_id =
                    (!effective_patch_id.is_empty()).then_some(effective_patch_id);
                current_entry.state = LandQueueState::WaitingChecks;
                current_entry.batch_id = None;
                return initial_waiting_checks_poll(
                    deps,
                    profile,
                    &current_entry,
                    &cancel,
                    "receipt promotion",
                )
                .await;
            }
        }
        // Fail-closed delta `--carry` receipt promotion (LAB-167): when `main` moved
        // from `old_base` to `latest_base` under a PR that already holds a passing receipt
        // on `(old_base, pre_rebase_tree, current_policy.hash, profile_hash)`, carry the
        // receipt onto `(latest_base, actual_tree)` ONLY when `old_base` is an ancestor of
        // `latest_base`, `git merge-tree --write-tree` is conflict-free and matches
        // `actual_tree`, zero protected paths changed on either side, and both scopes are
        // non-truncated, non-escalated, and strictly disjoint.
        if old_base != latest_base {
            let carried = match try_carry_verification_receipt(
                deps,
                entry,
                &work_dir,
                &old_base,
                &latest_base,
                &pr_head,
                &pre_rebase_tree,
                &actual_tree,
                &diff_paths_for_receipt,
                &current_policy,
                &profile_hash,
            )
            .await
            {
                Ok(v) => v,
                Err(err) => {
                    tracing::warn!(
                        entry_id = entry.id,
                        pr = entry.pr_number,
                        error = %err,
                        "order-up land queue: delta --carry check errored; falling back to full verification"
                    );
                    None
                }
            };
            if let Some((prior_receipt, carried_scope_json)) = carried {
                let short_old_base = &old_base[..old_base.len().min(8)];
                let short_old_tree = &pre_rebase_tree[..pre_rebase_tree.len().min(8)];
                let short_new_tree = &actual_tree[..actual_tree.len().min(8)];
                match deps
                    .db
                    .update_land_queue_state_if_effective_head(
                        UpdateLandQueueStateRequest {
                            id: entry.id,
                            state: LandQueueState::Verifying,
                            rebased_head: Some(active_head.clone()),
                            patch_id: (!effective_patch_id.is_empty())
                                .then_some(effective_patch_id.clone()),
                            reason: Some(format!(
                                "Promoting delta-carried receipt #{} (from base `{short_old_base}` tree `{short_old_tree}` -> tree `{short_new_tree}`).",
                                prior_receipt.id,
                            )),
                            failing_checks: Some(Vec::new()),
                            batch_id: None,
                            failure_card: None,
                        },
                        active_head.clone(),
                    )
                    .await?
                {
                    LandQueueHeadGuardOutcome::Updated => {}
                    LandQueueHeadGuardOutcome::NotActive => return Ok(AdvanceOutcome::Cancelled),
                    LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                        actual_effective_head,
                    } => {
                        return Err(effective_head_drift_refusal(
                            "before delta-carry status authorization",
                            &actual_effective_head,
                            &active_head,
                        ));
                    }
                }
                if let Err(err) = deps
                    .db
                    .record_verification_receipt(RecordVerificationReceiptRequest {
                        target_id: entry.target_id.clone(),
                        repository: profile.repository.clone(),
                        base_sha: latest_base.clone(),
                        commit_sha: active_head.clone(),
                        tree_sha: actual_tree.clone(),
                        policy_hash: current_policy.hash.clone(),
                        profile_hash: profile_hash.clone(),
                        tier: VerificationTier::Pr,
                        source: VerificationReceiptSource::LandQueue,
                        patch_id: (!effective_patch_id.is_empty())
                            .then_some(effective_patch_id.clone()),
                        changed_paths: diff_paths_for_receipt.clone(),
                        passed_stages: prior_receipt.passed_stages.clone(),
                        scope_json: carried_scope_json,
                        run_id: entry.run_id.clone(),
                        pr_number: Some(entry.pr_number),
                    })
                    .await
                {
                    tracing::warn!(
                        entry_id = entry.id,
                        pr = entry.pr_number,
                        carry_from_receipt_id = prior_receipt.id,
                        error = %err,
                        "order-up land queue: failed to persist delta-carried verification receipt"
                    );
                }
                tracing::info!(
                    entry_id = entry.id,
                    pr = entry.pr_number,
                    repository = %profile.repository,
                    carry_from_receipt_id = prior_receipt.id,
                    carry_from_base_sha = %old_base,
                    carry_from_tree_sha = %pre_rebase_tree,
                    base_sha = %latest_base,
                    tree_sha = %actual_tree,
                    "order-up land queue: promoted delta-carried verification receipt"
                );
                if let Some(status_context) = profile.effective_status_context() {
                    deps.github
                        .set_commit_status(
                            &profile.repository,
                            &active_head,
                            "success",
                            status_context,
                            "Configured builder checks passed (verified receipt delta-carried)",
                        )
                        .await?;
                }
                match deps
                    .db
                    .update_land_queue_state_if_effective_head(
                        UpdateLandQueueStateRequest {
                            id: entry.id,
                            state: LandQueueState::WaitingChecks,
                            rebased_head: Some(active_head.clone()),
                            patch_id: None,
                            reason: Some(format!(
                                "Promoted delta-carried receipt #{} (from base `{short_old_base}` tree `{short_old_tree}` -> tree `{short_new_tree}`); waiting for required GitHub checks.",
                                prior_receipt.id,
                            )),
                            failing_checks: Some(Vec::new()),
                            batch_id: None,
                            failure_card: None,
                        },
                        active_head.clone(),
                    )
                    .await?
                {
                    LandQueueHeadGuardOutcome::Updated => {}
                    LandQueueHeadGuardOutcome::NotActive => {
                        clear_exec_error_count(deps, entry.id).await;
                        return Ok(AdvanceOutcome::Cancelled);
                    }
                    LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                        actual_effective_head,
                    } => {
                        clear_exec_error_count(deps, entry.id).await;
                        return Err(effective_head_drift_refusal(
                            "before delta-carry waiting_checks",
                            &actual_effective_head,
                            &active_head,
                        ));
                    }
                }
                clear_exec_error_count(deps, entry.id).await;
                current_entry.rebased_head = Some(active_head);
                current_entry.patch_id =
                    (!effective_patch_id.is_empty()).then_some(effective_patch_id);
                current_entry.state = LandQueueState::WaitingChecks;
                current_entry.batch_id = None;
                return initial_waiting_checks_poll(
                    deps,
                    profile,
                    &current_entry,
                    &cancel,
                    "receipt delta-carry promotion",
                )
                .await;
            }
        }
    }

    match deps
        .db
        .update_land_queue_state_if_effective_head(
            UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::Verifying,
                rebased_head: Some(active_head.clone()),
                patch_id: (!effective_patch_id.is_empty()).then_some(effective_patch_id.clone()),
                reason: Some(format!(
                    "Verifying rebased commit `{}` against `{}`.",
                    &active_head[..active_head.len().min(8)],
                    &latest_base[..latest_base.len().min(8)]
                )),
                failing_checks: Some(Vec::new()),
                batch_id: None,
                failure_card: None,
            },
            active_head.clone(),
        )
        .await?
    {
        LandQueueHeadGuardOutcome::Updated => {}
        LandQueueHeadGuardOutcome::NotActive => return Ok(AdvanceOutcome::Cancelled),
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            return Err(effective_head_drift_refusal(
                "before verification",
                &actual_effective_head,
                &active_head,
            ));
        }
    }

    match Box::pin(verify_land_commit(
        deps,
        profile,
        entry,
        &[entry.id],
        CancelWatchMode::AllTerminal,
        &work_dir,
        &latest_base,
        &active_head,
        pushed_replaced_head.as_deref(),
        cancel.clone(),
    ))
    .await?
    {
        LandVerifyResult::Passed {
            policy_hash,
            quick_stages,
            verif_stages,
            tree_sha,
            changed_paths,
            scope_json,
        } => {
            // Atomically authorize status publication against `COALESCE(rebased_head, queued_head) = active_head`
            // BEFORE recording a verification receipt or posting a `"success"` commit status.
            match deps
                .db
                .update_land_queue_state_if_effective_head(
                    UpdateLandQueueStateRequest {
                        id: entry.id,
                        state: LandQueueState::Verifying,
                        rebased_head: Some(active_head.clone()),
                        patch_id: None,
                        reason: Some("Verification passed; posting commit status.".to_owned()),
                        failing_checks: Some(Vec::new()),
                        batch_id: None,
                        failure_card: None,
                    },
                    active_head.clone(),
                )
                .await?
            {
                LandQueueHeadGuardOutcome::Updated => {}
                LandQueueHeadGuardOutcome::NotActive => {
                    clear_skill_verification_binding(deps, entry.id).await;
                    return Ok(AdvanceOutcome::Cancelled);
                }
                LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                    actual_effective_head,
                } => {
                    clear_skill_verification_binding(deps, entry.id).await;
                    return Err(effective_head_drift_refusal(
                        "before status authorization",
                        &actual_effective_head,
                        &active_head,
                    ));
                }
            }
            let mut passed_stages = quick_stages;
            passed_stages.extend(verif_stages);
            if crate::integrity::protected_paths(&changed_paths).is_empty() {
                if let Err(err) = deps
                    .db
                    .record_verification_receipt(RecordVerificationReceiptRequest {
                        target_id: entry.target_id.clone(),
                        repository: profile.repository.clone(),
                        base_sha: latest_base.clone(),
                        commit_sha: active_head.clone(),
                        tree_sha,
                        policy_hash,
                        profile_hash: profile_hash.clone(),
                        tier: VerificationTier::Pr,
                        source: VerificationReceiptSource::LandQueue,
                        patch_id: (!effective_patch_id.is_empty())
                            .then_some(effective_patch_id.clone()),
                        changed_paths,
                        passed_stages,
                        scope_json,
                        run_id: entry.run_id.clone(),
                        pr_number: Some(entry.pr_number),
                    })
                    .await
                {
                    tracing::warn!(
                        entry_id = entry.id,
                        pr = entry.pr_number,
                        error = %err,
                        "order-up land queue: failed to persist verification receipt after pass"
                    );
                }
            }
            if let Some(status_context) = profile.effective_status_context() {
                deps.github
                    .set_commit_status(
                        &profile.repository,
                        &active_head,
                        "success",
                        status_context,
                        "Configured builder checks passed (land queue)",
                    )
                    .await?;
            }
            match deps
                .db
                .update_land_queue_state_if_effective_head(
                    UpdateLandQueueStateRequest {
                        id: entry.id,
                        state: LandQueueState::WaitingChecks,
                        rebased_head: Some(active_head.clone()),
                        patch_id: None,
                        reason: Some(
                            "Verification passed; waiting for required GitHub checks.".to_owned(),
                        ),
                        failing_checks: Some(Vec::new()),
                        batch_id: None,
                        failure_card: None,
                    },
                    active_head.clone(),
                )
                .await?
            {
                LandQueueHeadGuardOutcome::Updated => {}
                LandQueueHeadGuardOutcome::NotActive => {
                    clear_exec_error_count(deps, entry.id).await;
                    clear_skill_verification_binding(deps, entry.id).await;
                    return Ok(AdvanceOutcome::Cancelled);
                }
                LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                    actual_effective_head,
                } => {
                    clear_exec_error_count(deps, entry.id).await;
                    clear_skill_verification_binding(deps, entry.id).await;
                    return Err(effective_head_drift_refusal(
                        "before waiting_checks",
                        &actual_effective_head,
                        &active_head,
                    ));
                }
            }
            // Verification succeeded; reset any prior verification error count before
            // starting bounded `waiting_checks` polling.
            clear_exec_error_count(deps, entry.id).await;

            // Immediately check if GitHub checks are already green so merge completes promptly.
            current_entry.rebased_head = Some(active_head);
            current_entry.patch_id = (!effective_patch_id.is_empty()).then_some(effective_patch_id);
            current_entry.state = LandQueueState::WaitingChecks;
            current_entry.batch_id = None;
            initial_waiting_checks_poll(deps, profile, &current_entry, &cancel, "post-verification")
                .await
        }
        LandVerifyResult::Cancelled => {
            tracing::info!(
                entry_id = entry.id,
                pr = entry.pr_number,
                repo = %entry.repository,
                "order-up land queue: verification cancelled because entry is no longer active"
            );
            Ok(AdvanceOutcome::Cancelled)
        }
        LandVerifyResult::Failed {
            stage,
            tail,
            log_path,
            retry_command,
            flaky_retries,
            ..
        } => {
            let failed_tests = extract_failing_tests_from_log(&tail);
            if !failed_tests.is_empty() {
                let observed_at = format_utc_seconds(deps.db.now());
                let records: Vec<RecordTestOutcomeRequest> = failed_tests
                    .iter()
                    .map(|t| RecordTestOutcomeRequest {
                        repository: profile.repository.clone(),
                        test_name: t.clone(),
                        source: "land_queue_verifier_fail".to_owned(),
                        outcome: "fail".to_owned(),
                        head: Some(active_head.clone()),
                        branch: Some(entry.branch.clone()),
                        run_id: entry.run_id.clone(),
                        detail_url: Some(entry.pr_url.clone()),
                        observed_at: observed_at.clone(),
                    })
                    .collect();
                let _ = deps.db.record_test_outcomes(records).await;
            }
            let mut failing_checks = vec![format!("stage:{stage}")];
            let failed_tests_for_card = failed_tests.clone();
            failing_checks.extend(failed_tests);
            let mut summary =
                format!("VERIFICATION_FAILED: stage `{stage}` failed on rebased commit.");
            summary.push_str(&flaky_retry_note(flaky_retries));
            let mut card = verification_failure_card(
                entry,
                summary.clone(),
                VerifyFailureDetail {
                    stage: &stage,
                    tail: &tail,
                    failed_tests: failed_tests_for_card,
                    base: Some(latest_base.clone()),
                    head: Some(active_head.clone()),
                    log_path,
                    retry_command,
                },
            );
            card.retries = flaky_retries;
            dequeue_entry_with_card(deps, entry, summary, failing_checks, true, card).await;
            Ok(AdvanceOutcome::Dequeued)
        }
    }
}

struct StackedBatchMember {
    entry: LandQueueEntry,
    orig_head: String,
    old_base: String,
    stack_parent: String,
    rebased_head: String,
    expected_tree: String,
    verified_patch_id: Option<String>,
}

async fn return_batch_remainder_to_queued(
    deps: &LandQueueDeps,
    remainder: &[StackedBatchMember],
    batch_id: &str,
    reason: String,
) -> Result<()> {
    // Trailing PRs keep the batch id: a queued entry with a batch id already
    // passed a coalesced batch and must not wait a second coalescing window.
    for member in remainder {
        let _ = deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: member.entry.id,
                state: LandQueueState::Queued,
                rebased_head: None,
                patch_id: None,
                reason: Some(reason.clone()),
                failing_checks: None,
                batch_id: Some(Some(batch_id.to_owned())),
                failure_card: None,
            })
            .await?;
    }
    Ok(())
}

/// Optional small-batch landing (`land_batch_size` >= 2): stacks multiple queued PRs
/// onto latest base, verifies the combined tip ONCE, lands all verified PRs in order
/// (re-checking base tree, candidate tree, policy hash, and PR head before each merge,
/// including across GitHub squash-merges), and bisects via `bisect_batch` if the
/// combined batch fails so innocent PRs still land cleanly.
async fn process_batch(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    mut current_batch: Vec<LandQueueEntry>,
    cancel: CancellationToken,
) -> Result<LandQueueTickReport> {
    let mut report = LandQueueTickReport::default();

    while current_batch.len() >= 2 {
        let batch_id = Uuid::new_v4().hyphenated().to_string();
        let remote_url = deps
            .config
            .repositories
            .get(&current_batch[0].target_id)
            .cloned()
            .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));

        let work_dir = deps
            .config
            .state
            .join("land")
            .join(&current_batch[0].target_id)
            .join(format!("batch-{}", &batch_id[..8]));
        if work_dir.exists() {
            let _ = std::fs::remove_dir_all(&work_dir);
        }
        let _work_dir_guard = WorkDirGuard(work_dir.clone());
        deps.git
            .prepare_checkout(
                &deps.config.state,
                &current_batch[0].target_id,
                &profile.repository,
                &profile.branch,
                &remote_url,
                &work_dir,
            )
            .await?;
        let latest_base = deps.git.rev_parse(&work_dir, "HEAD").await?;
        let base_tree = deps
            .git
            .rev_parse(&work_dir, &format!("{latest_base}^{{tree}}"))
            .await?;

        // Stack each valid PR locally onto the current batch tip without modifying
        // `rebased_head` in the DB until a commit is actually pushed to GitHub.
        let mut stacked: Vec<StackedBatchMember> = Vec::new();
        let mut stack_tip = latest_base.clone();

        for entry in &current_batch {
            let info = deps
                .github
                .inspect_pr_for_landing(&entry.repository, entry.pr_number)
                .await?;
            if info.state == PullRequestState::Merged {
                deps.db
                    .update_land_queue_state(UpdateLandQueueStateRequest {
                        id: entry.id,
                        state: LandQueueState::Merged,
                        rebased_head: Some(info.head_ref_oid),
                        patch_id: None,
                        reason: Some("Already merged on GitHub.".to_owned()),
                        failing_checks: None,
                        batch_id: Some(None),
                        failure_card: None,
                    })
                    .await?;
                clear_entry_transient_state(&deps.db, entry.id).await;
                report.merged += 1;
                continue;
            }
            if info.review_decision.is_invalid() {
                break;
            }
            let expected_head = entry.rebased_head.as_deref().unwrap_or(&entry.queued_head);
            if info.state != PullRequestState::Open
                || info.is_draft
                || info.base_ref_name != entry.base_branch
                || info.base_ref_name != profile.branch
                || info.head_ref_oid != expected_head
            {
                let reason = if info.base_ref_name != entry.base_branch
                    || info.base_ref_name != profile.branch
                {
                    format!(
                        "PR base branch changed to `{}` (expected `{}`); retarget to `{}` and re-queue.",
                        info.base_ref_name, profile.branch, profile.branch
                    )
                } else {
                    "PR state or head changed after queueing; removed from batch.".to_owned()
                };
                dequeue_entry(
                    deps,
                    entry,
                    if info.head_ref_oid != expected_head {
                        FailureKind::PushedAfterQueue
                    } else {
                        FailureKind::Other
                    },
                    reason,
                    Vec::new(),
                    info.state == PullRequestState::Open,
                )
                .await;
                report.dequeued += 1;
                continue;
            }

            let pr_head = deps
                .git
                .fetch_branch(&work_dir, &remote_url, &entry.branch)
                .await?;
            if pr_head != expected_head {
                dequeue_entry(
                    deps,
                    entry,
                    FailureKind::PushedAfterQueue,
                    "Remote PR branch moved while starting batch; re-queue when ready.".to_owned(),
                    Vec::new(),
                    true,
                )
                .await;
                report.dequeued += 1;
                continue;
            }
            let old_base =
                stack_aware_old_base(deps, &work_dir, &latest_base, &pr_head, entry).await?;
            let pre_patch_id = deps.git.patch_id(&work_dir, &old_base, &pr_head).await?;
            let recorded_patch_id = entry.patch_id.as_deref().filter(|s| !s.is_empty());
            let enforced_patch_id = recorded_patch_id
                .or_else(|| entry.run_id.as_ref().map(|_| pre_patch_id.as_str()))
                .filter(|s| !s.is_empty());

            match deps
                .git
                .rebase_onto(
                    &work_dir,
                    RebaseRequest {
                        onto: &stack_tip,
                        upstream_base: &old_base,
                        head: &pr_head,
                        sign: deps.enforce_signing,
                        signing_key: deps.config.signing_key.as_deref(),
                        signoff: profile.signoff,
                    },
                )
                .await?
            {
                RebaseOutcome::Clean { new_head } => {
                    let post_patch_id = deps.git.patch_id(&work_dir, &stack_tip, &new_head).await?;
                    if let Some(expected) = enforced_patch_id {
                        if post_patch_id != expected {
                            let reason = format!(
                                "PATCH_CHANGED: rebasing `{}` onto batch stack `{}` changed the reviewed patch ({} != {}); fresh verification and independent review required.",
                                short(&pr_head),
                                short(&stack_tip),
                                short(&post_patch_id),
                                short(expected),
                            );
                            fail_merge(
                                deps,
                                entry,
                                &pr_head,
                                FailureKind::Other,
                                reason,
                                0,
                                Some("Request a fresh independent review on the current PR head (kind=\"review\") or inspect the diff before re-queuing.".to_owned()),
                            )
                            .await;
                            report.dequeued += 1;
                            continue;
                        }
                    }
                    let member_patch_id = recorded_patch_id
                        .map(str::to_owned)
                        .or_else(|| (!post_patch_id.is_empty()).then_some(post_patch_id));
                    let expected_tree = deps
                        .git
                        .rev_parse(&work_dir, &format!("{new_head}^{{tree}}"))
                        .await?;
                    // Do not persist `patch_id` before batch verification succeeds: a
                    // speculative batch rollback (e.g. cancelling diffs) must not pin a
                    // stacked patch identity onto an unverified entry.
                    let entered = deps
                        .db
                        .update_land_queue_state(UpdateLandQueueStateRequest {
                            id: entry.id,
                            state: LandQueueState::Verifying,
                            rebased_head: None,
                            patch_id: None,
                            reason: Some(format!("Verifying inside batch `{}`.", &batch_id[..8])),
                            failing_checks: Some(Vec::new()),
                            batch_id: Some(Some(batch_id.clone())),
                            failure_card: None,
                        })
                        .await?;
                    if !entered {
                        continue;
                    }
                    let stack_parent = stack_tip.clone();
                    stack_tip = new_head.clone();
                    stacked.push(StackedBatchMember {
                        entry: entry.clone(),
                        orig_head: pr_head,
                        old_base,
                        stack_parent,
                        rebased_head: new_head,
                        expected_tree,
                        verified_patch_id: member_patch_id,
                    });
                }
                RebaseOutcome::Conflict {
                    detail,
                    conflicting_files,
                    conflict_diff,
                } => {
                    if stacked.is_empty() {
                        handle_direct_rebase_conflict(
                            deps,
                            profile,
                            entry,
                            &work_dir,
                            &old_base,
                            &latest_base,
                            &pr_head,
                            &detail,
                            conflicting_files,
                            conflict_diff,
                            true,
                        )
                        .await;
                    } else {
                        dequeue_entry(
                            deps,
                            entry,
                            FailureKind::Conflict,
                            format!("REBASE_CONFLICT in batch: {detail}"),
                            Vec::new(),
                            true,
                        )
                        .await;
                    }
                    report.dequeued += 1;
                }
            }
        }

        let Some(tip) = stacked.last() else {
            return Ok(report);
        };
        if stacked.len() == 1 {
            let only = &tip.entry;
            deps.db
                .update_land_queue_state(UpdateLandQueueStateRequest {
                    id: only.id,
                    state: LandQueueState::Queued,
                    rebased_head: None,
                    patch_id: None,
                    reason: Some("Batch reduced to 1 PR; verifying individually.".to_owned()),
                    failing_checks: None,
                    batch_id: Some(None),
                    failure_card: None,
                })
                .await?;
            let _ = run_single_entry_with_retry(
                deps,
                profile,
                only,
                cancel,
                &mut report,
                "single-PR fallback from reduced batch",
            )
            .await;
            return Ok(report);
        }

        // Ensure `HEAD` points at `stack_tip` before resolving Cargo workspace scope
        // and bundling/verifying even if a trailing candidate was skipped/cancelled
        // after rebasing in `work_dir`.
        deps.git.checkout_detach(&work_dir, &stack_tip).await?;

        // Ensure the combined net diff `latest_base..stack_tip` covers every scoped
        // quick/verification stage, phase, affected Cargo package, and full-crate
        // (un-narrowed) requirement of each individual member diff.
        // Computing required scopes per member before unioning preserves empty-diff
        // "match all stages" semantics for any empty-diff member, and catches cancelling
        // diffs where a later member reverts a file touched by an earlier member.
        let fallback_pre = deps.config.resolve_target_manifest(profile);
        let fallback_pre_ref = fallback_pre
            .as_ref()
            .map(|(l, p)| (l.as_str(), p.as_path()));
        let base_policy = plan_from_repo_with_fallback(
            deps.runner.as_ref(),
            &work_dir,
            &latest_base,
            deps.config.types_dir.as_deref(),
            fallback_pre_ref,
        )
        .await?;
        let all_quick = base_policy.runnable("quick");
        let all_verif = base_policy.verification_stages()?;
        let mut union_quick_set: BTreeSet<String> = BTreeSet::new();
        let mut union_verif_set: BTreeSet<String> = BTreeSet::new();
        let mut member_quick_scopes = Vec::with_capacity(stacked.len());
        let mut member_verif_scopes = Vec::with_capacity(stacked.len());
        let mut prev_diff_tip = latest_base.clone();
        for member in &stacked {
            let member_paths = deps
                .git
                .diff_name_only(&work_dir, &prev_diff_tip, &member.rebased_head)
                .await?;
            let mq_scope = crate::scope::resolve_scope_for_stages(
                &base_policy,
                &all_quick,
                Some(&work_dir),
                Some(&member_paths),
                "quick",
            );
            let mv_scope = crate::scope::resolve_scope_for_stages(
                &base_policy,
                &all_verif,
                Some(&work_dir),
                Some(&member_paths),
                "verification",
            );
            union_quick_set.extend(mq_scope.selected_stages.iter().cloned());
            union_verif_set.extend(mv_scope.selected_stages.iter().cloned());
            member_quick_scopes.push(mq_scope);
            member_verif_scopes.push(mv_scope);
            prev_diff_tip = member.rebased_head.clone();
        }
        let net_paths = deps
            .git
            .diff_name_only(&work_dir, &latest_base, &stack_tip)
            .await?;
        let net_quick_scope = crate::scope::resolve_scope_for_stages(
            &base_policy,
            &all_quick,
            Some(&work_dir),
            Some(&net_paths),
            "quick",
        );
        let net_verif_scope = crate::scope::resolve_scope_for_stages(
            &base_policy,
            &all_verif,
            Some(&work_dir),
            Some(&net_paths),
            "verification",
        );
        let union_quick_keys: Vec<String> = union_quick_set.into_iter().collect();
        let union_verif_keys: Vec<String> = union_verif_set.into_iter().collect();
        let mut uncovered_stages =
            uncovered_batch_stages(&net_quick_scope.selected_stages, &union_quick_keys);
        uncovered_stages.extend(uncovered_batch_stages(
            &net_verif_scope.selected_stages,
            &union_verif_keys,
        ));
        uncovered_stages.extend(crate::scope::uncovered_batch_scope(
            &base_policy,
            &net_quick_scope,
            &member_quick_scopes,
        ));
        uncovered_stages.extend(crate::scope::uncovered_batch_scope(
            &base_policy,
            &net_verif_scope,
            &member_verif_scopes,
        ));
        uncovered_stages.sort();
        uncovered_stages.dedup();
        if !uncovered_stages.is_empty() {
            let reason = format!(
                "Batch `{}` has cancelling diffs that would skip scoped stages ({}); verifying individually.",
                &batch_id[..8],
                uncovered_stages.join(", ")
            );
            for member in &stacked {
                let _ = deps
                    .db
                    .update_land_queue_state(UpdateLandQueueStateRequest {
                        id: member.entry.id,
                        state: LandQueueState::Queued,
                        rebased_head: None,
                        patch_id: None,
                        reason: Some(reason.clone()),
                        failing_checks: None,
                        batch_id: Some(None),
                        failure_card: None,
                    })
                    .await?;
            }
            let head_entry = stacked.remove(0).entry;
            let _ = run_single_entry_with_retry(
                deps,
                profile,
                &head_entry,
                cancel,
                &mut report,
                "single-PR fallback from cancelling batch diffs",
            )
            .await;
            return Ok(report);
        }

        // Verify the combined batch tip ONCE.
        let tip_entry = &tip.entry;
        let batch_entry_ids: Vec<i64> = stacked.iter().map(|m| m.entry.id).collect();
        match Box::pin(verify_land_commit(
            deps,
            profile,
            tip_entry,
            &batch_entry_ids,
            CancelWatchMode::AllTerminal,
            &work_dir,
            &latest_base,
            &stack_tip,
            None,
            cancel.clone(),
        ))
        .await?
        {
            LandVerifyResult::Passed {
                policy_hash: verified_policy_hash,
                quick_stages: executed_quick_stages,
                verif_stages: executed_verif_stages,
                tree_sha: verified_tree_sha,
                changed_paths: verified_changed_paths,
                scope_json: verified_scope_json,
            } => {
                // Bind batch stage coverage to the exact verified policy hash: if an out-of-tree
                // manifest changed between `base_policy` planning and `verify_land_commit`,
                // reject full-batch promotion and fall back to fresh verification.
                if base_policy.hash != verified_policy_hash {
                    return_batch_remainder_to_queued(
                        deps,
                        &stacked,
                        &batch_id,
                        format!(
                            "Batch `{}` verification policy changed between planning and verification; returning to queue for fresh verification.",
                            &batch_id[..8]
                        ),
                    )
                    .await?;
                    report.advanced += 1;
                    return Ok(report);
                }
                // Belt-and-suspenders: confirm the stages actually executed on `stack_tip`
                // still cover every member's changed paths under the verified policy.
                let mut post_uncovered =
                    uncovered_batch_stages(&executed_quick_stages, &union_quick_keys);
                post_uncovered.extend(uncovered_batch_stages(
                    &executed_verif_stages,
                    &union_verif_keys,
                ));
                if !post_uncovered.is_empty() {
                    return_batch_remainder_to_queued(
                        deps,
                        &stacked,
                        &batch_id,
                        format!(
                            "Batch `{}` did not execute required scoped stages ({}); returning to queue for individual verification.",
                            &batch_id[..8],
                            post_uncovered.join(", ")
                        ),
                    )
                    .await?;
                    report.advanced += 1;
                    return Ok(report);
                }
                // Combined batch passed: record tip receipt, then land all verified PRs in order
                // without re-verifying, enforcing exact base-tree, candidate-tree, policy-hash,
                // and PR-head checks before each merge (fail closed on any external drift or mid-batch change).
                let mut batch_passed_stages = executed_quick_stages;
                batch_passed_stages.extend(executed_verif_stages);
                if crate::integrity::protected_paths(&verified_changed_paths).is_empty() {
                    let _ = deps
                        .db
                        .record_verification_receipt(RecordVerificationReceiptRequest {
                            target_id: tip_entry.target_id.clone(),
                            repository: profile.repository.clone(),
                            base_sha: latest_base.clone(),
                            commit_sha: stack_tip.clone(),
                            tree_sha: verified_tree_sha,
                            policy_hash: verified_policy_hash.clone(),
                            profile_hash: profile.digest(),
                            tier: VerificationTier::Pr,
                            source: VerificationReceiptSource::Batch,
                            patch_id: None,
                            changed_paths: verified_changed_paths,
                            passed_stages: batch_passed_stages,
                            scope_json: verified_scope_json,
                            run_id: tip_entry.run_id.clone(),
                            pr_number: Some(tip_entry.pr_number),
                        })
                        .await;
                }
                let mut prev_expected_tree = base_tree.clone();
                let batch_len = stacked.len();
                for idx in 0..batch_len {
                    if cancel.is_cancelled() {
                        return_batch_remainder_to_queued(
                            deps,
                            &stacked[idx..],
                            &batch_id,
                            format!(
                                "Batch `{}` landing interrupted; returned to queue for fresh verification.",
                                &batch_id[..8]
                            ),
                        )
                        .await?;
                        report.advanced += 1;
                        return Ok(report);
                    }

                    let member = &stacked[idx];
                    let info = deps
                        .github
                        .inspect_pr_for_landing(&member.entry.repository, member.entry.pr_number)
                        .await?;
                    if info.state == PullRequestState::Merged {
                        deps.db
                            .update_land_queue_state(UpdateLandQueueStateRequest {
                                id: member.entry.id,
                                state: LandQueueState::Merged,
                                rebased_head: Some(info.head_ref_oid),
                                patch_id: None,
                                reason: Some("Already merged on GitHub.".to_owned()),
                                failing_checks: None,
                                batch_id: Some(Some(batch_id.clone())),
                                failure_card: None,
                            })
                            .await?;
                        clear_entry_transient_state(&deps.db, member.entry.id).await;
                        report.merged += 1;
                        prev_expected_tree = member.expected_tree.clone();
                        continue;
                    }
                    if info.state == PullRequestState::Closed {
                        dequeue_entry(
                            deps,
                            &member.entry,
                            FailureKind::Other,
                            "PR was closed.".to_owned(),
                            Vec::new(),
                            false,
                        )
                        .await;
                        report.dequeued += 1;
                        return_batch_remainder_to_queued(
                            deps,
                            &stacked[(idx + 1)..],
                            &batch_id,
                            format!(
                                "Batch `{}` stopped because PR #{} was closed; re-verifying remaining PRs.",
                                &batch_id[..8],
                                member.entry.pr_number
                            ),
                        )
                        .await?;
                        return Ok(report);
                    }
                    if info.is_draft {
                        dequeue_entry(
                            deps,
                            &member.entry,
                            FailureKind::Other,
                            "PR was converted back to draft.".to_owned(),
                            Vec::new(),
                            true,
                        )
                        .await;
                        report.dequeued += 1;
                        return_batch_remainder_to_queued(
                            deps,
                            &stacked[(idx + 1)..],
                            &batch_id,
                            format!(
                                "Batch `{}` stopped because PR #{} became draft; re-verifying remaining PRs.",
                                &batch_id[..8],
                                member.entry.pr_number
                            ),
                        )
                        .await?;
                        return Ok(report);
                    }
                    if info.base_ref_name != member.entry.base_branch
                        || info.base_ref_name != profile.branch
                    {
                        dequeue_entry(
                            deps,
                            &member.entry,
                            FailureKind::Other,
                            format!(
                                "PR base branch changed to `{}` (expected `{}`); retarget to `{}` and re-queue.",
                                info.base_ref_name, profile.branch, profile.branch
                            ),
                            Vec::new(),
                            true,
                        )
                        .await;
                        report.dequeued += 1;
                        return_batch_remainder_to_queued(
                            deps,
                            &stacked[(idx + 1)..],
                            &batch_id,
                            format!(
                                "Batch `{}` stopped because PR #{} was retargeted to `{}`; re-verifying remaining PRs.",
                                &batch_id[..8],
                                member.entry.pr_number,
                                info.base_ref_name
                            ),
                        )
                        .await?;
                        return Ok(report);
                    }
                    if info.review_decision.is_invalid() {
                        let reason = format!(
                            "Batch `{}` paused because PR #{} reported an ambiguous review decision.",
                            &batch_id[..8],
                            member.entry.pr_number
                        );
                        for rem in &stacked[idx..] {
                            let _ = deps
                                .db
                                .update_land_queue_state(UpdateLandQueueStateRequest {
                                    id: rem.entry.id,
                                    state: LandQueueState::Queued,
                                    rebased_head: None,
                                    patch_id: None,
                                    reason: Some(reason.clone()),
                                    failing_checks: None,
                                    batch_id: Some(None),
                                    failure_card: None,
                                })
                                .await?;
                        }
                        return Ok(report);
                    }
                    if info.head_ref_oid != member.orig_head {
                        dequeue_entry(
                            deps,
                            &member.entry,
                            FailureKind::PushedAfterQueue,
                            format!(
                                "Branch received new commits while landing batch (expected {}, found {}); re-queue when ready.",
                                &member.orig_head[..member.orig_head.len().min(8)],
                                &info.head_ref_oid[..info.head_ref_oid.len().min(8)]
                            ),
                            Vec::new(),
                            true,
                        )
                        .await;
                        report.dequeued += 1;
                        return_batch_remainder_to_queued(
                            deps,
                            &stacked[(idx + 1)..],
                            &batch_id,
                            format!(
                                "Batch `{}` stopped because PR #{} received new commits; re-verifying remaining PRs.",
                                &batch_id[..8],
                                member.entry.pr_number
                            ),
                        )
                        .await?;
                        return Ok(report);
                    }

                    let live_pr_head = deps
                        .git
                        .fetch_branch(&work_dir, &remote_url, &member.entry.branch)
                        .await?;
                    if live_pr_head != member.orig_head {
                        dequeue_entry(
                            deps,
                            &member.entry,
                            FailureKind::PushedAfterQueue,
                            "Remote PR branch moved while landing batch; re-queue when ready."
                                .to_owned(),
                            Vec::new(),
                            true,
                        )
                        .await;
                        report.dequeued += 1;
                        return_batch_remainder_to_queued(
                            deps,
                            &stacked[(idx + 1)..],
                            &batch_id,
                            format!(
                                "Batch `{}` stopped because PR #{} branch moved; re-verifying remaining PRs.",
                                &batch_id[..8],
                                member.entry.pr_number
                            ),
                        )
                        .await?;
                        return Ok(report);
                    }

                    let live_base = deps
                        .git
                        .fetch_branch(&work_dir, &remote_url, &profile.branch)
                        .await?;
                    let live_base_tree = deps
                        .git
                        .rev_parse(&work_dir, &format!("{live_base}^{{tree}}"))
                        .await?;
                    let fallback = deps.config.resolve_target_manifest(profile);
                    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
                    let live_policy = plan_from_repo_with_fallback(
                        deps.runner.as_ref(),
                        &work_dir,
                        &live_base,
                        deps.config.types_dir.as_deref(),
                        fallback_ref,
                    )
                    .await?;

                    if live_base_tree != prev_expected_tree
                        || live_policy.hash != verified_policy_hash
                    {
                        return_batch_remainder_to_queued(
                            deps,
                            &stacked[idx..],
                            &batch_id,
                            format!(
                                "Batch `{}` stopped before PR #{}: base branch or verification policy drifted; returned to queue for fresh verification.",
                                &batch_id[..8],
                                member.entry.pr_number
                            ),
                        )
                        .await?;
                        report.advanced += 1;
                        return Ok(report);
                    }

                    // Reuse the already-stacked signed commit on fast-forward/rebase merges;
                    // rebase onto live_base when a squash-merge or merge-commit minted a new SHA.
                    let push_head = if live_base == member.stack_parent {
                        member.rebased_head.clone()
                    } else {
                        match deps
                            .git
                            .rebase_onto(
                                &work_dir,
                                RebaseRequest {
                                    onto: &live_base,
                                    upstream_base: &member.old_base,
                                    head: &live_pr_head,
                                    sign: deps.enforce_signing,
                                    signing_key: deps.config.signing_key.as_deref(),
                                    signoff: profile.signoff,
                                },
                            )
                            .await?
                        {
                            RebaseOutcome::Clean { new_head } => new_head,
                            RebaseOutcome::Conflict { .. } => {
                                return_batch_remainder_to_queued(
                                    deps,
                                    &stacked[idx..],
                                    &batch_id,
                                    format!(
                                        "Batch `{}` stopped before PR #{}: rebase onto updated base conflicted; returned to queue for fresh verification.",
                                        &batch_id[..8],
                                        member.entry.pr_number
                                    ),
                                )
                                .await?;
                                report.advanced += 1;
                                return Ok(report);
                            }
                        }
                    };

                    let actual_member_tree = deps
                        .git
                        .rev_parse(&work_dir, &format!("{push_head}^{{tree}}"))
                        .await?;
                    if !can_land_verified_batch_member(
                        &prev_expected_tree,
                        &live_base_tree,
                        &member.expected_tree,
                        &actual_member_tree,
                        &verified_policy_hash,
                        &live_policy.hash,
                        &member.orig_head,
                        &live_pr_head,
                    ) {
                        return_batch_remainder_to_queued(
                            deps,
                            &stacked[idx..],
                            &batch_id,
                            format!(
                                "Batch `{}` stopped before PR #{}: rebased tree did not match verified batch tree; returned to queue for fresh verification.",
                                &batch_id[..8],
                                member.entry.pr_number
                            ),
                        )
                        .await?;
                        report.advanced += 1;
                        return Ok(report);
                    }

                    match deps
                        .db
                        .update_land_queue_state_if_effective_head(
                            UpdateLandQueueStateRequest {
                                id: member.entry.id,
                                state: LandQueueState::Rebasing,
                                rebased_head: None,
                                patch_id: None,
                                reason: Some(format!(
                                    "Batch `{}` passed; pushing verified PR #{} ({}/{}).",
                                    &batch_id[..8],
                                    member.entry.pr_number,
                                    idx + 1,
                                    batch_len
                                )),
                                failing_checks: Some(Vec::new()),
                                batch_id: Some(Some(batch_id.clone())),
                                failure_card: None,
                            },
                            member.orig_head.clone(),
                        )
                        .await?
                    {
                        LandQueueHeadGuardOutcome::Updated => {}
                        LandQueueHeadGuardOutcome::NotActive => {
                            return_batch_remainder_to_queued(
                                deps,
                                &stacked[(idx + 1)..],
                                &batch_id,
                                format!(
                                    "Batch `{}` stopped because PR #{} is no longer active; re-verifying remaining PRs.",
                                    &batch_id[..8],
                                    member.entry.pr_number
                                ),
                            )
                            .await?;
                            return Ok(report);
                        }
                        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                            actual_effective_head,
                        } => {
                            let reason = format!(
                                "POLICY_REFUSAL: Verification policy changes require manual review (live queue effective head drifted before batch push: {} != {}).",
                                short(&actual_effective_head),
                                short(&member.orig_head),
                            );
                            dequeue_entry(
                                deps,
                                &member.entry,
                                FailureKind::Other,
                                reason,
                                Vec::new(),
                                true,
                            )
                            .await;
                            report.dequeued += 1;
                            return_batch_remainder_to_queued(
                                deps,
                                &stacked[(idx + 1)..],
                                &batch_id,
                                format!(
                                    "Batch `{}` stopped because PR #{} queue head drifted; re-verifying remaining PRs.",
                                    &batch_id[..8],
                                    member.entry.pr_number
                                ),
                            )
                            .await?;
                            return Ok(report);
                        }
                    }

                    // Persist verified base tree + policy hash BEFORE force-pushing so a failed
                    // receipt write aborts without mutating the remote branch, and any subsequent
                    // tick resuming `advance_waiting_checks` always revalidates live `origin/<base>`
                    // and policy before merging.
                    save_batch_waiting_receipt(
                        deps,
                        member.entry.id,
                        &BatchWaitingReceipt {
                            expected_base_tree: prev_expected_tree.clone(),
                            policy_hash: verified_policy_hash.clone(),
                            batch_id: batch_id.clone(),
                            verified_head: Some(push_head.clone()),
                        },
                    )
                    .await?;

                    if push_head != member.orig_head {
                        store_pending_push_head(deps, member.entry.id, &push_head).await?;
                        deps.git
                            .force_push_lease(
                                &work_dir,
                                &push_head,
                                &member.entry.branch,
                                &member.orig_head,
                            )
                            .await?;
                    }

                    let entered_waiting = deps
                        .db
                        .update_land_queue_state_if_effective_head(
                            UpdateLandQueueStateRequest {
                                id: member.entry.id,
                                state: LandQueueState::WaitingChecks,
                                rebased_head: Some(push_head.clone()),
                                patch_id: if member
                                    .entry
                                    .patch_id
                                    .as_deref()
                                    .unwrap_or("")
                                    .is_empty()
                                {
                                    member.verified_patch_id.clone()
                                } else {
                                    None
                                },
                                reason: Some(format!(
                                    "Batch `{}` passed; landing PR #{} ({}/{}).",
                                    &batch_id[..8],
                                    member.entry.pr_number,
                                    idx + 1,
                                    batch_len
                                )),
                                failing_checks: Some(Vec::new()),
                                batch_id: Some(Some(batch_id.clone())),
                                failure_card: None,
                            },
                            member.orig_head.clone(),
                        )
                        .await?;
                    clear_pending_push_head(deps, member.entry.id).await;
                    match entered_waiting {
                        LandQueueHeadGuardOutcome::Updated => {}
                        LandQueueHeadGuardOutcome::NotActive => {
                            clear_batch_waiting_receipt(deps, member.entry.id).await;
                            return_batch_remainder_to_queued(
                                deps,
                                &stacked[(idx + 1)..],
                                &batch_id,
                                format!(
                                    "Batch `{}` stopped because PR #{} is no longer active; re-verifying remaining PRs.",
                                    &batch_id[..8],
                                    member.entry.pr_number
                                ),
                            )
                            .await?;
                            return Ok(report);
                        }
                        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                            actual_effective_head,
                        } => {
                            clear_batch_waiting_receipt(deps, member.entry.id).await;
                            let reason = format!(
                                "POLICY_REFUSAL: Verification policy changes require manual review (live queue effective head drifted before batch waiting_checks: {} != {}).",
                                short(&actual_effective_head),
                                short(&member.orig_head),
                            );
                            dequeue_entry(
                                deps,
                                &member.entry,
                                FailureKind::Other,
                                reason,
                                Vec::new(),
                                true,
                            )
                            .await;
                            report.dequeued += 1;
                            return_batch_remainder_to_queued(
                                deps,
                                &stacked[(idx + 1)..],
                                &batch_id,
                                format!(
                                    "Batch `{}` stopped because PR #{} queue head drifted; re-verifying remaining PRs.",
                                    &batch_id[..8],
                                    member.entry.pr_number
                                ),
                            )
                            .await?;
                            return Ok(report);
                        }
                    }

                    if let Some(status_context) = profile.effective_status_context() {
                        deps.github
                            .set_commit_status(
                                &profile.repository,
                                &push_head,
                                "success",
                                status_context,
                                "Configured builder checks passed (land batch)",
                            )
                            .await?;
                    }

                    let mut updated = member.entry.clone();
                    updated.rebased_head = Some(push_head);
                    if updated.patch_id.as_deref().unwrap_or("").is_empty() {
                        updated.patch_id = member.verified_patch_id.clone();
                    }
                    updated.state = LandQueueState::WaitingChecks;
                    updated.batch_id = Some(batch_id.clone());
                    match initial_waiting_checks_poll(
                        deps,
                        profile,
                        &updated,
                        &cancel,
                        "batch landing",
                    )
                    .await?
                    {
                        AdvanceOutcome::Merged => {
                            report.merged += 1;
                            prev_expected_tree = member.expected_tree.clone();
                        }
                        AdvanceOutcome::Dequeued => {
                            report.dequeued += 1;
                            return_batch_remainder_to_queued(
                                deps,
                                &stacked[(idx + 1)..],
                                &batch_id,
                                format!(
                                    "Batch `{}` stopped after PR #{} was dequeued; re-verifying remaining PRs.",
                                    &batch_id[..8],
                                    member.entry.pr_number
                                ),
                            )
                            .await?;
                            return Ok(report);
                        }
                        AdvanceOutcome::Requeued => {
                            report.advanced += 1;
                            return_batch_remainder_to_queued(
                                deps,
                                &stacked[(idx + 1)..],
                                &batch_id,
                                format!(
                                    "Batch `{}` stopped before PR #{}: base branch or verification policy drifted; re-verifying remaining PRs.",
                                    &batch_id[..8],
                                    member.entry.pr_number
                                ),
                            )
                            .await?;
                            return Ok(report);
                        }
                        AdvanceOutcome::Waiting | AdvanceOutcome::Cancelled => {
                            report.advanced += 1;
                            return_batch_remainder_to_queued(
                                deps,
                                &stacked[(idx + 1)..],
                                &batch_id,
                                format!(
                                    "Batch `{}` passed; waiting behind PR #{}.",
                                    &batch_id[..8],
                                    member.entry.pr_number
                                ),
                            )
                            .await?;
                            return Ok(report);
                        }
                    }
                }
                return Ok(report);
            }
            LandVerifyResult::Cancelled => {
                tracing::info!(
                    batch_id = %&batch_id[..8],
                    repo = %profile.repository,
                    "order-up land queue: batch verification cancelled because all batch entries are no longer active"
                );
                return Ok(report);
            }
            LandVerifyResult::Failed {
                stage,
                tail,
                log_path,
                retry_command,
                stage_scope,
                flaky_retries,
            } => {
                // Path-scoped culprit selection: when exactly one member could have
                // triggered the failed stage, dequeue it and re-verify the rest on the
                // new tip; otherwise bisect the failing batch: return all members to `queued` and isolate the
                // left half immediately so batches of size 2..=4 converge without looping.
                // A member whose diff cannot be read is unknown evidence: bisect instead.
                let mut member_paths: Option<Vec<Vec<String>>> =
                    Some(Vec::with_capacity(stacked.len()));
                let mut prev_tip = latest_base.clone();
                for member in &stacked {
                    match deps
                        .git
                        .diff_name_only(&work_dir, &prev_tip, &member.rebased_head)
                        .await
                    {
                        Ok(paths) => {
                            if let Some(m) = member_paths.as_mut() {
                                m.push(paths);
                            }
                        }
                        Err(_) => member_paths = None,
                    }
                    prev_tip = member.rebased_head.clone();
                }
                let failed_tests = extract_failing_tests_from_log(&tail);
                let plan = match &member_paths {
                    Some(m) => plan_culprit(stage_scope.as_deref(), &failed_tests, m, glob_match),
                    None => CulpritPlan::Bisect,
                };
                if let CulpritPlan::Suspect(idx) = plan {
                    anyhow::ensure!(
                        idx < stacked.len(),
                        "suspect index outside the verified batch"
                    );
                    let suspect = stacked.remove(idx).entry;
                    let mut remainder = Vec::with_capacity(stacked.len());
                    for member in stacked {
                        deps.db
                            .update_land_queue_state(UpdateLandQueueStateRequest {
                                id: member.entry.id,
                                state: LandQueueState::Queued,
                                rebased_head: None,
                                patch_id: None,
                                reason: Some(format!(
                                    "Batch `{}` failed at `{stage}`; suspect PR isolated, re-verifying remainder.",
                                    &batch_id[..8]
                                )),
                                failing_checks: None,
                                batch_id: Some(None),
                                failure_card: None,
                            })
                            .await?;
                        remainder.push(member.entry);
                    }
                    let mut summary = format!(
                        "VERIFICATION_FAILED: batch stage `{stage}` failed; PR #{} is the suspected culprit by path-scoped selection.",
                        suspect.pr_number
                    );
                    summary.push_str(&flaky_retry_note(flaky_retries));
                    let mut failing_checks = vec![format!("stage:{stage}")];
                    failing_checks.extend(failed_tests.clone());
                    let mut card = verification_failure_card(
                        &suspect,
                        summary.clone(),
                        VerifyFailureDetail {
                            stage: &stage,
                            tail: &tail,
                            failed_tests,
                            base: Some(latest_base.clone()),
                            head: Some(stack_tip.clone()),
                            log_path,
                            retry_command,
                        },
                    );
                    card.retries = flaky_retries;
                    card.notes = Some(
                        "Suspect chosen by path-scoped culprit selection (not individually verified); re-queue if you believe it is innocent."
                            .to_owned(),
                    );
                    dequeue_entry_with_card(deps, &suspect, summary, failing_checks, true, card)
                        .await;
                    report.dequeued += 1;
                    if remainder.len() == 1 {
                        let _ = run_single_entry_with_retry(
                            deps,
                            profile,
                            &remainder[0],
                            cancel,
                            &mut report,
                            "single-PR remainder after culprit isolation",
                        )
                        .await;
                        return Ok(report);
                    }
                    current_batch = remainder;
                    continue;
                }
                let entries_only: Vec<LandQueueEntry> =
                    stacked.into_iter().map(|m| m.entry).collect();
                for entry in &entries_only {
                    deps.db
                        .update_land_queue_state(UpdateLandQueueStateRequest {
                            id: entry.id,
                            state: LandQueueState::Queued,
                            rebased_head: None,
                            patch_id: None,
                            reason: Some(format!(
                                "Batch `{}` failed at `{stage}`; bisecting to isolate culprit.",
                                &batch_id[..8]
                            )),
                            failing_checks: None,
                            batch_id: Some(None),
                            failure_card: None,
                        })
                        .await?;
                }
                let Some((left, _right)) = bisect_batch(&entries_only) else {
                    return Ok(report);
                };
                if left.len() == 1 {
                    let _ = run_single_entry_with_retry(
                        deps,
                        profile,
                        &left[0],
                        cancel,
                        &mut report,
                        "single-PR bisect left half",
                    )
                    .await;
                    return Ok(report);
                }
                // Strictly smaller left half (len >= 2): continue bisecting iteratively.
                current_batch = left;
                report.advanced += 1;
            }
        }
    }

    Ok(report)
}

struct WorkDirGuard(PathBuf);

/// Fail-closed evaluator deciding whether a passing verification receipt from
/// `(old_base, pre_rebase_tree)` can be delta-carried onto `(latest_base, actual_tree)`.
///
/// Never propagates git/DB probe errors (logs a warning and returns `Ok(None)`) so
/// normal verification runs fail-closed without triggering a `POLICY_REFUSAL` dequeue.
#[allow(clippy::too_many_arguments)]
async fn try_carry_verification_receipt(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    work_dir: &Path,
    old_base: &str,
    latest_base: &str,
    pr_head: &str,
    pre_rebase_tree: &str,
    actual_tree: &str,
    rebased_changed_paths: &[String],
    current_policy: &crate::stages::StagePlan,
    profile_hash: &str,
) -> Result<Option<(order_up_core::land_queue::VerificationReceipt, String)>> {
    try_carry_verification_receipt_with(
        &deps.git,
        deps.db.as_ref(),
        entry,
        work_dir,
        old_base,
        latest_base,
        pr_head,
        pre_rebase_tree,
        actual_tree,
        rebased_changed_paths,
        current_policy,
        profile_hash,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn try_carry_verification_receipt_with(
    git: &GitOps,
    db: &OrderUpWriteDb,
    entry: &LandQueueEntry,
    work_dir: &Path,
    old_base: &str,
    latest_base: &str,
    pr_head: &str,
    pre_rebase_tree: &str,
    actual_tree: &str,
    rebased_changed_paths: &[String],
    current_policy: &crate::stages::StagePlan,
    profile_hash: &str,
) -> Result<Option<(order_up_core::land_queue::VerificationReceipt, String)>> {
    match git.is_ancestor(work_dir, old_base, latest_base).await {
        Ok(true) => {}
        Ok(false) => return Ok(None),
        Err(err) => {
            tracing::warn!(
                entry_id = entry.id,
                pr = entry.pr_number,
                error = %err,
                "order-up land queue: delta --carry denied (is_ancestor probe errored; falling back to verification)"
            );
            return Ok(None);
        }
    }
    let prior = match db
        .latest_verification_receipt(
            &entry.target_id,
            old_base,
            pre_rebase_tree,
            &current_policy.hash,
            profile_hash,
        )
        .await
    {
        Ok(Some(r)) => r,
        Ok(None) => return Ok(None),
        Err(err) => {
            tracing::warn!(
                entry_id = entry.id,
                pr = entry.pr_number,
                error = %err,
                "order-up land queue: delta --carry denied (receipt lookup errored; falling back to verification)"
            );
            return Ok(None);
        }
    };
    if !crate::integrity::protected_paths(&prior.changed_paths).is_empty()
        || !can_promote_verification_receipt(
            &prior,
            &entry.target_id,
            old_base,
            pre_rebase_tree,
            &current_policy.hash,
            profile_hash,
            VerificationTier::Pr,
        )
    {
        return Ok(None);
    }

    // Cryptographically verify a conflict-free 3-way merge of `old_base -> (latest_base, pr_head)`
    // reproduces the exact rebased candidate tree SHA (`actual_tree`).
    let merged_tree = match git
        .merge_tree_clean(work_dir, old_base, latest_base, pr_head)
        .await
    {
        Ok(Some(tree)) => tree,
        Ok(None) => {
            tracing::info!(
                entry_id = entry.id,
                pr = entry.pr_number,
                "order-up land queue: delta --carry denied (git merge-tree reported conflicts)"
            );
            return Ok(None);
        }
        Err(err) => {
            tracing::warn!(
                entry_id = entry.id,
                pr = entry.pr_number,
                error = %err,
                "order-up land queue: delta --carry denied (git merge-tree failed)"
            );
            return Ok(None);
        }
    };
    if merged_tree != actual_tree {
        tracing::info!(
            entry_id = entry.id,
            pr = entry.pr_number,
            merged_tree = %merged_tree,
            actual_tree = %actual_tree,
            "order-up land queue: delta --carry denied (merge-tree SHA differs from rebased tree)"
        );
        return Ok(None);
    }

    let moved_paths = match git.diff_name_only(work_dir, old_base, latest_base).await {
        Ok(paths) => paths,
        Err(err) => {
            tracing::warn!(
                entry_id = entry.id,
                pr = entry.pr_number,
                error = %err,
                "order-up land queue: delta --carry denied (diff_name_only errored; falling back to verification)"
            );
            return Ok(None);
        }
    };
    let moved_scope = crate::scope::resolve_scope(
        current_policy,
        Some(work_dir),
        Some(&moved_paths),
        "verification",
    );
    let rebased_pr_scope = crate::scope::resolve_scope(
        current_policy,
        Some(work_dir),
        Some(rebased_changed_paths),
        "verification",
    );

    match crate::scope::evaluate_receipt_carry(
        current_policy,
        Some(work_dir),
        &prior.scope_json,
        &prior.changed_paths,
        rebased_changed_paths,
        &rebased_pr_scope,
        &moved_paths,
        &moved_scope,
    ) {
        crate::scope::CarryEligibility::Eligible => {
            let Some(carried_scope_json) = crate::scope::attach_carry_metadata_to_scope_json(
                &rebased_pr_scope,
                prior.id,
                old_base,
                pre_rebase_tree,
            ) else {
                tracing::info!(
                    entry_id = entry.id,
                    pr = entry.pr_number,
                    "order-up land queue: delta --carry denied (carried scope_json would truncate)"
                );
                return Ok(None);
            };
            Ok(Some((prior, carried_scope_json)))
        }
        crate::scope::CarryEligibility::Denied { reason } => {
            tracing::info!(
                entry_id = entry.id,
                pr = entry.pr_number,
                reason = %reason,
                "order-up land queue: delta --carry denied; running full verification"
            );
            Ok(None)
        }
    }
}

impl Drop for WorkDirGuard {
    fn drop(&mut self) {
        if self.0.exists() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

pub(crate) enum LandVerifyResult {
    Passed {
        policy_hash: String,
        quick_stages: Vec<String>,
        verif_stages: Vec<String>,
        tree_sha: String,
        changed_paths: Vec<String>,
        scope_json: String,
    },
    /// Verification was cancelled because all watched land-queue entries became terminal
    /// (e.g. `cancelled`, `merged`, or `dequeued`) while verification was in flight.
    Cancelled,
    Failed {
        stage: String,
        tail: String,
        log_path: Option<String>,
        retry_command: Option<String>,
        /// Failed stage's `paths` + `always_on` globs; `None` when unscoped.
        stage_scope: Option<Vec<String>>,
        /// Known-flaky re-runs already spent on this verification.
        flaky_retries: u32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelWatchMode {
    /// Cancel once every watched entry is terminal (single entries and batches).
    AllTerminal,
    /// Cancel as soon as any watched entry becomes terminal (speculative lanes watching
    /// themselves and all cumulative upstream predecessors).
    AnyTerminal,
}

/// Watches SQLite while a land-queue verification is running and cancels a child
/// [`CancellationToken`] promptly according to [`CancelWatchMode`]. Aborts its watcher
/// task on [`Drop`] so no tasks leak.
struct EntryCancelWatch {
    child_cancel: CancellationToken,
    entry_cancelled: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl EntryCancelWatch {
    fn spawn(
        db: Arc<OrderUpWriteDb>,
        watched_ids: Vec<i64>,
        mode: CancelWatchMode,
        parent_cancel: &CancellationToken,
    ) -> Self {
        let child_cancel = parent_cancel.child_token();
        let entry_cancelled = Arc::new(AtomicBool::new(false));
        let watch_cancel = child_cancel.clone();
        let flag = Arc::clone(&entry_cancelled);
        let task = tokio::spawn(async move {
            let mut commits = db.subscribe_commits();
            loop {
                let retry = match watched_entries_triggered_cancel(&db, &watched_ids, mode).await {
                    Ok(true) => {
                        flag.store(true, Ordering::SeqCst);
                        watch_cancel.cancel();
                        break;
                    }
                    Ok(false) => false,
                    Err(_) => true,
                };
                tokio::select! {
                    _ = watch_cancel.cancelled() => break,
                    result = commits.changed() => {
                        if result.is_err() {
                            watch_cancel.cancel();
                            break;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(250)), if retry => {}
                }
            }
        });
        Self {
            child_cancel,
            entry_cancelled,
            task: Some(task),
        }
    }

    fn token(&self) -> CancellationToken {
        self.child_cancel.clone()
    }

    fn is_cancelled(&self) -> bool {
        self.child_cancel.is_cancelled() || self.entry_cancelled.load(Ordering::SeqCst)
    }

    async fn stop(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for EntryCancelWatch {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn watched_entries_triggered_cancel(
    db: &OrderUpWriteDb,
    watched_ids: &[i64],
    mode: CancelWatchMode,
) -> anyhow::Result<bool> {
    let mut failed = None;
    for &id in watched_ids {
        match db.get_land_queue_entry(id).await {
            Ok(entry) => {
                let terminal = entry.is_none_or(|row| !row.state.is_active());
                if terminal == (mode == CancelWatchMode::AnyTerminal) {
                    return Ok(terminal);
                }
            }
            Err(err) => failed = Some(err),
        }
    }
    if let Some(err) = failed {
        return Err(err.into());
    }
    Ok(!watched_ids.is_empty() && mode == CancelWatchMode::AllTerminal)
}

/// Neutral dequeue-reason suffix describing automatic known-flaky retries spent.
fn flaky_retry_note(retries: u32) -> String {
    match retries {
        0 => String::new(),
        n => format!(" Automatic known-flaky retries spent: {n}; the final failure persisted."),
    }
}

// The sandbox task also hashes the request's target, phase, revisions and policy.
// Batch and train UUIDs are ephemeral, so use the ordered queue entries instead.
fn sandbox_land_run_id(
    entry_id: i64,
    watched_ids: &[i64],
    mode: CancelWatchMode,
    flaky_retries: u32,
) -> Uuid {
    let key = json!([
        "order-up-land",
        entry_id,
        watched_ids,
        mode == CancelWatchMode::AnyTerminal,
        flaky_retries,
    ]);
    Uuid::new_v5(&Uuid::NAMESPACE_OID, key.to_string().as_bytes())
}

/// Verify, re-running the same head up to `land_flaky_retries` times when every failing
/// test is known-flaky (see `decide_flaky_retry`). A pass after a retry records the
/// failed tests as `flaky`; failures are recorded by the caller as before.
#[allow(clippy::too_many_arguments)]
#[tracing::instrument(skip_all, name = "land.verify", fields(entry_id = entry.id, pr = entry.pr_number))]
async fn verify_land_commit(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    watched_ids: &[i64],
    watch_mode: CancelWatchMode,
    work_dir: &Path,
    base: &str,
    head: &str,
    pushed_replaced_head: Option<&str>,
    cancel: CancellationToken,
) -> Result<LandVerifyResult> {
    let watch = EntryCancelWatch::spawn(
        Arc::clone(&deps.db),
        watched_ids.to_vec(),
        watch_mode,
        &cancel,
    );
    // Reviewed policy updates must land alone. Never extend the review to a
    // speculative tip, batch, remote build, or rebase onto a different commit.
    let reviewed = deps.config.runtime == order_up_core::config::RuntimeMode::Local
        && matches!(watch_mode, CancelWatchMode::AllTerminal)
        && watched_ids == [entry.id]
        && entry.batch_id.is_none()
        && profile
            .policy_review
            .as_ref()
            .is_some_and(|review| review.matches(entry.pr_number, base, head));
    let max_retries = deps.config.land_flaky_retries;
    let mut retries = 0u32;
    let mut recovered: BTreeSet<String> = BTreeSet::new();
    let final_result = loop {
        if watch.is_cancelled() {
            break Ok(LandVerifyResult::Cancelled);
        }
        // Trusted `skill-consolidate` runs land strictly as singletons after verifying
        // authoritative DB provenance, live PR identity, and exact reviewed content
        // reconstruction across clean rebases. Re-evaluate before every attempt so
        // concurrent watcher updates, supersession, or cancellations are caught.
        // Post-push GraphQL propagation reinspection is permitted ONLY on the initial
        // attempt immediately following our own successful `force_push_lease`.
        let attempt_replaced_head = if retries == 0 {
            pushed_replaced_head
        } else {
            None
        };
        let skill_binding = match resolve_trusted_skill_consolidate_task_kind(
            deps,
            profile,
            entry,
            watched_ids,
            watch_mode,
            reviewed,
            work_dir,
            base,
            head,
            attempt_replaced_head,
            &watch.token(),
        )
        .await
        {
            Ok(SkillConsolidateResolution::Trusted(binding)) => Some(binding),
            Ok(SkillConsolidateResolution::Ordinary) => None,
            Ok(SkillConsolidateResolution::Cancelled) => break Ok(LandVerifyResult::Cancelled),
            Ok(SkillConsolidateResolution::Refused(reason)) => {
                clear_skill_verification_binding(deps, entry.id).await;
                break Err(anyhow::Error::new(AdapterError::refused(None, reason)));
            }
            Err(err) => break Err(err),
        };
        if watch.is_cancelled() {
            break Ok(LandVerifyResult::Cancelled);
        }
        let task_kind = skill_binding.as_ref().map(|_| SKILL_CONSOLIDATE_TASK);
        let result = match run_land_policies(reviewed, |pass| {
            let pass_span =
                tracing::info_span!("land.verify_pass", entry_id = entry.id, pass = ?pass);
            verify_land_commit_once(
                deps,
                profile,
                LandVerification {
                    id: entry.id,
                    target_id: &entry.target_id,
                    pr_number: Some(entry.pr_number),
                    run_id: entry.run_id.as_deref(),
                    batch: entry.batch_id.is_some(),
                    task_kind,
                },
                work_dir,
                base,
                head,
                watch.token(),
                pass,
                if deps.config.sandbox_verification() {
                    sandbox_land_run_id(entry.id, watched_ids, watch_mode, retries)
                } else {
                    Uuid::new_v4()
                },
            )
            .instrument(pass_span)
        })
        .await
        {
            Ok(res) => res,
            Err(err) => break Err(err),
        };
        let LandVerifyResult::Failed {
            stage,
            tail,
            log_path,
            retry_command,
            stage_scope,
            ..
        } = result
        else {
            if matches!(result, LandVerifyResult::Passed { .. }) {
                if watch.is_cancelled() {
                    break Ok(LandVerifyResult::Cancelled);
                }
                let expected_queue_head = if profile.merge.land == LandStrategy::FastForward {
                    entry.rebased_head.as_deref().unwrap_or(&entry.queued_head)
                } else {
                    head
                };
                if let Some(initial_binding) = skill_binding.as_ref() {
                    // Revalidate authoritative run, PR, and content bindings before
                    // consuming a `skill-consolidate` pass and atomically persist the
                    // verified binding only while `COALESCE(rebased_head, queued_head)`
                    // still equals `expected_queue_head`. Never allow post-push lag
                    // reinspection here: pre-verification already observed the settled live head.
                    match resolve_trusted_skill_consolidate_task_kind(
                        deps,
                        profile,
                        entry,
                        watched_ids,
                        watch_mode,
                        reviewed,
                        work_dir,
                        base,
                        head,
                        None,
                        &watch.token(),
                    )
                    .await
                    {
                        Ok(SkillConsolidateResolution::Trusted(fresh_binding))
                            if fresh_binding.run_id == initial_binding.run_id
                                && fresh_binding.attempt == initial_binding.attempt
                                && fresh_binding.verified_head == head =>
                        {
                            match store_skill_verification_binding_if_effective_head(
                                deps,
                                entry.id,
                                expected_queue_head,
                                &fresh_binding,
                            )
                            .await
                            {
                                Ok(LandQueueHeadGuardOutcome::Updated) => {}
                                Ok(LandQueueHeadGuardOutcome::NotActive) => {
                                    clear_skill_verification_binding(deps, entry.id).await;
                                    break Ok(LandVerifyResult::Cancelled);
                                }
                                Ok(LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                                    actual_effective_head,
                                }) => {
                                    clear_skill_verification_binding(deps, entry.id).await;
                                    break Err(effective_head_drift_refusal(
                                        "before binding persistence",
                                        &actual_effective_head,
                                        expected_queue_head,
                                    ));
                                }
                                Err(err) => {
                                    clear_skill_verification_binding(deps, entry.id).await;
                                    break Err(err);
                                }
                            }
                        }
                        Ok(SkillConsolidateResolution::Cancelled) => {
                            clear_skill_verification_binding(deps, entry.id).await;
                            break Ok(LandVerifyResult::Cancelled);
                        }
                        Ok(SkillConsolidateResolution::Refused(reason)) => {
                            clear_skill_verification_binding(deps, entry.id).await;
                            break Err(anyhow::Error::new(AdapterError::refused(None, reason)));
                        }
                        Ok(_) => {
                            clear_skill_verification_binding(deps, entry.id).await;
                            let terminal = match deps.db.get_land_queue_entry(entry.id).await {
                                Ok(current) => current.is_none_or(|e| !e.state.is_active()),
                                Err(err) => break Err(err.into()),
                            };
                            if terminal {
                                break Ok(LandVerifyResult::Cancelled);
                            }
                            break Err(anyhow::Error::new(AdapterError::refused(
                                None,
                                "Verification policy changes require manual review: skill-consolidate provenance or PR head changed during verification",
                            )));
                        }
                        Err(err) => break Err(err),
                    }
                } else if is_singleton_non_stacked_verification(
                    entry,
                    watched_ids,
                    watch_mode,
                    reviewed,
                ) {
                    clear_skill_verification_binding(deps, entry.id).await;
                    match deps.db.get_land_queue_entry(entry.id).await {
                        Ok(None) => break Ok(LandVerifyResult::Cancelled),
                        Ok(Some(live_entry)) if !live_entry.state.is_active() => {
                            break Ok(LandVerifyResult::Cancelled);
                        }
                        Ok(Some(live_entry)) => {
                            let effective_live_queue_head = live_entry
                                .rebased_head
                                .as_deref()
                                .unwrap_or(&live_entry.queued_head);
                            if effective_live_queue_head != expected_queue_head {
                                tracing::warn!(
                                    entry_id = live_entry.id,
                                    effective_live_queue_head,
                                    expected_queue_head,
                                    "order-up land queue: refusing singleton verification pass (live queue effective head drifted)"
                                );
                                break Err(anyhow::Error::new(AdapterError::refused(
                                    None,
                                    format!(
                                        "Verification policy changes require manual review: live queue effective head drifted ({} != {})",
                                        short(effective_live_queue_head),
                                        short(expected_queue_head),
                                    ),
                                )));
                            }
                        }
                        Err(err) => break Err(err.into()),
                    }
                }
            }
            if matches!(result, LandVerifyResult::Passed { .. }) && !recovered.is_empty() {
                let observed_at = format_utc_seconds(deps.db.now());
                let records = recovered
                    .iter()
                    .map(|t| RecordTestOutcomeRequest {
                        repository: profile.repository.clone(),
                        test_name: t.clone(),
                        source: "land_queue_flaky_retry".to_owned(),
                        outcome: "flaky".to_owned(),
                        head: Some(head.to_owned()),
                        branch: Some(entry.branch.clone()),
                        run_id: entry.run_id.clone(),
                        detail_url: Some(entry.pr_url.clone()),
                        observed_at: observed_at.clone(),
                    })
                    .collect();
                let _ = deps.db.record_test_outcomes(records).await;
            }
            break Ok(result);
        };
        if watch.is_cancelled() {
            break Ok(LandVerifyResult::Cancelled);
        }
        let failed_tests = extract_failing_tests_from_log(&tail);
        let retry = max_retries > 0
            && !watch.is_cancelled()
            && !failed_tests.is_empty()
            && retries < max_retries
            && {
                let health = crate::test_health::health_by_test(&deps.db, &profile.repository)
                    .await
                    .unwrap_or_default();
                decide_flaky_retry(
                    &failed_tests,
                    |t| health.get(t).copied().unwrap_or(TestHealthStatus::Unknown),
                    retries,
                    max_retries,
                ) == FlakyRetryDecision::Retry
            };
        if !retry {
            break Ok(LandVerifyResult::Failed {
                stage,
                tail,
                log_path,
                retry_command,
                stage_scope,
                flaky_retries: retries,
            });
        }
        retries += 1;
        recovered.extend(failed_tests);
    };
    watch.stop().await;
    final_result
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PolicyPass {
    Frozen,
    ReviewedBase,
    ReviewedHead,
}

// Each pass gets its own bundle, workspace and verifier evidence. The caller
// can only post a status after both policies have passed on the same commit.
#[tracing::instrument(skip_all, name = "land.policies", fields(reviewed = reviewed))]
async fn run_land_policies<F, Fut>(reviewed: bool, mut run: F) -> Result<LandVerifyResult>
where
    F: FnMut(PolicyPass) -> Fut,
    Fut: std::future::Future<Output = Result<LandVerifyResult>>,
{
    if !reviewed {
        return run(PolicyPass::Frozen).await;
    }
    match run(PolicyPass::ReviewedBase).await? {
        LandVerifyResult::Passed { .. } => run(PolicyPass::ReviewedHead).await,
        other => Ok(other),
    }
}

pub(crate) struct LandVerification<'a> {
    pub id: i64,
    pub target_id: &'a str,
    pub pr_number: Option<u64>,
    pub run_id: Option<&'a str>,
    pub batch: bool,
    pub task_kind: Option<&'a str>,
}

fn is_full_hex_sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_singleton_non_stacked_verification(
    entry: &LandQueueEntry,
    watched_ids: &[i64],
    watch_mode: CancelWatchMode,
    reviewed: bool,
) -> bool {
    !reviewed
        && matches!(watch_mode, CancelWatchMode::AllTerminal)
        && watched_ids == [entry.id]
        && entry.batch_id.is_none()
        && entry.depends_on_pr.is_none()
        && entry.stack_base.is_none()
}

async fn load_reviewed_commit_tree(
    deps: &LandQueueDeps,
    work_dir: &Path,
    run_id: &str,
    attempt: i64,
    run_base: &str,
    run_head: &str,
) -> Option<String> {
    let head_tree_spec = format!("{run_head}^{{tree}}");
    let base_commit_spec = format!("{run_base}^{{commit}}");
    if let (Ok(tree), Ok(_)) = (
        deps.git.rev_parse(work_dir, &head_tree_spec).await,
        deps.git.rev_parse(work_dir, &base_commit_spec).await,
    ) {
        if is_full_hex_sha(&tree) {
            return Some(tree);
        }
    }
    if attempt <= 0
        || run_id.is_empty()
        || run_id == "."
        || run_id.contains('/')
        || run_id.contains('\\')
        || run_id.contains("..")
    {
        return None;
    }
    let bundle_path = deps
        .inputs_dir
        .join(format!("{run_id}-{attempt}-candidate.bundle"));
    if !bundle_path.is_file() {
        return None;
    }
    deps.git.unbundle(work_dir, &bundle_path).await.ok()?;
    deps.git.rev_parse(work_dir, &base_commit_spec).await.ok()?;
    let tree = deps.git.rev_parse(work_dir, &head_tree_spec).await.ok()?;
    is_full_hex_sha(&tree).then_some(tree)
}

/// Fail-closed check resolving `Ok(Some("skill-consolidate"))` for singleton Land Queue
/// fresh verification ONLY when authoritative DB provenance, live same-repository GitHub
/// PR identity, and exact byte-for-byte reviewed tree reconstruction match the reviewed
/// `skill-consolidate` run across clean rebases.
///
/// Any unlinked PR, non-`skill-consolidate` run (including `bootstrap-verification`),
/// batch/speculative/stacked entry, stale or mismatched target/repo/PR/branch/profile/head,
/// cross-repository PR, superseded or competing run on the canonical PR, missing passing
/// review identity, missing reconstruction bundle, whitespace or content drift, or
/// disallowed path/mode returns `Ok(None)` (`Ordinary` policy). Transient DB or GitHub
/// lookup failures propagate as `Err` rather than silently downgrading to a permanent
/// policy refusal.
fn is_fresh_independent_review_detail(detail: Option<&str>) -> bool {
    let Some(raw) = detail.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw) else {
        return false;
    };
    let Some(obj) = parsed.as_object() else {
        return false;
    };
    !obj.contains_key("carried_review_from_head")
        && !obj.contains_key("carried_review_from_attempt")
        && !obj.contains_key("prior_review_detail")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkillPublishedHeadCheck {
    Valid,
    MalformedExplicit,
    InitialHeadMismatch,
    Drifted,
}

/// Shared fail-closed published-head guard used across BOTH fresh verification
/// (`resolve_trusted_skill_consolidate_task_kind`) and merge admission
/// (`revalidate_skill_consolidate_for_merge_admission`).
///
/// - When `run.published_head` is `None` (initial publication before `pr_watch`
///   observes any head divergence): accept ONLY when the validated reviewed
///   `run_head` equals the entry's original `queued_head`.
/// - When `run.published_head` is `Some(raw)`: NEVER fall back to `run_head`.
///   Require `raw` to be a valid 40-hex SHA matching one of `allowed_heads`.
fn check_skill_published_head(
    run_published_head: Option<&str>,
    run_head: &str,
    queued_head: &str,
    allowed_heads: &[&str],
) -> SkillPublishedHeadCheck {
    match run_published_head {
        None => {
            if is_full_hex_sha(run_head) && run_head == queued_head {
                SkillPublishedHeadCheck::Valid
            } else {
                SkillPublishedHeadCheck::InitialHeadMismatch
            }
        }
        Some(raw) => {
            if !is_full_hex_sha(raw) {
                return SkillPublishedHeadCheck::MalformedExplicit;
            }
            if allowed_heads.contains(&raw) {
                SkillPublishedHeadCheck::Valid
            } else {
                SkillPublishedHeadCheck::Drifted
            }
        }
    }
}

fn matches_queued_pr(pr: &PrRef, profile: &TargetProfile, entry: &LandQueueEntry) -> bool {
    pr.number() == entry.pr_number
        && pr
            .repo()
            .path()
            .as_str()
            .eq_ignore_ascii_case(&profile.repository)
}

fn live_pr_identity_matches(
    live_pr: &LandingPrInfo,
    profile: &TargetProfile,
    live_entry: &LandQueueEntry,
) -> bool {
    let Some(pr) = PrRef::parse_github_pr(&live_pr.url) else {
        return false;
    };
    live_pr.state == PullRequestState::Open
        && !live_pr.is_draft
        && live_pr.is_cross_repository == Some(false)
        && !live_pr.review_decision.is_invalid()
        && live_pr.head_ref_name == live_entry.branch
        && live_pr.base_ref_name == profile.branch
        && matches_queued_pr(&pr, profile, live_entry)
}

enum SkillDbProvenance {
    Valid(Box<LandQueueEntry>, Box<order_up_core::model::RunRow>),
    Ordinary,
    Cancelled,
    Refused(String),
}

enum SkillConsolidateResolution {
    Trusted(SkillConsolidateVerificationBinding),
    Ordinary,
    Cancelled,
    Refused(String),
}

/// Re-read and validate authoritative DB provenance (queue entry, linked
/// `skill-consolidate` run, target/policy/branch/PR binding, and canonical PR
/// uniqueness). Invoked before live PR inspection and again after any bounded
/// post-push wait so stale DB state can never be admitted after waiting.
async fn load_and_validate_skill_db_provenance(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_queue_head: &str,
) -> Result<SkillDbProvenance> {
    let Some(live_entry) = deps.db.get_land_queue_entry(entry.id).await? else {
        return Ok(SkillDbProvenance::Cancelled);
    };
    if !live_entry.state.is_active() {
        return Ok(SkillDbProvenance::Cancelled);
    }
    let effective_live_queue_head = live_entry
        .rebased_head
        .as_deref()
        .unwrap_or(&live_entry.queued_head);
    if effective_live_queue_head != expected_queue_head {
        tracing::warn!(
            entry_id = live_entry.id,
            effective_live_queue_head,
            expected_queue_head,
            "order-up land queue: refusing singleton verification (live queue effective head drifted)"
        );
        return Ok(SkillDbProvenance::Refused(format!(
            "Verification policy changes require manual review: live queue effective head drifted ({} != {})",
            short(effective_live_queue_head),
            short(expected_queue_head),
        )));
    }
    if live_entry.target_id != entry.target_id
        || !live_entry
            .repository
            .eq_ignore_ascii_case(&profile.repository)
        || live_entry.pr_number != entry.pr_number
        || live_entry.branch != entry.branch
        || live_entry.base_branch != profile.branch
        || live_entry.queued_head != entry.queued_head
        || live_entry.run_id != entry.run_id
        || live_entry.batch_id.is_some()
        || live_entry.depends_on_pr.is_some()
        || live_entry.stack_base.is_some()
    {
        return Ok(SkillDbProvenance::Ordinary);
    }

    // 2. Trusted DB-linked run provenance: strictly `skill-consolidate` only.
    let Some(run_id) = live_entry.run_id.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(SkillDbProvenance::Ordinary);
    };
    let Some(run) = deps.db.read_handle().run_by_id(run_id).await? else {
        return Ok(SkillDbProvenance::Ordinary);
    };
    if run_task_kind(run.task_spec.as_deref()).as_deref() != Some(SKILL_CONSOLIDATE_TASK) {
        return Ok(SkillDbProvenance::Ordinary);
    }
    if let Some(raw_spec) = run.task_spec.as_deref() {
        if let Ok(spec) = serde_json::from_str::<serde_json::Value>(raw_spec) {
            if let Some(spec_target) = spec.get("inputs").and_then(|i| i.get("target_id")) {
                if spec_target.as_str() != Some(run.target_id.as_str()) {
                    tracing::warn!(
                        entry_id = live_entry.id,
                        run_id = %run.id,
                        "order-up land queue: refusing skill-consolidate task_kind (task_spec target_id mismatch)"
                    );
                    return Ok(SkillDbProvenance::Ordinary);
                }
            }
        }
    }

    // 3. Active, clean, uncancelled, non-stage, non-feedback `pr_open` run matching target & policy.
    if run.stage != "pr_open"
        || run.is_cancelled()
        || !run.stage_id.is_empty()
        || run.feedback_parent.is_some()
        || run.target_id != live_entry.target_id
        || run.profile_hash != profile.digest()
    {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            stage = %run.stage,
            "order-up land queue: refusing skill-consolidate task_kind (run state, target, or profile_hash mismatch)"
        );
        return Ok(SkillDbProvenance::Ordinary);
    }

    // 4. Exact repository, canonical PR identity, base branch, and published branch binding.
    if live_entry.branch.is_empty()
        || live_entry.base_branch != profile.branch
        || !live_entry
            .repository
            .eq_ignore_ascii_case(&profile.repository)
        || run.published_branch.as_deref() != Some(live_entry.branch.as_str())
    {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            "order-up land queue: refusing skill-consolidate task_kind (repository or branch mismatch)"
        );
        return Ok(SkillDbProvenance::Ordinary);
    }
    let Some(run_pr_url) = run.pr_url.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(SkillDbProvenance::Ordinary);
    };
    let Some(entry_pr) = PrRef::parse_github_pr(&live_entry.pr_url) else {
        return Ok(SkillDbProvenance::Ordinary);
    };
    let Some(run_pr) = PrRef::parse_github_pr(run_pr_url) else {
        return Ok(SkillDbProvenance::Ordinary);
    };
    if !matches_queued_pr(&entry_pr, profile, &live_entry)
        || !matches_queued_pr(&run_pr, profile, &live_entry)
    {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            pr = live_entry.pr_number,
            "order-up land queue: refusing skill-consolidate task_kind (PR binding mismatch)"
        );
        return Ok(SkillDbProvenance::Ordinary);
    }

    // 5. Unambiguous canonical PR binding: newest run for `(repository, pr_number)` and
    //    zero competing non-cancelled `pr_open` runs.
    let pr_runs = deps
        .db
        .read_handle()
        .runs_for_canonical_pr(&profile.repository, live_entry.pr_number)
        .await?;
    let Some(newest_run) = pr_runs.first() else {
        return Ok(SkillDbProvenance::Ordinary);
    };
    if newest_run.id != run.id {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            latest_run_id = %newest_run.id,
            "order-up land queue: refusing skill-consolidate task_kind (run superseded on canonical PR)"
        );
        return Ok(SkillDbProvenance::Ordinary);
    }
    let competing_open = pr_runs
        .iter()
        .any(|other| other.id != run.id && other.stage == "pr_open" && !other.is_cancelled());
    if competing_open {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            pr = live_entry.pr_number,
            "order-up land queue: refusing skill-consolidate task_kind (ambiguous competing pr_open run)"
        );
        return Ok(SkillDbProvenance::Ordinary);
    }

    Ok(SkillDbProvenance::Valid(
        Box::new(live_entry),
        Box::new(run),
    ))
}

#[allow(clippy::too_many_arguments)]
async fn resolve_trusted_skill_consolidate_task_kind(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    watched_ids: &[i64],
    watch_mode: CancelWatchMode,
    reviewed: bool,
    work_dir: &Path,
    base: &str,
    head: &str,
    pushed_replaced_head: Option<&str>,
    cancel: &CancellationToken,
) -> Result<SkillConsolidateResolution> {
    // 1. Strictly singleton, non-reviewed-policy, non-batch, non-speculative, non-stacked.
    if !is_singleton_non_stacked_verification(entry, watched_ids, watch_mode, reviewed) {
        return Ok(SkillConsolidateResolution::Ordinary);
    }
    if cancel.is_cancelled() {
        return Ok(SkillConsolidateResolution::Cancelled);
    }

    // Expected effective live queue & PR head before trust:
    // - FastForward verifies a local candidate before publishing it to the PR branch,
    //   so both the live PR and DB queue entry still track the pre-publication source.
    // - Forge strategies already persisted and pushed `head` before verification.
    let expected_live_pr_head = if profile.merge.land == LandStrategy::FastForward {
        entry
            .rebased_head
            .as_deref()
            .unwrap_or(&entry.queued_head)
            .to_owned()
    } else {
        head.to_owned()
    };

    // Re-read authoritative queue entry and run provenance from DB before any
    // live GitHub PR inspection.
    let initial_live_entry =
        match load_and_validate_skill_db_provenance(deps, profile, entry, &expected_live_pr_head)
            .await?
        {
            SkillDbProvenance::Valid(live_entry, _run) => *live_entry,
            SkillDbProvenance::Ordinary => return Ok(SkillConsolidateResolution::Ordinary),
            SkillDbProvenance::Cancelled => return Ok(SkillConsolidateResolution::Cancelled),
            SkillDbProvenance::Refused(reason) => {
                return Ok(SkillConsolidateResolution::Refused(reason));
            }
        };

    // 5b. Live GitHub PR verification across ALL landing strategies (Squash, Merge,
    //     FastForward): require open non-draft same-repository PR with exact head/base
    //     branch names and expected live head OID.
    //     Immediately following our own successful `force_push_lease`, permit ONLY a
    //     short bounded reinspection when GitHub GraphQL still reports the exact
    //     immediately replaced OID with unchanged PR identity. Never retry without a
    //     lease push, on foreign/historical heads, or on foreign PR metadata.
    let retry_replaced_head = if profile.merge.land == LandStrategy::FastForward {
        None
    } else {
        pushed_replaced_head.filter(|r| is_full_hex_sha(r) && *r != expected_live_pr_head)
    };
    let mut live_pr = deps
        .github
        .inspect_pr_for_landing(&profile.repository, initial_live_entry.pr_number)
        .await?;
    let mut waited = false;
    for delay in SKILL_POST_PUSH_REINSPECT_DELAYS {
        if !live_pr_identity_matches(&live_pr, profile, &initial_live_entry) {
            break;
        }
        if live_pr.head_ref_oid == expected_live_pr_head {
            break;
        }
        if retry_replaced_head != Some(live_pr.head_ref_oid.as_str()) {
            break;
        }
        waited = true;
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(SkillConsolidateResolution::Cancelled),
            _ = tokio::time::sleep(delay) => {}
        }
        live_pr = deps
            .github
            .inspect_pr_for_landing(&profile.repository, initial_live_entry.pr_number)
            .await?;
    }
    if cancel.is_cancelled() {
        return Ok(SkillConsolidateResolution::Cancelled);
    }
    // Always re-validate authoritative DB provenance after the live GitHub PR
    // inspection network await (even when no lag retry occurred) so mid-inspect
    // cancellation, dequeue, supersession, or queue-head/published_head drift
    // can never pass with a stale snapshot.
    // Preserve cancellation and explicit DB refusal precedence, then reject an
    // ambiguous live review decision for both Valid and Ordinary outcomes before
    // any binding acceptance or Ordinary verification fallback.
    let post_inspect =
        match load_and_validate_skill_db_provenance(deps, profile, entry, &expected_live_pr_head)
            .await?
        {
            SkillDbProvenance::Cancelled => return Ok(SkillConsolidateResolution::Cancelled),
            SkillDbProvenance::Refused(reason) => {
                return Ok(SkillConsolidateResolution::Refused(reason));
            }
            SkillDbProvenance::Valid(fresh_entry, fresh_run) => Some((*fresh_entry, *fresh_run)),
            SkillDbProvenance::Ordinary => None,
        };
    if live_pr.review_decision.is_invalid() {
        tracing::warn!(
            entry_id = initial_live_entry.id,
            run_id = ?post_inspect.as_ref().map(|(_, run)| run.id.as_str()),
            pr = initial_live_entry.pr_number,
            waited,
            "order-up land queue: refusing landing verification (ambiguous PR review decision)"
        );
        return Ok(SkillConsolidateResolution::Refused(
            "Verification policy changes require manual review: PR review decision is ambiguous"
                .to_owned(),
        ));
    }
    let Some((live_entry, run)) = post_inspect else {
        return Ok(SkillConsolidateResolution::Ordinary);
    };
    if !live_pr_identity_matches(&live_pr, profile, &live_entry)
        || live_pr.head_ref_oid != expected_live_pr_head
    {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            pr = live_entry.pr_number,
            is_cross_repository = ?live_pr.is_cross_repository,
            live_head_branch = %live_pr.head_ref_name,
            expected_branch = %live_entry.branch,
            live_head_oid = %live_pr.head_ref_oid,
            expected_live_pr_head = %expected_live_pr_head,
            waited,
            "order-up land queue: refusing skill-consolidate task_kind (live PR identity or head mismatch)"
        );
        return Ok(SkillConsolidateResolution::Ordinary);
    }

    // 6. Published head binding (shared guard with merge admission):
    //    - Absent (`None`) `published_head`: allow ONLY validated reviewed `run.head`
    //      matching original `live_entry.queued_head`.
    //    - Explicit (`Some(...)`) `published_head`: NEVER fall back to `run.head`;
    //      require a valid 40-hex SHA matching a controller-tracked head.
    let Some(run_head) = run.head.as_deref().filter(|s| is_full_hex_sha(s)) else {
        return Ok(SkillConsolidateResolution::Ordinary);
    };
    let Some(run_base) = run.base.as_deref().filter(|s| is_full_hex_sha(s)) else {
        return Ok(SkillConsolidateResolution::Ordinary);
    };
    let Some(run_tree) = run.tree.as_deref().filter(|s| is_full_hex_sha(s)) else {
        return Ok(SkillConsolidateResolution::Ordinary);
    };
    let controller_heads = load_controller_heads(deps, live_entry.id).await?;
    let mut allowed_heads: Vec<&str> = vec![
        expected_live_pr_head.as_str(),
        live_entry.queued_head.as_str(),
        head,
    ];
    if let Some(rebased) = entry.rebased_head.as_deref() {
        allowed_heads.push(rebased);
    }
    allowed_heads.extend(controller_heads.iter().map(String::as_str));
    let published_check = check_skill_published_head(
        run.published_head.as_deref(),
        run_head,
        &live_entry.queued_head,
        &allowed_heads,
    );
    if published_check != SkillPublishedHeadCheck::Valid {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            published_check = ?published_check,
            published_head = ?run.published_head,
            run_head,
            queued_head = %live_entry.queued_head,
            controller_heads = ?controller_heads,
            head,
            "order-up land queue: refusing skill-consolidate task_kind (published_head guard failed)"
        );
        return Ok(SkillConsolidateResolution::Ordinary);
    }

    // 7. Exact byte-for-byte reviewed content binding through rebase:
    //    - Require a fresh (non-carried) independent review identity on `run_head`.
    //    - Unrebased (`base == run_base`): candidate tree must equal DB-recorded `run.tree`.
    //    - Rebased (`base != run_base`): load the reviewed commit (from repo or candidate
    //      bundle), verify its tree equals `run.tree`, verify `run_base` is an ancestor of
    //      both `base` and `run_head`, reconstruct the conflict-free 3-way merge tree onto
    //      `base`, and require exact tree SHA equality with the candidate.
    let Some(identity) = deps
        .db
        .change_identity_for_head(&run.id, run.attempt, run_head)
        .await?
    else {
        return Ok(SkillConsolidateResolution::Ordinary);
    };
    if !identity.review_passed
        || !is_fresh_independent_review_detail(identity.review_detail.as_deref())
        || identity.head != run_head
        || identity.base != run_base
        || identity.patch_id.is_empty()
        || identity.changed_paths.is_empty()
    {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            review_passed = identity.review_passed,
            "order-up land queue: refusing skill-consolidate task_kind (missing fresh independent reviewed identity)"
        );
        return Ok(SkillConsolidateResolution::Ordinary);
    }
    if let Some(entry_patch) = live_entry.patch_id.as_deref().filter(|s| !s.is_empty()) {
        if entry_patch != identity.patch_id {
            tracing::warn!(
                entry_id = live_entry.id,
                run_id = %run.id,
                "order-up land queue: refusing skill-consolidate task_kind (entry patch_id mismatch)"
            );
            return Ok(SkillConsolidateResolution::Ordinary);
        }
    }
    let Ok(live_tree) = deps
        .git
        .rev_parse(work_dir, &format!("{head}^{{tree}}"))
        .await
    else {
        return Ok(SkillConsolidateResolution::Ordinary);
    };
    if !is_full_hex_sha(&live_tree) {
        return Ok(SkillConsolidateResolution::Ordinary);
    }
    if base == run_base {
        if live_tree != run_tree {
            tracing::warn!(
                entry_id = live_entry.id,
                run_id = %run.id,
                "order-up land queue: refusing skill-consolidate task_kind (unrebased tree mismatch)"
            );
            return Ok(SkillConsolidateResolution::Ordinary);
        }
    } else {
        let Some(reviewed_commit_tree) =
            load_reviewed_commit_tree(deps, work_dir, &run.id, run.attempt, run_base, run_head)
                .await
        else {
            tracing::warn!(
                entry_id = live_entry.id,
                run_id = %run.id,
                "order-up land queue: refusing skill-consolidate task_kind (reviewed commit unavailable for exact tree reconstruction)"
            );
            return Ok(SkillConsolidateResolution::Ordinary);
        };
        if reviewed_commit_tree != run_tree {
            tracing::warn!(
                entry_id = live_entry.id,
                run_id = %run.id,
                "order-up land queue: refusing skill-consolidate task_kind (reviewed commit tree disagrees with DB run.tree)"
            );
            return Ok(SkillConsolidateResolution::Ordinary);
        }
        if deps.git.is_ancestor(work_dir, run_base, base).await.ok() != Some(true)
            || deps
                .git
                .is_ancestor(work_dir, run_base, run_head)
                .await
                .ok()
                != Some(true)
        {
            tracing::warn!(
                entry_id = live_entry.id,
                run_id = %run.id,
                "order-up land queue: refusing skill-consolidate task_kind (base ancestry mismatch)"
            );
            return Ok(SkillConsolidateResolution::Ordinary);
        }
        let Some(reconstructed_tree) = deps
            .git
            .merge_tree_clean(work_dir, run_base, base, run_head)
            .await
            .ok()
            .flatten()
        else {
            tracing::warn!(
                entry_id = live_entry.id,
                run_id = %run.id,
                "order-up land queue: refusing skill-consolidate task_kind (exact 3-way reconstruction conflicted or failed)"
            );
            return Ok(SkillConsolidateResolution::Ordinary);
        };
        if live_tree != reconstructed_tree {
            tracing::warn!(
                entry_id = live_entry.id,
                run_id = %run.id,
                live_tree = %live_tree,
                reconstructed_tree = %reconstructed_tree,
                "order-up land queue: refusing skill-consolidate task_kind (rebased candidate tree differs from reconstructed reviewed tree)"
            );
            return Ok(SkillConsolidateResolution::Ordinary);
        }
    }

    let Ok(live_patch_id) = deps.git.patch_id(work_dir, base, head).await else {
        return Ok(SkillConsolidateResolution::Ordinary);
    };
    if live_patch_id.is_empty() || live_patch_id != identity.patch_id {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            "order-up land queue: refusing skill-consolidate task_kind (candidate patch_id differs from reviewed content)"
        );
        return Ok(SkillConsolidateResolution::Ordinary);
    }
    let Ok(raw_entries) =
        crate::integrity::diff_raw_entries(deps.runner.as_ref(), work_dir, base, head).await
    else {
        return Ok(SkillConsolidateResolution::Ordinary);
    };
    if raw_entries.is_empty() {
        return Ok(SkillConsolidateResolution::Ordinary);
    }
    if !crate::integrity::protected_diff_entries_for_task(
        &raw_entries,
        Some(SKILL_CONSOLIDATE_TASK),
    )
    .is_empty()
    {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            "order-up land queue: refusing skill-consolidate task_kind (disallowed path or file mode)"
        );
        return Ok(SkillConsolidateResolution::Ordinary);
    }
    let live_paths: BTreeSet<&str> = raw_entries.iter().map(|e| e.path.as_str()).collect();
    let reviewed_paths: BTreeSet<&str> =
        identity.changed_paths.iter().map(String::as_str).collect();
    if live_paths != reviewed_paths {
        tracing::warn!(
            entry_id = live_entry.id,
            run_id = %run.id,
            "order-up land queue: refusing skill-consolidate task_kind (candidate changed paths differ from reviewed content)"
        );
        return Ok(SkillConsolidateResolution::Ordinary);
    }

    Ok(SkillConsolidateResolution::Trusted(
        SkillConsolidateVerificationBinding {
            run_id: run.id,
            attempt: run.attempt,
            base_sha: base.to_owned(),
            verified_head: head.to_owned(),
            profile_hash: profile.digest(),
        },
    ))
}

/// Revalidate a persisted `skill-consolidate` verification binding immediately before
/// merge admission (covering `WaitingChecks` across `Manual`/`Auto` and `FastForward`/
/// `Squash`/`Merge`). Checks authoritative run/PR/review provenance AND (for Forge
/// merges) verifies that the live target branch tip still matches `binding.base_sha`
/// (requeueing for fresh verification on base drift).
pub(super) async fn revalidate_skill_consolidate_for_merge_admission(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    verified_head: &str,
    live_info: &LandingPrInfo,
) -> Result<SkillAdmissionOutcome> {
    let Some(raw_binding) = deps
        .db
        .setting_value(&skill_verification_binding_key(entry.id))
        .await?
    else {
        return Ok(SkillAdmissionOutcome::Valid);
    };
    let Ok(binding) = serde_json::from_value::<SkillConsolidateVerificationBinding>(raw_binding)
    else {
        return Ok(SkillAdmissionOutcome::Refuse(
            "POLICY_REFUSAL: corrupt skill-consolidate verification binding before merge."
                .to_owned(),
        ));
    };

    let refuse = |detail: &str| -> Result<SkillAdmissionOutcome> {
        tracing::warn!(
            entry_id = entry.id,
            run_id = %binding.run_id,
            pr = entry.pr_number,
            detail,
            "order-up land queue: refusing skill-consolidate merge admission after provenance drift"
        );
        Ok(SkillAdmissionOutcome::Refuse(format!(
            "POLICY_REFUSAL: Verification policy changes require manual review ({detail})."
        )))
    };

    let Some(live_entry) = deps.db.get_land_queue_entry(entry.id).await? else {
        return refuse("queue entry missing");
    };
    let profile_hash = profile.digest();
    let effective_live_queue_head = live_entry
        .rebased_head
        .as_deref()
        .unwrap_or(&live_entry.queued_head);
    if !live_entry.state.is_active()
        || live_entry.target_id != entry.target_id
        || !live_entry
            .repository
            .eq_ignore_ascii_case(&profile.repository)
        || live_entry.pr_number != entry.pr_number
        || live_entry.branch != entry.branch
        || live_entry.base_branch != profile.branch
        || live_entry.queued_head != entry.queued_head
        || effective_live_queue_head != binding.verified_head
        || live_entry.run_id.as_deref() != Some(binding.run_id.as_str())
        || live_entry.batch_id.is_some()
        || live_entry.depends_on_pr.is_some()
        || live_entry.stack_base.is_some()
        || binding.profile_hash != profile_hash
        || binding.verified_head != verified_head
    {
        return refuse("queue entry, verified head, or target profile drifted while waiting");
    }

    let Some(run) = deps.db.read_handle().run_by_id(&binding.run_id).await? else {
        return refuse("linked skill-consolidate run missing");
    };
    if run.attempt != binding.attempt
        || run_task_kind(run.task_spec.as_deref()).as_deref() != Some(SKILL_CONSOLIDATE_TASK)
        || run.stage != "pr_open"
        || run.is_cancelled()
        || !run.stage_id.is_empty()
        || run.feedback_parent.is_some()
        || run.target_id != live_entry.target_id
        || run.profile_hash != profile_hash
        || run.published_branch.as_deref() != Some(live_entry.branch.as_str())
    {
        return refuse("linked skill-consolidate run state changed while waiting");
    }
    if let Some(raw_spec) = run.task_spec.as_deref() {
        if let Ok(spec) = serde_json::from_str::<serde_json::Value>(raw_spec) {
            if let Some(spec_target) = spec.get("inputs").and_then(|i| i.get("target_id")) {
                if spec_target.as_str() != Some(run.target_id.as_str()) {
                    return refuse("task_spec target_id mismatch");
                }
            }
        }
    }

    let pr_runs = deps
        .db
        .read_handle()
        .runs_for_canonical_pr(&profile.repository, live_entry.pr_number)
        .await?;
    if pr_runs.first().map(|r| r.id.as_str()) != Some(run.id.as_str()) {
        return refuse("linked skill-consolidate run was superseded on canonical PR while waiting");
    }
    if pr_runs
        .iter()
        .any(|other| other.id != run.id && other.stage == "pr_open" && !other.is_cancelled())
    {
        return refuse("competing pr_open run appeared on canonical PR while waiting");
    }

    let Some(pr) = PrRef::parse_github_pr(&live_info.url) else {
        return refuse("malformed live PR URL");
    };
    // At post-publication admission (for BOTH FastForward and Forge strategies), the
    // live PR head on GitHub MUST equal the exact verified candidate SHA.
    if live_info.state != PullRequestState::Open
        || live_info.is_draft
        || live_info.is_cross_repository != Some(false)
        || live_info.review_decision.is_invalid()
        || live_info.head_ref_name != live_entry.branch
        || live_info.base_ref_name != profile.branch
        || !matches_queued_pr(&pr, profile, &live_entry)
        || live_info.head_ref_oid != binding.verified_head
    {
        return refuse("live PR metadata or head changed while waiting");
    }

    let Some(run_head) = run.head.as_deref().filter(|s| is_full_hex_sha(s)) else {
        return refuse("missing run head");
    };
    let Some(run_base) = run.base.as_deref().filter(|s| is_full_hex_sha(s)) else {
        return refuse("missing run base");
    };
    let controller_heads = load_controller_heads(deps, live_entry.id).await?;
    let mut allowed_heads: Vec<&str> = vec![
        binding.verified_head.as_str(),
        live_entry.queued_head.as_str(),
    ];
    if let Some(rebased) = entry.rebased_head.as_deref() {
        allowed_heads.push(rebased);
    }
    allowed_heads.extend(controller_heads.iter().map(String::as_str));
    match check_skill_published_head(
        run.published_head.as_deref(),
        run_head,
        &live_entry.queued_head,
        &allowed_heads,
    ) {
        SkillPublishedHeadCheck::Valid => {}
        SkillPublishedHeadCheck::MalformedExplicit => return refuse("malformed published_head"),
        SkillPublishedHeadCheck::InitialHeadMismatch => {
            return refuse("run head does not match queued head while published_head is absent");
        }
        SkillPublishedHeadCheck::Drifted => {
            return refuse("run published_head drifted while waiting");
        }
    }

    let Some(identity) = deps
        .db
        .change_identity_for_head(&run.id, run.attempt, run_head)
        .await?
    else {
        return refuse("reviewed change identity missing");
    };
    if !identity.review_passed
        || !is_fresh_independent_review_detail(identity.review_detail.as_deref())
        || identity.head != run_head
        || identity.base != run_base
        || identity.patch_id.is_empty()
        || identity.changed_paths.is_empty()
    {
        return refuse("reviewed change identity no longer fresh and passing");
    }

    // For Forge merges, verify the live target branch tip still equals the verified base
    // SHA; if the target branch moved while waiting for checks, return to `Queued` so the
    // PR rebases and runs fresh verification on the new base. (FastForward enforces the
    // same base check inside `fast_forward::land`.)
    if profile.merge.land != LandStrategy::FastForward {
        let remote_url = deps
            .config
            .repositories
            .get(&entry.target_id)
            .cloned()
            .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));
        let dir = tempfile::tempdir()?;
        let check_repo = dir.path().join("base-check");
        deps.git
            .prepare_checkout(
                &deps.config.state,
                &entry.target_id,
                &profile.repository,
                &profile.branch,
                &remote_url,
                &check_repo,
            )
            .await?;
        let live_base = deps.git.rev_parse(&check_repo, "HEAD").await?;
        if live_base != binding.base_sha {
            tracing::info!(
                entry_id = entry.id,
                pr = entry.pr_number,
                verified_base = %binding.base_sha,
                live_base = %live_base,
                "order-up land queue: target base moved while skill-consolidate PR waited for checks; requeuing for fresh verification"
            );
            return Ok(SkillAdmissionOutcome::RequeueForBaseDrift {
                verified_base: binding.base_sha,
                live_base,
            });
        }
    }

    Ok(SkillAdmissionOutcome::Valid)
}

pub(crate) async fn verify_git_candidate(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: LandVerification<'_>,
    repo: &Path,
    base: &str,
    head: &str,
    cancel: CancellationToken,
) -> Result<LandVerifyResult> {
    let pass_span =
        tracing::info_span!("land.verify_pass", entry_id = entry.id, pass = ?PolicyPass::Frozen);
    verify_land_commit_once(
        deps,
        profile,
        entry,
        repo,
        base,
        head,
        cancel,
        PolicyPass::Frozen,
        Uuid::new_v4(),
    )
    .instrument(pass_span)
    .await
}

// Land and standalone PR verification own an in-flight task. Keep the same
// request while waiting for capacity, with one phase timeout of total backoff.
// A worker still receives its full lease, and only stage failures reach flake logic.
#[tracing::instrument(skip_all, name = "verifier.phase", fields(phase = %request.phase))]
async fn run_verifier_phase(
    verifier: &dyn Verifier,
    request: &VerifierRequest,
    log_path: &Path,
    limits: VerifierLimits,
    cancel: &CancellationToken,
) -> AdapterResult<VerificationOutcome> {
    let mut remaining = limits.timeout;
    loop {
        let result = verifier
            .run(request, log_path, limits, cancel.clone())
            .await;
        let Err(AdapterError::SandboxInfra { retry_after, .. }) = &result else {
            return result;
        };
        let delay = (*retry_after).max(Duration::from_millis(1));
        let Some(budget) = remaining.checked_sub(delay) else {
            // Cancellation can arrive while the last ambiguous create returns.
            // Give its durable intent the same stop signal as during backoff.
            if cancel.is_cancelled() {
                return verifier
                    .run(request, log_path, limits, cancel.clone())
                    .await;
            }
            return result;
        };
        remaining = budget;
        tracing::info!(phase = %request.phase, ?delay, "Deferring sandbox verification");
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                // An ambiguous create can still own an intent. The cancelled
                // call records cancellation on adoption and cannot issue a POST.
                return verifier.run(request, log_path, limits, cancel.clone()).await;
            }
            _ = tokio::time::sleep(delay) => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn verify_land_commit_once(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: LandVerification<'_>,
    work_dir: &Path,
    base: &str,
    head: &str,
    watch: CancellationToken,
    pass: PolicyPass,
    run_id: Uuid,
) -> Result<LandVerifyResult> {
    if watch.is_cancelled() {
        return Ok(LandVerifyResult::Cancelled);
    }
    let policy_rev = if pass == PolicyPass::ReviewedHead {
        head
    } else {
        base
    };
    let reviewed = pass != PolicyPass::Frozen;
    let fallback = deps.config.resolve_target_manifest(profile);
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let policy = plan_from_repo_with_fallback(
        deps.runner.as_ref(),
        work_dir,
        policy_rev,
        deps.config.types_dir.as_deref(),
        fallback_ref,
    )
    .await?;
    let changed_paths = deps.git.diff_name_only(work_dir, base, head).await?;
    let tree_sha = deps
        .git
        .rev_parse(work_dir, &format!("{head}^{{tree}}"))
        .await?;
    let all_quick = policy.runnable("quick");
    let quick_scope = crate::scope::resolve_scope_for_stages(
        &policy,
        &all_quick,
        Some(work_dir),
        Some(&changed_paths),
        if reviewed { "full" } else { "quick" },
    );
    let (quick_stages, _) = crate::scope::partition_stages_by_scope(all_quick, &quick_scope);
    let all_verif = policy.verification_stages()?;
    let verif_scope = crate::scope::resolve_scope_for_stages(
        &policy,
        &all_verif,
        Some(work_dir),
        Some(&changed_paths),
        if reviewed { "full" } else { "verification" },
    );
    let (verif_stages, _) = crate::scope::partition_stages_by_scope(all_verif, &verif_scope);
    if reviewed {
        anyhow::ensure!(
            !verif_stages.is_empty(),
            "Reviewed policy must run verification stages"
        );
    }
    let scope_json = verif_scope.to_receipt_json();
    let quick_keys: Vec<String> = quick_stages.iter().map(|(k, _)| k.clone()).collect();
    let verif_keys: Vec<String> = verif_stages.iter().map(|(k, _)| k.clone()).collect();

    let land_uuid = run_id.hyphenated().to_string();
    let bundle_name = format!("{land_uuid}-1-candidate.bundle");
    let bundle_path = deps
        .git
        .create_bundle_atomic(work_dir, &deps.inputs_dir, &bundle_name)
        .await?;
    let log_path =
        deps.config
            .state
            .join("logs")
            .join(format!("land-{}-{}.log", entry.id, &land_uuid[..8]));

    let mut payload = serde_json::Map::new();
    if reviewed {
        payload.insert("reviewed_pr".into(), json!(entry.pr_number));
        payload.insert("policy_revision".into(), json!(policy_rev));
        payload.insert("tier".into(), json!("full"));
        tracing::info!(
            pr = ?entry.pr_number,
            base,
            head,
            policy_rev,
            "verifying reviewed policy"
        );
    } else if !entry.batch && entry.task_kind == Some(SKILL_CONSOLIDATE_TASK) {
        payload.insert("task_kind".into(), json!(SKILL_CONSOLIDATE_TASK));
        tracing::info!(
            pr = ?entry.pr_number,
            run_id = ?entry.run_id,
            base,
            head,
            "verifying trusted skill-consolidate land candidate"
        );
    }
    payload.insert("run_id".into(), json!(land_uuid));
    payload.insert("base".into(), json!(base));
    payload.insert("profile_hash".into(), json!(profile.digest()));
    payload.insert("stage_hash".into(), json!(policy.hash));
    payload.insert("bundle".into(), json!(bundle_path));
    if let Some(ref m) = policy.manifest {
        payload.insert("manifest".into(), json!(m));
    }
    if deps.config.runtime == order_up_core::config::RuntimeMode::Remote {
        payload.insert("repository".into(), json!(profile.repository));
        if profile.uses_git_queue() && deps.config.sandbox_verification() {
            payload.insert("enrolled_git_source".into(), json!(true));
        }
        if let Some(checks) = deps.config.required_actions_checks(profile) {
            payload.insert(
                "required_actions_checks".into(),
                serde_json::to_value(checks)?,
            );
        }
    }
    if deps.config.sandbox_verification() {
        crate::sandbox::push_verify_ref_to_mirror(
            deps.runner.as_ref(),
            &deps.config,
            profile,
            work_dir,
            head,
        )
        .await?;
    }

    let stage_status_github =
        (!entry.batch && !profile.uses_git_queue() && entry.pr_number.is_some())
            .then_some((deps.github.as_ref(), profile));

    let telemetry_source = if entry.batch {
        order_up_core::land_queue::PhaseTelemetrySource::Batch
    } else {
        order_up_core::land_queue::PhaseTelemetrySource::LandQueue
    };
    let telemetry_ctx = crate::scope::PhaseTelemetryContext {
        target_id: entry.target_id,
        repository: &profile.repository,
        source: telemetry_source,
        tier: &verif_scope.tier,
        run_id: entry.run_id,
        pr_number: entry.pr_number,
        head_sha: Some(head),
    };

    if !quick_keys.is_empty() {
        if watch.is_cancelled() {
            return Ok(LandVerifyResult::Cancelled);
        }
        let quick_req = VerifierRequest {
            head: head.to_owned(),
            phase: VerifierPhase::Quick,
            target_id: Some(entry.target_id.to_owned()),
            expected_stages: quick_keys.clone(),
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload: payload.clone(),
        };
        let quick_started = Instant::now();
        let quick_res = if crate::sandbox::should_run_dag_waves(&deps.config, &quick_stages) {
            match crate::sandbox::run_dag_waves(crate::sandbox::DagWavesParams {
                verifier: Arc::clone(&deps.verifier),
                config: &deps.config,
                github: stage_status_github,
                policy: &policy,
                stages: &quick_stages,
                base_request: &quick_req,
                log_path: &log_path,
                cancel: watch.clone(),
                artifact_ttl_secs: crate::sandbox::DEFAULT_ARTIFACT_URL_TTL_SECS,
            })
            .await
            {
                Ok(crate::sandbox::DagWavesOutcome::Passed {
                    merged_evidence, ..
                }) => Ok(VerificationOutcome::Passed(Some(merged_evidence))),
                Ok(crate::sandbox::DagWavesOutcome::StageFailed { evidence, .. }) => {
                    Ok(VerificationOutcome::StageFailed(evidence))
                }
                Err(err) => Err(AdapterError::unavailable(format!("{err:#}"))),
            }
        } else {
            run_verifier_phase(
                deps.verifier.as_ref(),
                &quick_req,
                &log_path,
                deps.config.verifier_limits(&quick_stages),
                &watch,
            )
            .await
        };
        match quick_res {
            Ok(VerificationOutcome::Passed(maybe_ev)) => {
                let elapsed_ms = quick_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                let entries = crate::scope::build_phase_telemetry_requests(
                    &telemetry_ctx,
                    Some(&quick_scope),
                    &quick_keys,
                    maybe_ev.as_ref(),
                    elapsed_ms,
                    true,
                    None,
                );
                let _ = deps.db.record_phase_telemetry(entries).await;
            }
            Ok(VerificationOutcome::StageFailed(ev)) => {
                if watch.is_cancelled() {
                    return Ok(LandVerifyResult::Cancelled);
                }
                let elapsed_ms = quick_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                let stage = ev
                    .failed_stage
                    .clone()
                    .unwrap_or_else(|| "quick".to_owned());
                let entries = crate::scope::build_phase_telemetry_requests(
                    &telemetry_ctx,
                    Some(&quick_scope),
                    &quick_keys,
                    Some(&ev),
                    elapsed_ms,
                    false,
                    Some(&stage),
                );
                let _ = deps.db.record_phase_telemetry(entries).await;
                return Ok(LandVerifyResult::Failed {
                    retry_command: stage_retry_command(&policy, &profile.repository, &stage),
                    log_path: Some(log_path.display().to_string()),
                    stage_scope: stage_scope_globs(&policy, &stage),
                    stage,
                    tail: ev.tail,
                    flaky_retries: 0,
                });
            }
            Err(err) if watch.is_cancelled() => {
                if !matches!(err, AdapterError::Cancelled { .. }) {
                    tracing::debug!(
                        entry_id = entry.id,
                        phase = "quick",
                        error = %err,
                        "order-up land queue: verifier errored during cancellation"
                    );
                }
                return Ok(LandVerifyResult::Cancelled);
            }
            Err(err) => return Err(map_verifier_run_error(err, &log_path).into()),
        }
    } else if !quick_scope.skipped_phases.is_empty() {
        let entries = crate::scope::build_phase_telemetry_requests(
            &telemetry_ctx,
            Some(&quick_scope),
            &[],
            None,
            0,
            true,
            None,
        );
        let _ = deps.db.record_phase_telemetry(entries).await;
    }

    if watch.is_cancelled() {
        return Ok(LandVerifyResult::Cancelled);
    }

    let verif_req = VerifierRequest {
        head: head.to_owned(),
        phase: VerifierPhase::Verification,
        target_id: Some(entry.target_id.to_owned()),
        expected_stages: verif_keys.clone(),
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: None,
        payload,
    };
    let verif_started = Instant::now();
    let verif_res = if crate::sandbox::should_run_dag_waves(&deps.config, &verif_stages) {
        match crate::sandbox::run_dag_waves(crate::sandbox::DagWavesParams {
            verifier: Arc::clone(&deps.verifier),
            config: &deps.config,
            github: stage_status_github,
            policy: &policy,
            stages: &verif_stages,
            base_request: &verif_req,
            log_path: &log_path,
            cancel: watch.clone(),
            artifact_ttl_secs: crate::sandbox::DEFAULT_ARTIFACT_URL_TTL_SECS,
        })
        .await
        {
            Ok(crate::sandbox::DagWavesOutcome::Passed {
                merged_evidence, ..
            }) => Ok(VerificationOutcome::Passed(Some(merged_evidence))),
            Ok(crate::sandbox::DagWavesOutcome::StageFailed { evidence, .. }) => {
                Ok(VerificationOutcome::StageFailed(evidence))
            }
            Err(err) => Err(AdapterError::unavailable(format!("{err:#}"))),
        }
    } else {
        run_verifier_phase(
            deps.verifier.as_ref(),
            &verif_req,
            &log_path,
            deps.config.verifier_limits(&verif_stages),
            &watch,
        )
        .await
    };
    match verif_res {
        Ok(VerificationOutcome::Passed(maybe_ev)) => {
            if watch.is_cancelled() {
                Ok(LandVerifyResult::Cancelled)
            } else {
                let elapsed_ms = verif_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                let entries = crate::scope::build_phase_telemetry_requests(
                    &telemetry_ctx,
                    Some(&verif_scope),
                    &verif_keys,
                    maybe_ev.as_ref(),
                    elapsed_ms,
                    true,
                    None,
                );
                let _ = deps.db.record_phase_telemetry(entries).await;
                Ok(LandVerifyResult::Passed {
                    policy_hash: policy.hash,
                    quick_stages: quick_keys,
                    verif_stages: verif_keys,
                    tree_sha,
                    changed_paths,
                    scope_json,
                })
            }
        }
        Ok(VerificationOutcome::StageFailed(ev)) => {
            if watch.is_cancelled() {
                return Ok(LandVerifyResult::Cancelled);
            }
            let elapsed_ms = verif_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            let stage = ev
                .failed_stage
                .clone()
                .unwrap_or_else(|| "verification".to_owned());
            let entries = crate::scope::build_phase_telemetry_requests(
                &telemetry_ctx,
                Some(&verif_scope),
                &verif_keys,
                Some(&ev),
                elapsed_ms,
                false,
                Some(&stage),
            );
            let _ = deps.db.record_phase_telemetry(entries).await;
            Ok(LandVerifyResult::Failed {
                retry_command: stage_retry_command(&policy, &profile.repository, &stage),
                log_path: Some(log_path.display().to_string()),
                stage_scope: stage_scope_globs(&policy, &stage),
                stage,
                tail: ev.tail,
                flaky_retries: 0,
            })
        }
        Err(err) if watch.is_cancelled() => {
            if !matches!(err, AdapterError::Cancelled { .. }) {
                tracing::debug!(
                    entry_id = entry.id,
                    phase = "verification",
                    error = %err,
                    "order-up land queue: verifier errored during cancellation"
                );
            }
            Ok(LandVerifyResult::Cancelled)
        }
        Err(err) => Err(map_verifier_run_error(err, &log_path).into()),
    }
}

/// Failed stage's path scope (`paths` + `always_on`); `None` when unscoped or unknown.
fn stage_scope_globs(policy: &crate::stages::StagePlan, stage: &str) -> Option<Vec<String>> {
    let def = policy.stages.get(stage)?;
    let list = |key: &str| -> Vec<String> {
        def.get(key)
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut globs = list("paths");
    if globs.is_empty() {
        return None;
    }
    globs.extend(list("always_on"));
    Some(globs)
}

/// Dequeue with a default card derived from the entry and `kind`.
/// Exact local reproduction of a manifest stage: its argv under `lab-gate`.
fn stage_retry_command(
    policy: &crate::stages::StagePlan,
    repository: &str,
    stage: &str,
) -> Option<String> {
    if stage == order_up_adapters::verifier::DEAD_DEPENDENCY_ITEMS_STAGE_NAME {
        return Some("order-up-pr dead-deps --mode fail".to_owned());
    }
    let def = policy.stages.get(stage)?;
    let cwd = def.get("cwd").and_then(|v| v.as_str());
    let env: Vec<(String, String)> = def
        .get("env")
        .and_then(|v| v.as_object())
        .map(|o| {
            o.iter()
                .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    let argv: Vec<String> = def
        .get("argv")?
        .as_array()?
        .iter()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    retry_command_for_stage(repository, &argv, cwd, &env)
}

/// Whether a queued entry must land strictly alone as a FIFO barrier (never combined
/// into a batch or speculative train):
/// - resumed stack children (`stack_base`) and explicit stack dependents (`depends_on_pr`),
/// - linked `skill-consolidate` runs, and
/// - any linked entry whose run record cannot be resolved (`Ok(None)` or DB `Err`),
///   failing closed rather than treating an unresolved linked run as ordinary.
async fn entry_must_land_alone(deps: &LandQueueDeps, entry: &LandQueueEntry) -> bool {
    if entry.stack_base.is_some() || entry.depends_on_pr.is_some() {
        return true;
    }
    let Some(run_id) = entry.run_id.as_deref().filter(|s| !s.is_empty()) else {
        return false;
    };
    match deps.db.read_handle().run_by_id(run_id).await {
        Ok(Some(run)) => {
            run_task_kind(run.task_spec.as_deref()).as_deref() == Some(SKILL_CONSOLIDATE_TASK)
        }
        Ok(None) => {
            tracing::warn!(
                entry_id = entry.id,
                run_id,
                "order-up land queue: linked run missing during planning; isolating entry"
            );
            true
        }
        Err(err) => {
            tracing::warn!(
                entry_id = entry.id,
                run_id,
                error = %err,
                "order-up land queue: linked run lookup failed during planning; isolating entry"
            );
            true
        }
    }
}

/// Select the FIFO prefix of `entries` eligible for batch/train planning.
///
/// Any `Queued` entry flagged by `must_land_alone` acts as a strict FIFO barrier:
/// - if it is the first `Queued` entry, it is planned alone (preserving any leading
///   non-`Queued` entries so in-flight state remains visible to the planner);
/// - if it appears after an ordinary `Queued` entry, planning stops immediately before
///   it so later entries never jump ahead of stacked children, `skill-consolidate` runs,
///   or unresolved linked entries.
fn select_plannable_entries(
    entries: Vec<LandQueueEntry>,
    mut must_land_alone: impl FnMut(&LandQueueEntry) -> bool,
) -> Vec<LandQueueEntry> {
    let mut out = Vec::with_capacity(entries.len());
    let mut seen_queued = false;
    for entry in entries {
        if entry.state == LandQueueState::Queued {
            if must_land_alone(&entry) {
                if !seen_queued {
                    out.push(entry);
                }
                break;
            }
            seen_queued = true;
        }
        out.push(entry);
    }
    out
}

async fn filter_plannable_entries(
    deps: &LandQueueDeps,
    entries: Vec<LandQueueEntry>,
) -> Vec<LandQueueEntry> {
    let mut isolated_ids = BTreeSet::new();
    for entry in &entries {
        if entry.state == LandQueueState::Queued && entry_must_land_alone(deps, entry).await {
            isolated_ids.insert(entry.id);
            break;
        }
    }
    select_plannable_entries(entries, |entry| isolated_ids.contains(&entry.id))
}

/// Rebase upstream for `entry`: the parent head it was stacked on when it is a resumed
/// stack child that has not yet been rebased and pushed onto the default branch (so the
/// parent's already-merged commits are not replayed), otherwise the merge-base with the
/// latest default branch.
async fn stack_aware_old_base(
    deps: &LandQueueDeps,
    dir: &Path,
    latest_base: &str,
    pr_head: &str,
    entry: &LandQueueEntry,
) -> Result<String> {
    // Once the controller has already rebased and pushed this entry (`rebased_head == pr_head`),
    // the parent's commits have already been stripped; subsequent retries (e.g. after a transient
    // verifier error) must use the normal merge-base against `latest_base` rather than the
    // pre-rebase parent head (which is no longer an ancestor after a squash-merged parent).
    if entry.rebased_head.as_deref() != Some(pr_head) {
        if let Some(bases) = entry.stack_base.as_deref() {
            for candidate in bases.split_whitespace() {
                if let Ok(mb) = deps.git.merge_base(dir, candidate, pr_head).await {
                    if mb == candidate {
                        return Ok(mb);
                    }
                }
            }
            anyhow::bail!(
                "REBASE_CONFLICT: no recorded parent head is an ancestor of `{}`; restack the PR directly on its parent's head and re-queue",
                entry.branch
            );
        }
    }
    Ok(deps.git.merge_base(dir, latest_base, pr_head).await?)
}

/// Evaluate every `blocked` stack child against its parent (pure decision in
/// `order_up_core::land_queue::decide_blocked_child`). Returns true if any row changed.
async fn reconcile_blocked_children(
    deps: &LandQueueDeps,
    registry: &ProjectRegistry,
    active: &[&LandQueueEntry],
    report: &mut LandQueueTickReport,
) -> bool {
    let mut changed = false;
    for &child in active.iter().filter(|e| e.state == LandQueueState::Blocked) {
        let Some(profile) = registry.targets.get(&child.target_id) else {
            continue;
        };
        let Some(parent_pr) = child.depends_on_pr else {
            dequeue_entry(
                deps,
                child,
                FailureKind::Other,
                "Blocked entry has no parent PR recorded.".to_owned(),
                Vec::new(),
                false,
            )
            .await;
            report.dequeued += 1;
            changed = true;
            continue;
        };
        let parent_entry = deps
            .db
            .latest_land_entry_for_pr(&child.repository, parent_pr)
            .await
            .ok()
            .flatten();
        let parent_queue = parent_entry.as_ref().map(|e| e.state);
        let mut parent_head = None;
        let mut parent_base: Option<String> = parent_entry
            .as_ref()
            .filter(|e| e.state == LandQueueState::Merged)
            .map(|e| e.base_branch.clone());
        // Only consult GitHub when the queue cannot already answer (queue-owned parents
        // are settled by their own tick).
        let parent_gh =
            if parent_queue.is_some_and(|s| s.is_active() || s == LandQueueState::Merged) {
                ParentPrState::Open
            } else {
                match deps
                    .github
                    .inspect_pr_for_landing(&child.repository, parent_pr)
                    .await
                {
                    Ok(info) => {
                        parent_head = Some(info.head_ref_oid);
                        parent_base = Some(info.base_ref_name);
                        match info.state {
                            PullRequestState::Open => ParentPrState::Open,
                            PullRequestState::Merged => ParentPrState::Merged,
                            PullRequestState::Closed => ParentPrState::Closed,
                        }
                    }
                    Err(_) => ParentPrState::Unknown,
                }
            };
        let merged_into_target = parent_base.as_deref().is_none_or(|b| b == profile.branch);
        match decide_blocked_child(parent_pr, parent_queue, parent_gh, merged_into_target) {
            StackDecision::Wait { reason } => {
                if child.reason != reason {
                    let _ = deps
                        .db
                        .update_land_queue_state(UpdateLandQueueStateRequest {
                            id: child.id,
                            state: LandQueueState::Blocked,
                            rebased_head: None,
                            patch_id: None,
                            reason: Some(reason),
                            failing_checks: None,
                            batch_id: None,
                            failure_card: None,
                        })
                        .await;
                    changed = true;
                }
            }
            StackDecision::Dequeue { reason } => {
                dequeue_entry(deps, child, FailureKind::Other, reason, Vec::new(), true).await;
                report.dequeued += 1;
                changed = true;
            }
            StackDecision::Resume => {
                match resume_stack_child(deps, profile, child, parent_entry.as_ref(), parent_head)
                    .await
                {
                    Ok(true) => {
                        report.advanced += 1;
                        changed = true;
                    }
                    Ok(false) => {}
                    Err(err) => {
                        tracing::warn!(
                            entry_id = child.id,
                            pr = child.pr_number,
                            error = %err,
                            "order-up land queue: stack child resume failed; will retry"
                        );
                    }
                }
            }
        }
    }
    changed
}

/// Retarget a stack child to the default branch (if GitHub did not already) and return
/// it to `queued`. `Ok(false)` means the child settled some other way.
async fn resume_stack_child(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    child: &LandQueueEntry,
    parent_entry: Option<&LandQueueEntry>,
    parent_gh_head: Option<String>,
) -> Result<bool> {
    let info = deps
        .github
        .inspect_pr_for_landing(&child.repository, child.pr_number)
        .await?;
    match info.state {
        PullRequestState::Merged => {
            deps.db
                .update_land_queue_state(UpdateLandQueueStateRequest {
                    id: child.id,
                    state: LandQueueState::Merged,
                    rebased_head: Some(info.head_ref_oid),
                    patch_id: None,
                    reason: Some("Already merged on GitHub.".to_owned()),
                    failing_checks: None,
                    batch_id: None,
                    failure_card: None,
                })
                .await?;
            clear_entry_transient_state(&deps.db, child.id).await;
            return Ok(true);
        }
        PullRequestState::Closed => {
            dequeue_entry(
                deps,
                child,
                FailureKind::Other,
                "PR was closed.".to_owned(),
                Vec::new(),
                false,
            )
            .await;
            return Ok(true);
        }
        PullRequestState::Open => {}
    }
    if info.head_ref_oid != child.queued_head {
        dequeue_entry(
            deps,
            child,
            FailureKind::PushedAfterQueue,
            format!(
                "Branch received new commits after queueing (queued {}, current {}); re-queue when ready.",
                &child.queued_head[..child.queued_head.len().min(8)],
                &info.head_ref_oid[..info.head_ref_oid.len().min(8)]
            ),
            Vec::new(),
            true,
        )
        .await;
        return Ok(true);
    }
    if info.review_decision.is_invalid() {
        return Ok(false);
    }
    if info.base_ref_name != profile.branch {
        deps.github
            .update_pr_base(&child.repository, child.pr_number, &profile.branch)
            .await?;
    }
    let mut candidates: Vec<String> = Vec::new();
    // Every head the parent PR was ever queued with: the child may be stacked on an
    // earlier head if the parent was dequeued, force-pushed and re-queued.
    let history = deps
        .db
        .read_handle()
        .list_land_queue(
            Some(&child.repository),
            Some(child.depends_on_pr.unwrap_or_default()),
            None,
            false,
            50,
        )
        .await
        .unwrap_or_default();
    for p in history.iter().chain(parent_entry) {
        candidates.extend(p.rebased_head.clone());
        candidates.push(p.queued_head.clone());
    }
    let mut seen = std::collections::HashSet::new();
    candidates.retain(|c| seen.insert(c.clone()));
    candidates.extend(parent_gh_head);
    candidates.retain(|c| !c.is_empty());
    let stack_base = (!candidates.is_empty()).then(|| candidates.join(" "));
    let parent_pr = child.depends_on_pr.unwrap_or_default();
    Ok(deps
        .db
        .resume_blocked_land_entry(
            child.id,
            profile.branch.clone(),
            child.queued_head.clone(),
            stack_base,
            format!(
                "Parent PR #{parent_pr} merged; retargeted to `{}` and queued.",
                profile.branch
            ),
        )
        .await?)
}

async fn dequeue_entry(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    kind: FailureKind,
    reason: String,
    failing_checks: Vec<String>,
    post_comment: bool,
) {
    let mut card = FailureCard::new(kind, reason.clone(), requeue_command_for(entry));
    card.head = Some(
        entry
            .rebased_head
            .clone()
            .unwrap_or_else(|| entry.queued_head.clone()),
    );
    if kind == FailureKind::ChecksFailed && !failing_checks.is_empty() {
        card.notes = Some(format!("failing checks: {}", failing_checks.join(", ")));
    }
    dequeue_entry_with_card(deps, entry, reason, failing_checks, post_comment, card).await;
}

fn requeue_command_for(entry: &LandQueueEntry) -> String {
    format!(
        "order-up-pr queue add {} --repo {}",
        entry.pr_number, entry.repository
    )
}

/// Verifier stage failure details used to build a `verification_failed` card.
struct VerifyFailureDetail<'a> {
    stage: &'a str,
    tail: &'a str,
    failed_tests: Vec<String>,
    base: Option<String>,
    head: Option<String>,
    log_path: Option<String>,
    retry_command: Option<String>,
}

fn verification_failure_card(
    entry: &LandQueueEntry,
    summary: String,
    d: VerifyFailureDetail<'_>,
) -> FailureCard {
    let mut card = FailureCard::new(
        FailureKind::VerificationFailed,
        summary,
        requeue_command_for(entry),
    );
    card.stage = Some(d.stage.to_owned());
    card.tail = d.tail.to_owned();
    card.failed_tests = d.failed_tests;
    card.base = d.base;
    card.head = d.head;
    card.log_path = d.log_path;
    card.retry_command = d.retry_command;
    card
}

#[tracing::instrument(skip_all, name = "land.dequeue", fields(entry_id = entry.id, pr = entry.pr_number))]
async fn dequeue_entry_with_card(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    reason: String,
    failing_checks: Vec<String>,
    post_comment: bool,
    card: FailureCard,
) {
    let card = card.enforce_bound();
    let updated = deps
        .db
        .update_land_queue_state(UpdateLandQueueStateRequest {
            id: entry.id,
            state: LandQueueState::Dequeued,
            rebased_head: None,
            patch_id: None,
            reason: Some(reason.clone()),
            failing_checks: Some(failing_checks.clone()),
            batch_id: Some(None),
            failure_card: Some(card.clone()),
        })
        .await
        .unwrap_or(false);
    if updated {
        clear_entry_transient_state(&deps.db, entry.id).await;
        let _ = deps
            .db
            .invalidate_speculative_lanes_for_entry(entry.id, format!("Dequeued: {reason}"))
            .await;
    }
    if updated && post_comment {
        let mut msg = format!(
            "order up removed PR #{} from the land queue.\n\n- **Reason:** {reason}",
            entry.pr_number
        );
        if !failing_checks.is_empty() {
            msg.push_str(&format!(
                "\n- **Failing checks:** {}",
                failing_checks.join(", ")
            ));
        }
        for line in card.render_lines() {
            msg.push_str(&format!("\n- {line}"));
        }
        if !card.tail.is_empty() {
            msg.push_str(&format!(
                "\n\n<details><summary>Log tail</summary>\n\n````\n{}\n````\n</details>",
                card.tail.replace("````", "'''")
            ));
        }
        msg.push_str("\n\nFix the cause, push, and re-queue with `order-up-pr queue add`.");
        let _ = deps
            .github
            .comment_pr(&entry.repository, entry.pr_number, &msg)
            .await;
    }
}

const MAX_CONFLICT_FILES: usize = 32;
const MAX_BASE_MOVED_COMMITS: usize = 15;
const MAX_CONFLICT_DIFF_EXCERPT_BYTES: usize = 6144;
const MAX_BASE_CONFLICT_DIFF_BYTES: usize = 4096;
const MAX_PRIOR_FINDINGS: usize = 12;
const MAX_PRIOR_ASSUMPTIONS: usize = 10;

/// Structured, bounded context persisted on a `rounds(kind='land_conflict')` row when
/// The Pass detects a direct rebase conflict against the base branch for a
/// controller-owned PR and schedules a bounded, strike-free conflict-resolution attempt.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct LandConflictContext {
    pub pr_number: u64,
    pub pr_url: String,
    pub branch: String,
    pub base_branch: String,
    pub from_head: String,
    pub from_base: String,
    pub target_base: String,
    pub queued_by: String,
    pub recovery_index: u32,
    pub max_recoveries: u32,
    #[serde(default)]
    pub conflicting_files: Vec<String>,
    #[serde(default)]
    pub changed_paths: Vec<String>,
    #[serde(default)]
    pub base_moved_commits: Vec<String>,
    #[serde(default)]
    pub conflict_diff: String,
    #[serde(default)]
    pub base_conflicting_diff: String,
    #[serde(default)]
    pub prior_findings: Vec<String>,
    #[serde(default)]
    pub prior_assumptions: Vec<String>,
}

fn clamp_utf8(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes {
        return raw.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n... (truncated)", &raw[..end])
}

/// Extract deduplicated prior review findings and reviewed/disclosed assumptions from
/// recent `review` and `review_revision` round JSON payloads for a run.
pub(crate) fn extract_prior_review_context(
    round_details: &[(String, String)],
) -> (Vec<String>, Vec<String>) {
    let mut findings = Vec::new();
    let mut seen_findings = BTreeSet::new();
    let mut assumptions = Vec::new();
    let mut seen_assumptions = BTreeSet::new();

    let mut push_finding = |severity: &str, file: &str, line: u64, summary: &str| {
        if findings.len() >= MAX_PRIOR_FINDINGS {
            return;
        }
        let summary = summary.split_whitespace().collect::<Vec<_>>().join(" ");
        if summary.is_empty() {
            return;
        }
        let formatted = if file.is_empty() {
            format!("[{severity}] {summary}")
        } else if line > 0 {
            format!("[{severity}] {file}:{line} — {summary}")
        } else {
            format!("[{severity}] {file} — {summary}")
        };
        let scrubbed = scrub_secrets(&clamp_utf8(&formatted, 320));
        if seen_findings.insert(scrubbed.clone()) {
            findings.push(scrubbed);
        }
    };

    let mut push_assumptions = |val: &serde_json::Value, source_label: &str| {
        for item in parse_assumptions(val) {
            if assumptions.len() >= MAX_PRIOR_ASSUMPTIONS {
                return;
            }
            let decision = item
                .decision
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            if decision.is_empty() {
                continue;
            }
            let formatted = if item.line > 0 {
                format!(
                    "[{source_label}] {}:{} — {}",
                    item.file, item.line, decision
                )
            } else {
                format!("[{source_label}] {} — {}", item.file, decision)
            };
            let scrubbed = scrub_secrets(&clamp_utf8(&formatted, 320));
            if seen_assumptions.insert(scrubbed.clone()) {
                assumptions.push(scrubbed);
            }
        }
    };

    for (kind, raw) in round_details {
        let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) else {
            continue;
        };
        if kind == "review_revision" {
            if let Some(arr) = val.get("findings").and_then(serde_json::Value::as_array) {
                for f in arr {
                    let severity = f
                        .get("severity")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("finding");
                    let file = f
                        .get("file")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("");
                    let line = f
                        .get("line")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0);
                    let summary = f
                        .get("summary")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("");
                    push_finding(severity, file, line, summary);
                }
            }
            continue;
        }
        if kind == "review" {
            if let Some(verdict) = val.get("verdict") {
                if let Some(arr) = verdict
                    .get("findings")
                    .and_then(serde_json::Value::as_array)
                {
                    for f in arr {
                        let severity = f
                            .get("severity")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("finding");
                        let file = f
                            .get("file")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("");
                        let line = f
                            .get("line")
                            .and_then(serde_json::Value::as_u64)
                            .unwrap_or(0);
                        let summary = f
                            .get("summary")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("");
                        push_finding(severity, file, line, summary);
                    }
                }
                if let Some(a) = verdict.get("assumptions") {
                    push_assumptions(a, "reviewer");
                }
            }
            if let Some(a) = val.get("coder").and_then(|c| c.get("assumptions")) {
                push_assumptions(a, "coder");
            }
        }
    }

    (findings, assumptions)
}

#[allow(clippy::too_many_arguments)]
async fn handle_direct_rebase_conflict(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    work_dir: &Path,
    old_base: &str,
    latest_base: &str,
    pr_head: &str,
    detail: &str,
    conflicting_files: Vec<String>,
    conflict_diff: String,
    in_batch: bool,
) {
    let prefix = if in_batch {
        "REBASE_CONFLICT in batch"
    } else {
        "REBASE_CONFLICT"
    };

    let queued_recovery = try_queue_land_conflict_recovery(
        deps,
        profile,
        entry,
        work_dir,
        old_base,
        latest_base,
        pr_head,
        conflicting_files,
        conflict_diff,
    )
    .await;

    let reason = match queued_recovery {
        Some((run_id, idx, max_rec, files_summary)) => format!(
            "{prefix}: automatic conflict recovery ({idx}/{max_rec}) queued for run `{}` ({files_summary}). Original detail: {detail}",
            &run_id[..run_id.len().min(8)],
        ),
        None => format!("{prefix}: {detail}"),
    };

    dequeue_entry(deps, entry, FailureKind::Conflict, reason, Vec::new(), true).await;
}

#[allow(clippy::too_many_arguments)]
async fn try_queue_land_conflict_recovery(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    work_dir: &Path,
    old_base: &str,
    latest_base: &str,
    pr_head: &str,
    mut conflicting_files: Vec<String>,
    conflict_diff: String,
) -> Option<(String, i64, u32, String)> {
    let max_recoveries = deps
        .config
        .land_conflict_recoveries
        .min(MAX_CONFLICT_RECOVERIES);
    if max_recoveries == 0 || entry.depends_on_pr.is_some() {
        return None;
    }
    if deps.config.runtime == RuntimeMode::Remote && !deps.config.github_write_enabled {
        return None;
    }
    let run_id = entry.run_id.as_deref()?;
    let run = deps
        .db
        .read_handle()
        .run_by_id(run_id)
        .await
        .ok()
        .flatten()?;
    if run.stage != "pr_open"
        || run.is_cancelled()
        || !run.stage_id.is_empty()
        || run.feedback_parent.is_some()
        || run.target_id != entry.target_id
        || run.pr_url.as_deref() != Some(entry.pr_url.as_str())
    {
        return None;
    }
    let profile_hash = profile.digest();
    if run.profile_hash != profile_hash {
        return None;
    }
    let task_kind = run_task_kind(run.task_spec.as_deref());
    // `pr-revise` runs only ever fast-forward an existing PR; automatic conflict
    // recovery would force-push over commits they did not author.
    if matches!(
        task_kind.as_deref(),
        Some(BOOTSTRAP_VERIFICATION_TASK)
            | Some(order_up_core::lessons::LINT_GRADUATION_TASK)
            | Some(order_up_core::lessons::TEST_WEEDING_TASK)
            | Some(order_up_core::lessons::POST_STAGING_REVERT_TASK)
            | Some(order_up_core::lessons::PR_REVISE_TASK)
            | Some(order_up_core::workflow_proposals::WORKFLOW_PROPOSAL_TASK)
    ) {
        return None;
    }

    // Fail-closed: inspect every changed and conflicting path and refuse automatic
    // conflict resolution if any protected policy/build/agent file is involved.
    let changed_paths = match deps.git.diff_name_only(work_dir, old_base, pr_head).await {
        Ok(paths) if !paths.is_empty() => paths,
        _ => return None,
    };
    conflicting_files.truncate(MAX_CONFLICT_FILES);
    let mut all_paths = changed_paths.clone();
    for f in &conflicting_files {
        if !all_paths.contains(f) {
            all_paths.push(f.clone());
        }
    }
    let protected = crate::integrity::protected_paths_for_task(&all_paths, task_kind.as_deref());
    if !protected.is_empty() {
        tracing::info!(
            run_id = %run.id,
            pr = entry.pr_number,
            protected = ?protected,
            "order-up land queue: skipping automatic conflict recovery for protected paths"
        );
        return None;
    }

    let prior_conflicts = deps.db.count_land_conflicts(&run.id).await.ok()?;
    if prior_conflicts >= max_recoveries as i64 {
        return None;
    }
    let next_index = (prior_conflicts + 1) as u32;

    let base_moved_commits: Vec<String> = deps
        .git
        .log_oneline_range(work_dir, old_base, latest_base, MAX_BASE_MOVED_COMMITS)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|s| scrub_secrets(&clamp_utf8(&s, 200)))
        .collect();
    let base_conflicting_diff = if !conflicting_files.is_empty() {
        deps.git
            .diff_excerpt_for_paths(
                work_dir,
                old_base,
                latest_base,
                &conflicting_files,
                MAX_BASE_CONFLICT_DIFF_BYTES,
            )
            .await
            .map(|d| scrub_secrets(&d))
            .unwrap_or_default()
    } else {
        String::new()
    };
    let scrubbed_conflict_diff =
        scrub_secrets(&clamp_utf8(&conflict_diff, MAX_CONFLICT_DIFF_EXCERPT_BYTES));

    let prior_rounds = deps
        .db
        .prior_review_details_for_run(&run.id, 8)
        .await
        .unwrap_or_default();
    let (prior_findings, prior_assumptions) = extract_prior_review_context(&prior_rounds);

    let files_summary = if conflicting_files.is_empty() {
        "conflicting files unavailable".to_owned()
    } else {
        let shown: Vec<&str> = conflicting_files
            .iter()
            .take(5)
            .map(String::as_str)
            .collect();
        if conflicting_files.len() > 5 {
            format!(
                "conflicting files: {} (+{} more)",
                shown.join(", "),
                conflicting_files.len() - 5
            )
        } else {
            format!("conflicting files: {}", shown.join(", "))
        }
    };

    let ctx = LandConflictContext {
        pr_number: entry.pr_number,
        pr_url: entry.pr_url.clone(),
        branch: entry.branch.clone(),
        base_branch: entry.base_branch.clone(),
        from_head: pr_head.to_owned(),
        from_base: old_base.to_owned(),
        target_base: latest_base.to_owned(),
        queued_by: entry.queued_by.clone(),
        recovery_index: next_index,
        max_recoveries,
        conflicting_files: conflicting_files.clone(),
        changed_paths,
        base_moved_commits,
        conflict_diff: scrubbed_conflict_diff,
        base_conflicting_diff,
        prior_findings,
        prior_assumptions,
    };
    let detail_json = serde_json::to_string(&ctx).ok()?;

    let summary = format!(
        "The Pass hit a rebase conflict on PR #{} against `{}` (`{}`); queued bounded conflict recovery ({next_index}/{max_recoveries}, {files_summary}).",
        entry.pr_number,
        entry.base_branch,
        &latest_base[..latest_base.len().min(8)],
    );
    let outbox_notice = format!(
        "PR #{} (`{}`) hit a textual rebase conflict against `{}` (`{}`) in The Pass ({files_summary}). Queued strike-free automatic conflict recovery ({next_index}/{max_recoveries}) with prior review findings and assumptions attached; full verification and a fresh independent review will run before re-queueing.",
        entry.pr_number,
        &pr_head[..pr_head.len().min(8)],
        entry.base_branch,
        &latest_base[..latest_base.len().min(8)],
    );

    match deps
        .db
        .queue_land_conflict_recovery(QueueLandConflictRecoveryRequest {
            run_id: run.id.clone(),
            pr_url: entry.pr_url.clone(),
            target_id: entry.target_id.clone(),
            profile_hash,
            from_head: pr_head.to_owned(),
            max_attempts: deps.config.limits.max_attempts as i64,
            max_recoveries: max_recoveries as i64,
            detail_json,
            summary,
            outbox_notice,
            ceiling: deps.attempt_ceiling,
        })
        .await
    {
        Ok(QueueLandConflictOutcome::Queued { recovery_index, .. }) => {
            tracing::info!(
                run_id = %run.id,
                pr = entry.pr_number,
                recovery_index,
                max_recoveries,
                "order-up land queue: queued bounded conflict recovery for controller-owned PR"
            );
            Some((run.id, recovery_index, max_recoveries, files_summary))
        }
        Ok(QueueLandConflictOutcome::Skipped(why)) => {
            tracing::debug!(
                run_id = %run.id,
                pr = entry.pr_number,
                why,
                "order-up land queue: skipped automatic conflict recovery"
            );
            None
        }
        Err(err) => {
            tracing::warn!(
                run_id = %run.id,
                pr = entry.pr_number,
                %err,
                "order-up land queue: failed to queue automatic conflict recovery; falling back to plain dequeue"
            );
            None
        }
    }
}

async fn reset_non_settled_entries(deps: &LandQueueDeps, entry_ids: &[i64], reason: &str) {
    let resettable: std::collections::BTreeSet<i64> = deps
        .db
        .active_land_queue()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|e| {
            matches!(
                e.state,
                LandQueueState::Queued | LandQueueState::Rebasing | LandQueueState::Verifying
            )
        })
        .map(|e| e.id)
        .collect();
    for &entry_id in entry_ids {
        if !resettable.contains(&entry_id) {
            continue;
        }
        if deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: entry_id,
                state: LandQueueState::Queued,
                rebased_head: None,
                patch_id: None,
                reason: Some(reason.to_owned()),
                failing_checks: None,
                batch_id: Some(None),
                failure_card: None,
            })
            .await
            .unwrap_or(false)
        {
            clear_batch_waiting_receipt(deps, entry_id).await;
        }
    }
}

/// Failure card metadata returned directly from a failing speculative lane task.
#[derive(Default)]
struct LaneFailureExtra {
    log_path: Option<String>,
    retry_command: Option<String>,
    flaky_retries: u32,
}

/// Verified metadata captured from a passing speculative lane task.
struct SpeculativePassMeta {
    policy_hash: String,
    tree_sha: String,
    changed_paths: Vec<String>,
    passed_stages: Vec<String>,
    scope_json: String,
}

struct PreparedSpeculativeLane {
    lane_id: i64,
    lane_index: usize,
    entry: LandQueueEntry,
    spec_head: String,
    spec_tree: String,
    work_dir: PathBuf,
    _guard: WorkDirGuard,
}

/// Opt-in speculative parallel landing lanes (`land_speculative_lanes` >= 2, designed
/// for Kubernetes or high-capacity multi-node hosts).
///
/// Builds cumulative stacks (`base + PR_0`, `base + PR_0 + PR_1`, ..., `base + PR_0..PR_{N-1}`),
/// fans out isolated concurrent `verify_land_commit` runs via `JoinSet`, immediately cancels
/// downstream lanes if an upstream lane fails, persists cryptographic `(speculative_tree,
/// policy_hash)` receipts, and promotes the contiguous passing prefix in strict order.
async fn process_speculative_train(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    candidates: &[LandQueueEntry],
    cancel: CancellationToken,
) -> Result<LandQueueTickReport> {
    let mut report = LandQueueTickReport::default();
    let train_id = Uuid::new_v4().hyphenated().to_string();
    let remote_url = deps
        .config
        .repositories
        .get(&candidates[0].target_id)
        .cloned()
        .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));

    let stage_dir = deps
        .config
        .state
        .join("land")
        .join(&candidates[0].target_id)
        .join(format!("train-{}-stage", &train_id[..8]));
    if stage_dir.exists() {
        let _ = std::fs::remove_dir_all(&stage_dir);
    }
    let _stage_guard = WorkDirGuard(stage_dir.clone());
    deps.git
        .prepare_checkout(
            &deps.config.state,
            &candidates[0].target_id,
            &profile.repository,
            &profile.branch,
            &remote_url,
            &stage_dir,
        )
        .await?;
    let latest_base = deps.git.rev_parse(&stage_dir, "HEAD").await?;
    let fallback = deps.config.resolve_target_manifest(profile);
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let base_policy = plan_from_repo_with_fallback(
        deps.runner.as_ref(),
        &stage_dir,
        &latest_base,
        deps.config.types_dir.as_deref(),
        fallback_ref,
    )
    .await?;

    // Build cumulative speculative stacks without mutating `land_queue.rebased_head`.
    let mut stacked: Vec<(LandQueueEntry, String, String, String)> = Vec::new();
    let mut stack_tip = latest_base.clone();

    for entry in candidates {
        if cancel.is_cancelled() {
            break;
        }
        let info = deps
            .github
            .inspect_pr_for_landing(&entry.repository, entry.pr_number)
            .await?;
        if info.state == PullRequestState::Merged {
            deps.db
                .update_land_queue_state(UpdateLandQueueStateRequest {
                    id: entry.id,
                    state: LandQueueState::Merged,
                    rebased_head: Some(info.head_ref_oid),
                    patch_id: None,
                    reason: Some("Already merged on GitHub.".to_owned()),
                    failing_checks: None,
                    batch_id: Some(None),
                    failure_card: None,
                })
                .await?;
            clear_entry_transient_state(&deps.db, entry.id).await;
            report.merged += 1;
            continue;
        }
        if info.review_decision.is_invalid() {
            break;
        }
        let expected_head = entry.rebased_head.as_deref().unwrap_or(&entry.queued_head);
        if info.state != PullRequestState::Open
            || info.is_draft
            || info.head_ref_oid != expected_head
        {
            dequeue_entry(
                deps,
                entry,
                if info.head_ref_oid != expected_head {
                    FailureKind::PushedAfterQueue
                } else {
                    FailureKind::Other
                },
                "PR state or head changed after queueing; removed from speculative train."
                    .to_owned(),
                Vec::new(),
                info.state == PullRequestState::Open,
            )
            .await;
            report.dequeued += 1;
            continue;
        }

        let pr_head = deps
            .git
            .fetch_branch(&stage_dir, &remote_url, &entry.branch)
            .await?;
        if pr_head != expected_head {
            dequeue_entry(
                deps,
                entry,
                FailureKind::PushedAfterQueue,
                "Remote PR branch moved while preparing speculative train; re-queue when ready."
                    .to_owned(),
                Vec::new(),
                true,
            )
            .await;
            report.dequeued += 1;
            continue;
        }
        let old_base =
            stack_aware_old_base(deps, &stage_dir, &latest_base, &pr_head, entry).await?;
        let patch_id = deps.git.patch_id(&stage_dir, &old_base, &pr_head).await?;

        match deps
            .git
            .rebase_onto(
                &stage_dir,
                RebaseRequest {
                    onto: &stack_tip,
                    upstream_base: &old_base,
                    head: &pr_head,
                    sign: deps.enforce_signing,
                    signing_key: deps.config.signing_key.as_deref(),
                    signoff: profile.signoff,
                },
            )
            .await?
        {
            RebaseOutcome::Clean { new_head } => {
                let spec_tree = deps
                    .git
                    .rev_parse(&stage_dir, &format!("{new_head}^{{tree}}"))
                    .await?;
                stack_tip = new_head.clone();
                stacked.push((entry.clone(), new_head, spec_tree, patch_id));
            }
            RebaseOutcome::Conflict {
                detail,
                conflicting_files,
                conflict_diff,
            } => {
                if stacked.is_empty() {
                    // Direct conflict against real `origin/<base>`: try bounded conflict recovery + dequeue cleanly.
                    handle_direct_rebase_conflict(
                        deps,
                        profile,
                        entry,
                        &stage_dir,
                        &old_base,
                        &latest_base,
                        &pr_head,
                        &detail,
                        conflicting_files,
                        conflict_diff,
                        false,
                    )
                    .await;
                    report.dequeued += 1;
                } else {
                    // Conflict against a speculative predecessor: stop extending the train here
                    // without falsely blaming this PR (predecessor might fail verification).
                    break;
                }
            }
        }
    }

    if stacked.is_empty() {
        return Ok(report);
    }
    if stacked.len() == 1 {
        let (only, _, _, _) = stacked.remove(0);
        let _ = run_single_entry_with_retry(
            deps,
            profile,
            &only,
            cancel,
            &mut report,
            "single-PR fallback from reduced speculative train",
        )
        .await;
        return Ok(report);
    }

    // Clone one isolated workdir per speculative lane and persist active `verifying` records.
    let mut lanes: Vec<PreparedSpeculativeLane> = Vec::with_capacity(stacked.len());
    let mut predecessor_ids: Vec<i64> = Vec::new();
    for (idx, (entry, spec_head, spec_tree, patch_id)) in stacked.into_iter().enumerate() {
        let entered = deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::Verifying,
                rebased_head: None,
                patch_id: (!patch_id.is_empty()).then_some(patch_id),
                reason: Some(format!(
                    "Speculative lane #{idx} (train `{}`) verifying in parallel.",
                    &train_id[..8]
                )),
                failing_checks: Some(Vec::new()),
                batch_id: Some(Some(train_id.clone())),
                failure_card: None,
            })
            .await?;
        if !entered {
            // Entry was cancelled concurrently; truncate the speculative chain here so
            // downstream lanes do not speculate on top of a cancelled PR.
            break;
        }
        let lane_dir = deps
            .config
            .state
            .join("land")
            .join(&entry.target_id)
            .join(format!("train-{}-lane-{idx}", &train_id[..8]));
        let guard = WorkDirGuard(lane_dir.clone());
        deps.git
            .clone_local_commit(&stage_dir, &lane_dir, &spec_head)
            .await?;
        let Some(lane_id) = deps
            .db
            .record_speculative_lane(RecordSpeculativeLaneRequest {
                train_id: train_id.clone(),
                entry_id: entry.id,
                repository: entry.repository.clone(),
                pr_number: entry.pr_number,
                lane_index: idx,
                base_sha: latest_base.clone(),
                queued_head: entry.queued_head.clone(),
                speculative_head: spec_head.clone(),
                speculative_tree: spec_tree.clone(),
                policy_hash: base_policy.hash.clone(),
                predecessor_entry_ids: predecessor_ids.clone(),
                detail: format!("Verifying speculative stack for PR #{}.", entry.pr_number),
            })
            .await?
        else {
            // Entry was concurrently cancelled during `clone_local_commit`; truncate train here.
            break;
        };
        predecessor_ids.push(entry.id);
        lanes.push(PreparedSpeculativeLane {
            lane_id,
            lane_index: idx,
            entry,
            spec_head,
            spec_tree,
            work_dir: lane_dir,
            _guard: guard,
        });
    }

    if lanes.is_empty() {
        return Ok(report);
    }
    if lanes.len() == 1 {
        let only = lanes.remove(0);
        let _ = deps
            .db
            .update_speculative_lane_state(
                only.lane_id,
                SpeculativeLaneState::Invalidated,
                "Speculative train reduced to 1 PR; verifying individually.".to_owned(),
            )
            .await;
        let _ = deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: only.entry.id,
                state: LandQueueState::Queued,
                rebased_head: None,
                patch_id: None,
                reason: Some(
                    "Speculative train reduced to 1 PR; verifying individually.".to_owned(),
                ),
                failing_checks: None,
                batch_id: Some(None),
                failure_card: None,
            })
            .await;
        let _ = run_single_entry_with_retry(
            deps,
            profile,
            &only.entry,
            cancel,
            &mut report,
            "single-PR fallback from reduced speculative lanes",
        )
        .await;
        return Ok(report);
    }

    // Fan out all lanes concurrently with per-lane child cancellation tokens so an upstream
    // failure cancels downstream wasted work immediately. Each lane watches itself plus all
    // cumulative upstream predecessors so cancelling an upstream entry even after its own
    // verification finished still cancels downstream verifiers promptly.
    let lane_tokens: Vec<CancellationToken> =
        (0..lanes.len()).map(|_| cancel.child_token()).collect();
    let mut join_set = tokio::task::JoinSet::new();
    for lane in &lanes {
        let deps_c = deps.clone();
        let profile_c = profile.clone();
        let entry_c = lane.entry.clone();
        let work_dir_c = lane.work_dir.clone();
        let base_c = latest_base.clone();
        let head_c = lane.spec_head.clone();
        let token_c = lane_tokens[lane.lane_index].clone();
        let lane_idx = lane.lane_index;
        let watched_entry_ids: Vec<i64> = lanes[..=lane_idx].iter().map(|l| l.entry.id).collect();
        join_set.spawn(async move {
            if token_c.is_cancelled() {
                return (lane_idx, SpeculativeLaneOutcome::Cancelled, None, None);
            }
            match verify_land_commit(
                &deps_c,
                &profile_c,
                &entry_c,
                &watched_entry_ids,
                CancelWatchMode::AnyTerminal,
                &work_dir_c,
                &base_c,
                &head_c,
                None,
                token_c.clone(),
            )
            .await
            {
                Ok(LandVerifyResult::Passed {
                    policy_hash,
                    quick_stages,
                    verif_stages,
                    tree_sha,
                    changed_paths,
                    scope_json,
                }) => {
                    if token_c.is_cancelled() {
                        (lane_idx, SpeculativeLaneOutcome::Cancelled, None, None)
                    } else {
                        let mut passed_stages = quick_stages;
                        passed_stages.extend(verif_stages);
                        (
                            lane_idx,
                            SpeculativeLaneOutcome::Passed,
                            Some(SpeculativePassMeta {
                                policy_hash,
                                tree_sha,
                                changed_paths,
                                passed_stages,
                                scope_json,
                            }),
                            None,
                        )
                    }
                }
                Ok(LandVerifyResult::Cancelled) => {
                    (lane_idx, SpeculativeLaneOutcome::Cancelled, None, None)
                }
                Ok(LandVerifyResult::Failed {
                    stage,
                    tail,
                    log_path,
                    retry_command,
                    flaky_retries,
                    ..
                }) => {
                    if token_c.is_cancelled() {
                        (lane_idx, SpeculativeLaneOutcome::Cancelled, None, None)
                    } else {
                        (
                            lane_idx,
                            SpeculativeLaneOutcome::Failed { stage, tail },
                            None,
                            Some(LaneFailureExtra {
                                log_path,
                                retry_command,
                                flaky_retries,
                            }),
                        )
                    }
                }
                Err(err) => {
                    if token_c.is_cancelled() {
                        (lane_idx, SpeculativeLaneOutcome::Cancelled, None, None)
                    } else {
                        (
                            lane_idx,
                            SpeculativeLaneOutcome::Errored(err.to_string()),
                            None,
                            None,
                        )
                    }
                }
            }
        });
    }

    let mut outcomes: Vec<SpeculativeLaneOutcome> =
        vec![SpeculativeLaneOutcome::Cancelled; lanes.len()];
    // Per-lane failure card metadata populated directly from lane task return values.
    let mut lane_failure_extras: BTreeMap<usize, LaneFailureExtra> = BTreeMap::new();
    while let Some(joined) = join_set.join_next().await {
        let (idx, outcome, verified_meta, failure_extra) = match joined {
            Ok(tuple) => tuple,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "order-up land queue: speculative lane task panicked"
                );
                continue;
            }
        };
        if let Some(extra) = failure_extra {
            lane_failure_extras.insert(idx, extra);
        }
        outcomes[idx] = outcome.clone();
        match &outcome {
            SpeculativeLaneOutcome::Passed => {
                if let Some(meta) = verified_meta.filter(|meta| {
                    meta.policy_hash == base_policy.hash && meta.tree_sha == lanes[idx].spec_tree
                }) {
                    let short_tree = &meta.tree_sha[..meta.tree_sha.len().min(8)];
                    let marked_passed = deps
                        .db
                        .update_speculative_lane_state(
                            lanes[idx].lane_id,
                            SpeculativeLaneState::Passed,
                            format!("Speculative lane #{idx} verified tree `{short_tree}`."),
                        )
                        .await
                        .unwrap_or(false);
                    if !marked_passed {
                        // Parent entry was cancelled concurrently; invalidate this lane and cancel downstream.
                        outcomes[idx] = SpeculativeLaneOutcome::Cancelled;
                        let _ = deps
                            .db
                            .update_speculative_lane_state(
                                lanes[idx].lane_id,
                                SpeculativeLaneState::Invalidated,
                                "Parent land queue entry was cancelled during verification."
                                    .to_owned(),
                            )
                            .await;
                        for downstream in lane_tokens.iter().skip(idx + 1) {
                            downstream.cancel();
                        }
                    } else if crate::integrity::protected_paths(&meta.changed_paths).is_empty() {
                        let _ = deps
                            .db
                            .record_verification_receipt(RecordVerificationReceiptRequest {
                                target_id: lanes[idx].entry.target_id.clone(),
                                repository: profile.repository.clone(),
                                base_sha: latest_base.clone(),
                                commit_sha: lanes[idx].spec_head.clone(),
                                tree_sha: meta.tree_sha,
                                policy_hash: meta.policy_hash,
                                profile_hash: profile.digest(),
                                tier: VerificationTier::Pr,
                                source: VerificationReceiptSource::SpeculativeLane,
                                patch_id: None,
                                changed_paths: meta.changed_paths,
                                passed_stages: meta.passed_stages,
                                scope_json: meta.scope_json,
                                run_id: lanes[idx].entry.run_id.clone(),
                                pr_number: Some(lanes[idx].entry.pr_number),
                            })
                            .await;
                    }
                } else {
                    outcomes[idx] = SpeculativeLaneOutcome::Cancelled;
                    let _ = deps
                        .db
                        .update_speculative_lane_state(
                            lanes[idx].lane_id,
                            SpeculativeLaneState::Invalidated,
                            "Verification policy or tree drifted between planning and speculative verification.".to_owned(),
                        )
                        .await;
                    for downstream in lane_tokens.iter().skip(idx + 1) {
                        downstream.cancel();
                    }
                }
            }
            SpeculativeLaneOutcome::Failed { stage, .. } => {
                let _ = deps
                    .db
                    .update_speculative_lane_state(
                        lanes[idx].lane_id,
                        SpeculativeLaneState::Failed,
                        format!("Speculative lane #{idx} failed at stage `{stage}`."),
                    )
                    .await;
                for downstream in lane_tokens.iter().skip(idx + 1) {
                    downstream.cancel();
                }
            }
            SpeculativeLaneOutcome::Cancelled => {
                let _ = deps
                    .db
                    .update_speculative_lane_state(
                        lanes[idx].lane_id,
                        SpeculativeLaneState::Invalidated,
                        "Cancelled after an upstream lane failed or entry was cancelled."
                            .to_owned(),
                    )
                    .await;
                for downstream in lane_tokens.iter().skip(idx + 1) {
                    downstream.cancel();
                }
            }
            SpeculativeLaneOutcome::Errored(msg) => {
                let _ = deps
                    .db
                    .update_speculative_lane_state(
                        lanes[idx].lane_id,
                        SpeculativeLaneState::Invalidated,
                        format!("Speculative lane errored: {msg}"),
                    )
                    .await;
                for downstream in lane_tokens.iter().skip(idx + 1) {
                    downstream.cancel();
                }
            }
        }
    }

    let resolution = resolve_speculative_train(&outcomes);

    // 1. Invalidate all downstream lanes (no blame, return cleanly to `queued`).
    for idx in &resolution.invalidate_indices {
        let lane = &lanes[*idx];
        let _ = deps
            .db
            .update_speculative_lane_state(
                lane.lane_id,
                SpeculativeLaneState::Invalidated,
                "Invalidated by upstream failure or interruption; re-queued cleanly.".to_owned(),
            )
            .await;
        let _ = deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: lane.entry.id,
                state: LandQueueState::Queued,
                rebased_head: None,
                patch_id: None,
                reason: Some(format!(
                    "Speculative lane #{idx} invalidated after upstream lane stopped; waiting for next wave."
                )),
                failing_checks: None,
                batch_id: Some(None), failure_card: None, })
            .await;
    }

    // 2. Dequeue the first failing lane (every predecessor passed, so this PR is proven guilty).
    if let Some(bad_idx) = resolution.dequeue_index {
        let bad = &lanes[bad_idx];
        let (stage, tail) = match &outcomes[bad_idx] {
            SpeculativeLaneOutcome::Failed { stage, tail } => (stage.clone(), tail.clone()),
            _ => ("verification".to_owned(), String::new()),
        };
        let failed_tests = extract_failing_tests_from_log(&tail);
        if !failed_tests.is_empty() {
            let observed_at = format_utc_seconds(deps.db.now());
            let records: Vec<RecordTestOutcomeRequest> = failed_tests
                .iter()
                .map(|t| RecordTestOutcomeRequest {
                    repository: profile.repository.clone(),
                    test_name: t.clone(),
                    source: "land_queue_speculative_fail".to_owned(),
                    outcome: "fail".to_owned(),
                    head: Some(bad.spec_head.clone()),
                    branch: Some(bad.entry.branch.clone()),
                    run_id: bad.entry.run_id.clone(),
                    detail_url: Some(bad.entry.pr_url.clone()),
                    observed_at: observed_at.clone(),
                })
                .collect();
            let _ = deps.db.record_test_outcomes(records).await;
        }
        let mut failing_checks = vec![format!("stage:{stage}")];
        let failed_tests_for_card = failed_tests.clone();
        failing_checks.extend(failed_tests);
        let LaneFailureExtra {
            log_path,
            retry_command,
            flaky_retries,
        } = lane_failure_extras.remove(&bad_idx).unwrap_or_default();
        let mut summary =
            format!("VERIFICATION_FAILED: stage `{stage}` failed on speculative lane #{bad_idx}.");
        summary.push_str(&flaky_retry_note(flaky_retries));
        let mut card = verification_failure_card(
            &bad.entry,
            summary.clone(),
            VerifyFailureDetail {
                stage: &stage,
                tail: &tail,
                failed_tests: failed_tests_for_card,
                base: Some(latest_base.clone()),
                head: Some(bad.spec_head.clone()),
                log_path,
                retry_command,
            },
        );
        card.retries = flaky_retries;
        dequeue_entry_with_card(deps, &bad.entry, summary, failing_checks, true, card).await;
        report.dequeued += 1;
    }

    // 3. Return the contiguous passing prefix to `queued` (keeping their `Passed` speculative
    //    receipts in SQLite) and promote them in strict order!
    for idx in &resolution.promote_indices {
        let lane = &lanes[*idx];
        let _ = deps
            .db
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: lane.entry.id,
                state: LandQueueState::Queued,
                rebased_head: None,
                patch_id: None,
                reason: Some(format!(
                    "Speculative lane #{idx} passed; queued for ordered promotion."
                )),
                failing_checks: Some(Vec::new()),
                batch_id: Some(None),
                failure_card: None,
            })
            .await;
    }

    for idx in &resolution.promote_indices {
        if cancel.is_cancelled() {
            break;
        }
        let lane = &lanes[*idx];
        match run_single_entry_with_retry(
            deps,
            profile,
            &lane.entry,
            cancel.clone(),
            &mut report,
            "speculative train promotion step",
        )
        .await
        {
            SingleRunOutcome::Merged => {}
            SingleRunOutcome::Dequeued | SingleRunOutcome::Requeued => break,
            SingleRunOutcome::Waiting => {
                // Predecessor entered `waiting_checks` (pending external checks) or was
                // concurrently cancelled: remaining `Passed` lanes stay durable in SQLite
                // and promote automatically once this PR settles.
                report.advanced += 1;
                break;
            }
        }
    }

    Ok(report)
}

/// Outcome of a standalone `order-up-pr verify` run (`LAB-165`).
#[derive(Debug, Clone)]
pub(crate) enum PrVerifyOutcome {
    AlreadyVerified {
        receipt_id: i64,
        base_sha: String,
        tree_sha: String,
    },
    Passed {
        receipt_id: Option<i64>,
        base_sha: String,
        tree_sha: String,
        passed_stages: Vec<String>,
    },
    Failed {
        stage: String,
        detail: String,
    },
    Cancelled,
}

/// Run Order Up's isolated verifier for an open PR branch (`order-up-pr verify`),
/// minting a trusted `VerificationReceipt` (`source = pr_verify`, `tier = pr`) on pass
/// so Land Queue can promote the exact `(target_id, base_sha, tree_sha, policy_hash,
/// profile_hash)` directly without re-running the verifier from scratch.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_standalone_pr_verify(
    deps: &LandQueueDeps,
    target_id: &str,
    profile: &TargetProfile,
    pr_number: u64,
    branch: &str,
    expected_head: &str,
    log_path: &Path,
    cancel: CancellationToken,
) -> Result<PrVerifyOutcome> {
    if cancel.is_cancelled() {
        return Ok(PrVerifyOutcome::Cancelled);
    }
    let verify_uuid = Uuid::new_v4().hyphenated().to_string();
    let remote_url = deps
        .config
        .repositories
        .get(target_id)
        .cloned()
        .unwrap_or_else(|| format!("https://github.com/{}.git", profile.repository));
    let work_dir = deps
        .config
        .state
        .join("verify")
        .join(target_id)
        .join(format!("pr-{pr_number}-{}", &verify_uuid[..8]));
    if work_dir.exists() {
        let _ = std::fs::remove_dir_all(&work_dir);
    }
    let _work_dir_guard = WorkDirGuard(work_dir.clone());
    deps.git
        .prepare_checkout(
            &deps.config.state,
            target_id,
            &profile.repository,
            &profile.branch,
            &remote_url,
            &work_dir,
        )
        .await?;
    let latest_base = deps.git.rev_parse(&work_dir, "HEAD").await?;
    let pr_head = deps
        .git
        .fetch_branch(&work_dir, &remote_url, branch)
        .await?;
    if pr_head != expected_head {
        anyhow::bail!(
            "PR #{pr_number} moved before verification started (expected {}, fetched {})",
            &expected_head[..expected_head.len().min(8)],
            &pr_head[..pr_head.len().min(8)]
        );
    }
    deps.git.checkout_detach(&work_dir, &pr_head).await?;

    let base_sha = deps
        .git
        .merge_base(&work_dir, &latest_base, &pr_head)
        .await?;
    let tree_sha = deps
        .git
        .rev_parse(&work_dir, &format!("{pr_head}^{{tree}}"))
        .await?;
    let patch_id = deps
        .git
        .patch_id(&work_dir, &base_sha, &pr_head)
        .await
        .unwrap_or_default();
    let changed_paths = deps
        .git
        .diff_name_only(&work_dir, &base_sha, &pr_head)
        .await?;
    let protected = crate::integrity::protected_paths(&changed_paths);
    if !protected.is_empty() {
        anyhow::bail!(
            "Verification policy changes require manual review ({})",
            protected.join(", ")
        );
    }

    let fallback = deps.config.resolve_target_manifest(profile);
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let policy = plan_from_repo_with_fallback(
        deps.runner.as_ref(),
        &work_dir,
        &base_sha,
        deps.config.types_dir.as_deref(),
        fallback_ref,
    )
    .await?;
    let profile_hash = profile.digest();

    if let Ok(Some(existing)) = deps
        .db
        .latest_verification_receipt(target_id, &base_sha, &tree_sha, &policy.hash, &profile_hash)
        .await
    {
        if deps.config.can_reuse_verification()
            && crate::integrity::protected_paths(&existing.changed_paths).is_empty()
            && can_promote_verification_receipt(
                &existing,
                target_id,
                &base_sha,
                &tree_sha,
                &policy.hash,
                &profile_hash,
                VerificationTier::Pr,
            )
        {
            if let Some(status_context) = profile.effective_status_context() {
                let _ = deps
                    .github
                    .set_commit_status(
                        &profile.repository,
                        &pr_head,
                        "success",
                        status_context,
                        "Configured builder checks passed (verified receipt reused)",
                    )
                    .await;
            }
            return Ok(PrVerifyOutcome::AlreadyVerified {
                receipt_id: existing.id,
                base_sha,
                tree_sha,
            });
        }
    }

    let all_quick = policy.runnable("quick");
    let quick_scope = crate::scope::resolve_scope_for_stages(
        &policy,
        &all_quick,
        Some(work_dir.as_path()),
        Some(&changed_paths),
        "quick",
    );
    let (quick_stages, _) = crate::scope::partition_stages_by_scope(all_quick, &quick_scope);
    let all_verif = policy.verification_stages()?;
    let verif_scope = crate::scope::resolve_scope_for_stages(
        &policy,
        &all_verif,
        Some(work_dir.as_path()),
        Some(&changed_paths),
        "verification",
    );
    let (verif_stages, _) = crate::scope::partition_stages_by_scope(all_verif, &verif_scope);
    let scope_json = verif_scope.to_receipt_json();
    let quick_keys: Vec<String> = quick_stages.iter().map(|(k, _)| k.clone()).collect();
    let verif_keys: Vec<String> = verif_stages.iter().map(|(k, _)| k.clone()).collect();
    let mut passed_stages = quick_keys.clone();
    passed_stages.extend(verif_keys.iter().cloned());

    let bundle_name = format!("{verify_uuid}-1-candidate.bundle");
    let bundle_path = deps
        .git
        .create_bundle_atomic(&work_dir, &deps.inputs_dir, &bundle_name)
        .await?;

    let mut payload = serde_json::Map::new();
    payload.insert("run_id".into(), json!(verify_uuid));
    payload.insert("base".into(), json!(base_sha));
    payload.insert("profile_hash".into(), json!(profile_hash));
    payload.insert("stage_hash".into(), json!(policy.hash));
    payload.insert("bundle".into(), json!(bundle_path));
    if let Some(ref m) = policy.manifest {
        payload.insert("manifest".into(), json!(m));
    }
    if deps.config.runtime == order_up_core::config::RuntimeMode::Remote {
        payload.insert("repository".into(), json!(profile.repository));
        if profile.uses_git_queue() && deps.config.sandbox_verification() {
            payload.insert("enrolled_git_source".into(), json!(true));
        }
        if let Some(checks) = deps.config.required_actions_checks(profile) {
            payload.insert(
                "required_actions_checks".into(),
                serde_json::to_value(checks)?,
            );
        }
    }
    if deps.config.sandbox_verification() {
        crate::sandbox::push_verify_ref_to_mirror(
            deps.runner.as_ref(),
            &deps.config,
            profile,
            &work_dir,
            &pr_head,
        )
        .await?;
    }

    let pr_telemetry_ctx = crate::scope::PhaseTelemetryContext {
        target_id,
        repository: &profile.repository,
        source: order_up_core::land_queue::PhaseTelemetrySource::PrVerify,
        tier: &verif_scope.tier,
        run_id: None,
        pr_number: Some(pr_number),
        head_sha: Some(&pr_head),
    };

    if !quick_keys.is_empty() {
        if cancel.is_cancelled() {
            return Ok(PrVerifyOutcome::Cancelled);
        }
        let quick_req = VerifierRequest {
            head: pr_head.clone(),
            phase: VerifierPhase::Quick,
            target_id: Some(target_id.to_owned()),
            expected_stages: quick_keys.clone(),
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload: payload.clone(),
        };
        let quick_started = Instant::now();
        match run_verifier_phase(
            deps.verifier.as_ref(),
            &quick_req,
            log_path,
            deps.config.verifier_limits(&quick_stages),
            &cancel,
        )
        .await
        {
            Ok(VerificationOutcome::Passed(maybe_ev)) => {
                let elapsed_ms = quick_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                let entries = crate::scope::build_phase_telemetry_requests(
                    &pr_telemetry_ctx,
                    Some(&quick_scope),
                    &quick_keys,
                    maybe_ev.as_ref(),
                    elapsed_ms,
                    true,
                    None,
                );
                let _ = deps.db.record_phase_telemetry(entries).await;
            }
            Ok(VerificationOutcome::StageFailed(ev)) => {
                let elapsed_ms = quick_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                let stage = ev
                    .failed_stage
                    .clone()
                    .unwrap_or_else(|| "quick".to_owned());
                let entries = crate::scope::build_phase_telemetry_requests(
                    &pr_telemetry_ctx,
                    Some(&quick_scope),
                    &quick_keys,
                    Some(&ev),
                    elapsed_ms,
                    false,
                    Some(&stage),
                );
                let _ = deps.db.record_phase_telemetry(entries).await;
                return Ok(PrVerifyOutcome::Failed {
                    stage,
                    detail: ev.tail,
                });
            }
            Err(_) if cancel.is_cancelled() => return Ok(PrVerifyOutcome::Cancelled),
            Err(err) => return Err(map_verifier_run_error(err, log_path).into()),
        }
    } else if !quick_scope.skipped_phases.is_empty() {
        let entries = crate::scope::build_phase_telemetry_requests(
            &pr_telemetry_ctx,
            Some(&quick_scope),
            &[],
            None,
            0,
            true,
            None,
        );
        let _ = deps.db.record_phase_telemetry(entries).await;
    }

    if cancel.is_cancelled() {
        return Ok(PrVerifyOutcome::Cancelled);
    }

    let verif_req = VerifierRequest {
        head: pr_head.clone(),
        phase: VerifierPhase::Verification,
        target_id: Some(target_id.to_owned()),
        expected_stages: verif_keys.clone(),
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: None,
        payload,
    };
    let verif_started = Instant::now();
    match run_verifier_phase(
        deps.verifier.as_ref(),
        &verif_req,
        log_path,
        deps.config.verifier_limits(&verif_stages),
        &cancel,
    )
    .await
    {
        Ok(VerificationOutcome::Passed(maybe_ev)) => {
            if cancel.is_cancelled() {
                return Ok(PrVerifyOutcome::Cancelled);
            }
            let elapsed_ms = verif_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            let entries = crate::scope::build_phase_telemetry_requests(
                &pr_telemetry_ctx,
                Some(&verif_scope),
                &verif_keys,
                maybe_ev.as_ref(),
                elapsed_ms,
                true,
                None,
            );
            let _ = deps.db.record_phase_telemetry(entries).await;
            let receipt_id = deps
                .db
                .record_verification_receipt(RecordVerificationReceiptRequest {
                    target_id: target_id.to_owned(),
                    repository: profile.repository.clone(),
                    base_sha: base_sha.clone(),
                    commit_sha: pr_head.clone(),
                    tree_sha: tree_sha.clone(),
                    policy_hash: policy.hash,
                    profile_hash,
                    tier: VerificationTier::Pr,
                    source: VerificationReceiptSource::PrVerify,
                    patch_id: (!patch_id.is_empty()).then_some(patch_id),
                    changed_paths,
                    passed_stages: passed_stages.clone(),
                    scope_json,
                    run_id: None,
                    pr_number: Some(pr_number),
                })
                .await?;
            if let Some(status_context) = profile.effective_status_context() {
                let _ = deps
                    .github
                    .set_commit_status(
                        &profile.repository,
                        &pr_head,
                        "success",
                        status_context,
                        "Configured builder checks passed (order-up-pr verify)",
                    )
                    .await;
            }
            Ok(PrVerifyOutcome::Passed {
                receipt_id,
                base_sha,
                tree_sha,
                passed_stages,
            })
        }
        Ok(VerificationOutcome::StageFailed(ev)) => {
            let elapsed_ms = verif_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            let stage = ev
                .failed_stage
                .clone()
                .unwrap_or_else(|| "verification".to_owned());
            let entries = crate::scope::build_phase_telemetry_requests(
                &pr_telemetry_ctx,
                Some(&verif_scope),
                &verif_keys,
                Some(&ev),
                elapsed_ms,
                false,
                Some(&stage),
            );
            let _ = deps.db.record_phase_telemetry(entries).await;
            Ok(PrVerifyOutcome::Failed {
                stage,
                detail: ev.tail,
            })
        }
        Err(_) if cancel.is_cancelled() => Ok(PrVerifyOutcome::Cancelled),
        Err(err) => Err(map_verifier_run_error(err, log_path).into()),
    }
}

#[cfg(test)]
mod sandbox_phase_tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn land_identity_survives_restart_but_separates_lanes_and_flaky_retries() {
        use CancelWatchMode::{AllTerminal, AnyTerminal};
        let id = sandbox_land_run_id(4, &[4], AllTerminal, 0);
        assert_eq!(id, sandbox_land_run_id(4, &[4], AllTerminal, 0));
        assert_ne!(id, sandbox_land_run_id(5, &[5], AllTerminal, 0));
        assert_ne!(id, sandbox_land_run_id(4, &[4], AllTerminal, 1));
        assert_ne!(id, sandbox_land_run_id(4, &[3, 4], AllTerminal, 0));
        assert_ne!(id, sandbox_land_run_id(4, &[4], AnyTerminal, 0));
    }

    #[derive(Default)]
    struct DeferredOnce {
        requests: Mutex<Vec<serde_json::Value>>,
        retry_after: Duration,
        cancel_on_deferral: bool,
    }

    #[async_trait::async_trait]
    impl Verifier for DeferredOnce {
        async fn probe(&self, _: &str) -> AdapterResult<Option<serde_json::Value>> {
            unreachable!()
        }

        async fn run(
            &self,
            request: &VerifierRequest,
            _: &Path,
            _: VerifierLimits,
            cancel: CancellationToken,
        ) -> AdapterResult<VerificationOutcome> {
            let mut requests = self.requests.lock().unwrap();
            requests.push(json!(request));
            if cancel.is_cancelled() {
                return Err(AdapterError::Cancelled {
                    operation: "sandbox".into(),
                });
            }
            if requests.len() == 1 {
                if self.cancel_on_deferral {
                    cancel.cancel();
                }
                return Err(AdapterError::SandboxInfra {
                    retry_after: self.retry_after,
                    message: "waiting for capacity".into(),
                });
            }
            Ok(VerificationOutcome::Passed(None))
        }
    }

    #[tokio::test]
    async fn deferral_reuses_the_exact_phase_and_respects_the_wait_budget() {
        let request = serde_json::from_value(json!({
            "head":"candidate", "phase":"quick", "run_id":"land", "attempt":1
        }))
        .unwrap();
        let cancel = CancellationToken::new();
        let run = |verifier| {
            run_verifier_phase(
                verifier,
                &request,
                Path::new("log"),
                VerifierLimits::default(),
                &cancel,
            )
        };
        let verifier = DeferredOnce::default();
        assert!(matches!(
            run(&verifier).await,
            Ok(VerificationOutcome::Passed(_))
        ));
        assert_eq!(*verifier.requests.lock().unwrap(), vec![json!(request); 2]);

        let over_budget = DeferredOnce {
            retry_after: VerifierLimits::default().timeout + Duration::from_secs(1),
            ..Default::default()
        };
        assert!(matches!(
            run(&over_budget).await,
            Err(AdapterError::SandboxInfra { .. })
        ));
        assert_eq!(over_budget.requests.lock().unwrap().len(), 1);

        let stopped = DeferredOnce {
            retry_after: over_budget.retry_after,
            cancel_on_deferral: true,
            ..Default::default()
        };
        assert!(matches!(
            run(&stopped).await,
            Err(AdapterError::Cancelled { .. })
        ));
        assert_eq!(stopped.requests.lock().unwrap().len(), 2);
    }

    /// Shared in-memory sink so the test can read back what the layer wrote.
    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn instrumented_land_verification_records_a_compact_tree_without_argument_values() {
        use spanshot::fold::FoldPolicy;
        use spanshot::model::{parse_traces, Child};
        use spanshot::{CompactTreeLayer, TraceConfig};
        use tracing_subscriber::layer::SubscriberExt as _;

        // A head value that must never reach the trace: `skip_all` drops every
        // argument, and non-allowlisted fields keep only their shape.
        const SECRET_HEAD: &str = "ghp-not-a-real-token-0123456789";
        let request: VerifierRequest = serde_json::from_value(json!({
            "head": SECRET_HEAD, "phase": "quick", "run_id": "land", "attempt": 1
        }))
        .unwrap();

        let buf = SharedBuf::default();
        let config = TraceConfig {
            // Keep every span so the assertions do not depend on timing.
            fold: FoldPolicy {
                slow: Duration::ZERO,
                max_kept_children: 32,
            },
            // Allowlist the argument `instrument` would name if `skip_all` were
            // dropped. Shape reduction would otherwise hide the token on its own,
            // leaving nothing for the secret assertion below to prove.
            plain_fields: ["request".to_owned()].into_iter().collect(),
        };
        let subscriber =
            tracing_subscriber::registry().with(CompactTreeLayer::new(buf.clone(), config));
        let verifier = DeferredOnce::default();
        let cancel = CancellationToken::new();
        tracing::subscriber::with_default(subscriber, || {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap()
                .block_on(async {
                    let result = run_land_policies(true, |_pass| async {
                        run_verifier_phase(
                            &verifier,
                            &request,
                            Path::new("log"),
                            VerifierLimits::default(),
                            &cancel,
                        )
                        .await
                        .unwrap();
                        Ok(LandVerifyResult::Passed {
                            policy_hash: String::new(),
                            quick_stages: vec![],
                            verif_stages: vec![],
                            tree_sha: String::new(),
                            changed_paths: vec![],
                            scope_json: String::new(),
                        })
                    })
                    .await
                    .unwrap();
                    assert!(matches!(result, LandVerifyResult::Passed { .. }));
                });
        });

        let bytes = buf.0.lock().unwrap().clone();
        assert!(
            !String::from_utf8_lossy(&bytes).contains("ghp-not-a-real-token"),
            "skip_all must keep argument values out of the trace, even allowlisted ones"
        );
        let records = parse_traces(bytes.as_slice()).unwrap();
        assert_eq!(
            records.len(),
            1,
            "one root span closes once per land policy run"
        );
        let root = &records[0].root;
        assert_eq!(root.name, "land.policies");
        assert_eq!(
            root.fields.get("reviewed").map(String::as_str),
            Some("bool")
        );
        let children: Vec<&str> = root.children.iter().map(Child::name).collect();
        assert_eq!(children, vec!["verifier.phase", "verifier.phase"]);
        for child in &root.children {
            let Child::Span(span) = child else {
                panic!("child spans stay in full under a zero slow threshold");
            };
            assert!(span.fields.contains_key("phase"), "phase names the stage");
            assert!(span.marks.is_empty(), "a passing phase records no marks");
        }
    }

    #[tokio::test]
    async fn cancellation_during_backoff_reaches_the_pending_intent() {
        let request = serde_json::from_value(json!({"head":"candidate"})).unwrap();
        let verifier = DeferredOnce {
            retry_after: Duration::from_secs(300),
            ..Default::default()
        };
        let cancel = CancellationToken::new();
        let phase = run_verifier_phase(
            &verifier,
            &request,
            Path::new("log"),
            VerifierLimits::default(),
            &cancel,
        );
        tokio::pin!(phase);
        tokio::select! {
            biased;
            _ = &mut phase => panic!("phase ended before cancellation"),
            _ = std::future::ready(()) => cancel.cancel(),
        }
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), phase)
                .await
                .unwrap(),
            Err(AdapterError::Cancelled { .. })
        ));
        assert_eq!(*verifier.requests.lock().unwrap(), vec![json!(request); 2]);
    }
}

#[cfg(test)]
mod stack_plan_tests {
    use super::*;

    #[tokio::test]
    async fn reviewed_policy_requires_both_passes_and_never_reuses_a_partial_pass() {
        use PolicyPass::*;
        for (reviewed, failure, expected) in [
            (false, None, vec![Frozen]),
            (true, None, vec![ReviewedBase, ReviewedHead]),
            (true, Some(ReviewedBase), vec![ReviewedBase]),
            (true, Some(ReviewedHead), vec![ReviewedBase, ReviewedHead]),
        ] {
            let mut calls = Vec::new();
            let result = run_land_policies(reviewed, |pass| {
                calls.push(pass);
                std::future::ready(Ok(if failure == Some(pass) {
                    LandVerifyResult::Failed {
                        stage: "test".into(),
                        tail: String::new(),
                        log_path: None,
                        retry_command: None,
                        stage_scope: None,
                        flaky_retries: 0,
                    }
                } else {
                    LandVerifyResult::Passed {
                        policy_hash: String::new(),
                        quick_stages: vec![],
                        verif_stages: vec![],
                        tree_sha: String::new(),
                        changed_paths: vec![],
                        scope_json: String::new(),
                    }
                }))
            })
            .await
            .unwrap();
            assert_eq!(calls, expected);
            assert_eq!(
                matches!(result, LandVerifyResult::Passed { .. }),
                failure.is_none()
            );
        }
        let result = run_land_policies(true, |pass| {
            assert_eq!(pass, ReviewedBase);
            std::future::ready(Ok(LandVerifyResult::Cancelled))
        })
        .await
        .unwrap();
        assert!(matches!(result, LandVerifyResult::Cancelled));
    }

    fn entry(pr: u64, stack_base: Option<&str>) -> LandQueueEntry {
        LandQueueEntry {
            id: pr as i64,
            repository: "o/r".into(),
            target_id: "t".into(),
            pr_number: pr,
            pr_url: String::new(),
            branch: format!("b{pr}"),
            base_branch: "main".into(),
            queued_head: "h".into(),
            rebased_head: None,
            patch_id: None,
            run_id: None,
            state: LandQueueState::Queued,
            reason: String::new(),
            failing_checks: Vec::new(),
            batch_id: None,
            queued_by: "u".into(),
            queued_at: String::new(),
            updated_at: String::new(),
            depends_on_pr: None,
            stack_base: stack_base.map(str::to_owned),
            failure_card: None,
        }
    }

    #[test]
    fn stack_child_stops_planning_when_not_first() {
        let v = select_plannable_entries(
            vec![entry(1, None), entry(2, Some("a")), entry(3, None)],
            |e| e.stack_base.is_some() || e.depends_on_pr.is_some(),
        );
        assert_eq!(v.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![1]);
    }

    #[test]
    fn stack_child_at_head_is_planned_alone() {
        let v = select_plannable_entries(
            vec![entry(2, Some("a")), entry(1, None), entry(3, None)],
            |e| e.stack_base.is_some() || e.depends_on_pr.is_some(),
        );
        assert_eq!(v.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![2]);
    }

    #[test]
    fn plain_queue_is_unchanged() {
        let v = select_plannable_entries(vec![entry(1, None), entry(3, None)], |e| {
            e.stack_base.is_some() || e.depends_on_pr.is_some()
        });
        assert_eq!(v.len(), 2);
    }

    #[test]
    fn planning_barrier_isolates_leading_trailing_and_preserves_in_flight_entries() {
        // Leading isolated entry (e.g. skill-consolidate or unresolved linked run) lands alone.
        let v1 = select_plannable_entries(
            vec![entry(10, None), entry(11, None), entry(12, None)],
            |e| e.pr_number == 10,
        );
        assert_eq!(v1.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![10]);

        // Trailing isolated entry stops planning so later PRs never jump ahead of it.
        let v2 = select_plannable_entries(
            vec![entry(10, None), entry(11, None), entry(12, None)],
            |e| e.pr_number == 11,
        );
        assert_eq!(v2.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![10]);

        // Leading non-Queued (in-flight) entry is preserved ahead of an isolated queued entry.
        let mut in_flight = entry(9, None);
        in_flight.state = LandQueueState::Verifying;
        let v3 = select_plannable_entries(vec![in_flight, entry(10, None), entry(11, None)], |e| {
            e.pr_number == 10
        });
        assert_eq!(
            v3.iter().map(|e| e.pr_number).collect::<Vec<_>>(),
            vec![9, 10]
        );
    }

    #[test]
    fn classify_land_exec_error_distinguishes_permanent_and_transient() {
        let cancel = CancellationToken::new();
        let transient = anyhow::Error::new(AdapterError::unavailable("GitHub 503"));
        assert_eq!(
            classify_land_exec_error(&transient, &cancel),
            LandExecErrorClass::Transient
        );

        let refused = anyhow::Error::new(AdapterError::refused(
            None,
            "Verification policy changes require manual review",
        ));
        assert_eq!(
            classify_land_exec_error(&refused, &cancel),
            LandExecErrorClass::PolicyRefusal
        );

        let policy_msg = anyhow::anyhow!("Verification policy changes require manual review");
        assert_eq!(
            classify_land_exec_error(&policy_msg, &cancel),
            LandExecErrorClass::PolicyRefusal
        );

        let conflict = anyhow::anyhow!("REBASE_CONFLICT: no recorded parent head is an ancestor");
        assert_eq!(
            classify_land_exec_error(&conflict, &cancel),
            LandExecErrorClass::Conflict
        );

        let cancelled_err = anyhow::Error::new(AdapterError::Cancelled {
            operation: "verification".into(),
        });
        assert_eq!(
            classify_land_exec_error(&cancelled_err, &cancel),
            LandExecErrorClass::Cancelled
        );

        cancel.cancel();
        assert_eq!(
            classify_land_exec_error(&transient, &cancel),
            LandExecErrorClass::Cancelled
        );
    }

    #[test]
    fn map_verifier_run_error_detects_policy_refusal_from_log_tail() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("verifier.log");
        std::fs::write(
            &log_path,
            "running check...\nVerification policy changes require manual review\n",
        )
        .unwrap();
        let err = AdapterError::CommandFailed {
            program: "order-up-expo".into(),
            code: Some(1),
            stderr_tail: "Verification failed. The latest output is in this task's run log.".into(),
        };
        let mapped = map_verifier_run_error(err, &log_path);
        assert!(
            matches!(mapped, AdapterError::Refused { ref message, .. } if message.contains("Verification policy changes require manual review")),
            "expected Refused, got {mapped:?}"
        );

        let transient_log = dir.path().join("transient.log");
        std::fs::write(&transient_log, "error: out of memory\n").unwrap();
        let err2 = AdapterError::CommandFailed {
            program: "order-up-expo".into(),
            code: Some(1),
            stderr_tail: "Verification failed.".into(),
        };
        let mapped2 = map_verifier_run_error(err2, &transient_log);
        assert!(matches!(mapped2, AdapterError::CommandFailed { .. }));
    }

    #[test]
    fn group_entries_by_repository_buckets_same_repo_targets_case_insensitively() {
        let mut e1 = entry(1, None);
        e1.target_id = "shared-main".into();
        e1.repository = "Owner/Shared".into();

        let mut e2 = entry(2, None);
        e2.target_id = "shared-release".into();
        e2.repository = "owner/shared".into();

        let mut e3 = entry(3, None);
        e3.target_id = "other".into();
        e3.repository = "owner/other".into();

        let mut e4 = entry(4, None);
        e4.target_id = "removed-target".into();
        e4.repository = "OWNER/SHARED".into();

        let grouped = group_entries_by_repository(vec![e1, e2, e3, e4]);
        assert_eq!(grouped.len(), 2);
        let shared_targets: Vec<&str> = grouped["owner/shared"]
            .iter()
            .map(|(tid, _)| tid.as_str())
            .collect();
        assert_eq!(
            shared_targets,
            vec!["removed-target", "shared-main", "shared-release"]
        );
        let other_targets: Vec<&str> = grouped["owner/other"]
            .iter()
            .map(|(tid, _)| tid.as_str())
            .collect();
        assert_eq!(other_targets, vec!["other"]);
    }

    #[test]
    fn order_repositories_fairly_puts_unscheduled_and_oldest_first() {
        let mk = |repo: &str| RepositoryLandWork {
            repo_key: repo.into(),
            target_ids: BTreeSet::new(),
            entry_ids: BTreeSet::new(),
            target_work: Vec::new(),
        };
        let mut items = vec![
            mk("owner/repo-a"),
            mk("owner/repo-b"),
            mk("owner/repo-c"),
            mk("owner/repo-d"),
        ];
        let mut last = BTreeMap::new();
        last.insert("owner/repo-a".to_owned(), 3);
        last.insert("owner/repo-b".to_owned(), 1);
        last.insert("owner/repo-c".to_owned(), 2);
        // `owner/repo-d` has never been dispatched (`None`).
        order_repositories_fairly(&mut items, &last);
        let order: Vec<&str> = items.iter().map(|w| w.repo_key.as_str()).collect();
        assert_eq!(
            order,
            vec![
                "owner/repo-d",
                "owner/repo-b",
                "owner/repo-c",
                "owner/repo-a"
            ]
        );
    }

    #[tokio::test]
    async fn try_carry_verification_receipt_uses_real_merge_tree_and_falls_back_ok_none_on_errors()
    {
        use order_up_adapters::command::TokioCommandRunner;

        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let git_cmd = |args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(args)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        let write_repo = |rel: &str, body: &str| {
            let p = repo.join(rel);
            if let Some(parent) = p.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(p, body).unwrap();
        };
        let commit_all = |msg: &str| -> String {
            git_cmd(&["add", "-A"]);
            git_cmd(&["commit", "-q", "--no-gpg-sign", "-m", msg]);
            git_cmd(&["rev-parse", "HEAD"])
        };

        git_cmd(&["init", "-q", "-b", "main"]);
        git_cmd(&["config", "user.name", "Test"]);
        git_cmd(&["config", "user.email", "test@example.com"]);
        let manifest = r#"version = 2

[scope]
cargo_workspace = true

[stages.test]
name = "Workspace tests"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/**", "Cargo.toml", "Cargo.lock"]
"#;
        write_repo(".order-up.toml", manifest);
        write_repo("Cargo.toml", "[workspace]\nmembers = [\"crates/*\"]\n");
        write_repo(
            "crates/b/Cargo.toml",
            "[package]\nname = \"pkg-b\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write_repo("crates/b/src/lib.rs", "pub fn b() -> i32 { 1 }\n");
        write_repo(
            "crates/c/Cargo.toml",
            "[package]\nname = \"pkg-c\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write_repo("crates/c/src/lib.rs", "pub fn c() -> i32 { 1 }\n");
        let old_base = commit_all("chore: seed workspace");

        // PR branch edits disjoint crate `pkg-b`.
        git_cmd(&["checkout", "-q", "-b", "pr-branch", &old_base]);
        write_repo("crates/b/src/lib.rs", "pub fn b() -> i32 { 2 }\n");
        let pr_head = commit_all("feat(b): update b");
        let pre_rebase_tree = git_cmd(&["rev-parse", &format!("{pr_head}^{{tree}}")]);

        // Main moves ahead on disjoint crate `pkg-c`.
        git_cmd(&["checkout", "-q", "main"]);
        write_repo("crates/c/src/lib.rs", "pub fn c() -> i32 { 2 }\n");
        let latest_base = commit_all("feat(c): update c");

        // Rebase pr-branch onto latest_base to get the true rebased tree.
        git_cmd(&["checkout", "-q", "-b", "rebased", &pr_head]);
        git_cmd(&["rebase", "-q", "--no-gpg-sign", &latest_base]);
        let actual_tree = git_cmd(&["rev-parse", "HEAD^{tree}"]);

        let policy = crate::stages::parse_manifest(
            Some(manifest),
            None,
            Some(crate::stages::MANIFEST),
            None,
            None,
        )
        .unwrap();
        let pr_paths = vec!["crates/b/src/lib.rs".to_owned()];
        let pr_scope =
            crate::scope::resolve_scope(&policy, Some(&repo), Some(&pr_paths), "verification");

        let db_path = tmp.path().join("runs.sqlite3");
        let (db, writer) = order_up_db::OrderUpWriteDb::open(&db_path, 32, None)
            .await
            .unwrap();
        let writer_cancel = CancellationToken::new();
        let writer_cancel_bg = writer_cancel.clone();
        let writer_handle = tokio::spawn(async move {
            let _ = writer.run(writer_cancel_bg).await;
        });

        let profile_hash = "profile-hash-1";
        let receipt_id = db
            .record_verification_receipt(RecordVerificationReceiptRequest {
                target_id: "t".to_owned(),
                repository: "o/r".to_owned(),
                base_sha: old_base.clone(),
                commit_sha: pr_head.clone(),
                tree_sha: pre_rebase_tree.clone(),
                policy_hash: policy.hash.clone(),
                profile_hash: profile_hash.to_owned(),
                tier: VerificationTier::Pr,
                source: VerificationReceiptSource::PrVerify,
                patch_id: None,
                changed_paths: pr_paths.clone(),
                passed_stages: vec!["test".to_owned()],
                scope_json: pr_scope.to_receipt_json(),
                run_id: None,
                pr_number: Some(11),
            })
            .await
            .unwrap();

        let git = GitOps::new(Arc::new(TokioCommandRunner));
        let e = entry(11, None);

        // 1. Real clean `git merge-tree` + disjoint crates -> Ok(Some((prior, carried_scope_json))).
        let ok = try_carry_verification_receipt_with(
            &git,
            &db,
            &e,
            &repo,
            &old_base,
            &latest_base,
            &pr_head,
            &pre_rebase_tree,
            &actual_tree,
            &pr_paths,
            &policy,
            profile_hash,
        )
        .await
        .expect("clean merge-tree carry must not error");
        let (prior, carried_json) = ok.expect("disjoint clean merge-tree must be eligible");
        assert_eq!(Some(prior.id), receipt_id);
        let (carry_base, carry_tree) =
            order_up_core::land_queue::parse_carry_metadata_from_scope_json(&carried_json);
        assert_eq!(carry_base.as_deref(), Some(old_base.as_str()));
        assert_eq!(carry_tree.as_deref(), Some(pre_rebase_tree.as_str()));

        // 2. Conflicting `git merge-tree` -> Ok(None).
        git_cmd(&["checkout", "-q", "main"]);
        write_repo("crates/b/src/lib.rs", "pub fn b() -> i32 { 999 }\n");
        let conflicting_base = commit_all("feat(b): conflict on main");
        let conflict_res = try_carry_verification_receipt_with(
            &git,
            &db,
            &e,
            &repo,
            &old_base,
            &conflicting_base,
            &pr_head,
            &pre_rebase_tree,
            &actual_tree,
            &pr_paths,
            &policy,
            profile_hash,
        )
        .await
        .expect("conflict must return Ok(None), never Err");
        assert!(conflict_res.is_none());

        // 3. Error fallback (`is_ancestor` fails on bogus non-repo dir) -> Ok(None), never Err!
        let missing_dir = tmp.path().join("does-not-exist");
        let git_err_res = try_carry_verification_receipt_with(
            &git,
            &db,
            &e,
            &missing_dir,
            &old_base,
            &latest_base,
            &pr_head,
            &pre_rebase_tree,
            &actual_tree,
            &pr_paths,
            &policy,
            profile_hash,
        )
        .await
        .expect("is_ancestor error must fall back to Ok(None), never Err");
        assert!(git_err_res.is_none());

        // 4. Error fallback (DB writer closed -> receipt lookup fails) -> Ok(None), never Err!
        writer_cancel.cancel();
        let _ = writer_handle.await;
        let db_err_res = try_carry_verification_receipt_with(
            &git,
            &db,
            &e,
            &repo,
            &old_base,
            &latest_base,
            &pr_head,
            &pre_rebase_tree,
            &actual_tree,
            &pr_paths,
            &policy,
            profile_hash,
        )
        .await
        .expect("DB lookup error must fall back to Ok(None), never Err");
        assert!(db_err_res.is_none());
    }

    #[test]
    fn extract_prior_review_context_collects_findings_and_assumptions_and_deduplicates() {
        let rev_round = json!({
            "from_attempt": 1,
            "from_head": "1111111111111111111111111111111111111111",
            "findings": [
                {
                    "severity": "blocker",
                    "file": "src/lib.rs",
                    "line": 12,
                    "summary": "Use checked_mul to prevent integer overflow."
                },
                {
                    "severity": "blocker",
                    "file": "src/lib.rs",
                    "line": 12,
                    "summary": "Use checked_mul to prevent integer overflow."
                }
            ]
        })
        .to_string();
        let pass_round = json!({
            "coder": {
                "assumptions": [
                    {
                        "file": "src/lib.rs",
                        "line": 12,
                        "decision": "Return 0 on i32 multiplication overflow",
                        "basis": "Avoid panic on extreme inputs",
                        "impact": "Callers receive 0 instead of panicking",
                        "confidence": "high",
                        "reversibility": "easy"
                    }
                ]
            },
            "verdict": {
                "verdict": "pass",
                "findings": [
                    {
                        "severity": "minor",
                        "file": "src/lib.rs",
                        "line": 4,
                        "summary": "Keep wrapping_add semantics documented."
                    }
                ],
                "assumptions": [
                    {
                        "file": "src/lib.rs",
                        "line": 12,
                        "decision": "Overflow saturates to zero rather than erroring",
                        "basis": "Matches existing arithmetic helper style",
                        "impact": "Callers cannot distinguish zero from overflow",
                        "confidence": "medium",
                        "reversibility": "easy"
                    }
                ]
            }
        })
        .to_string();

        let (findings, assumptions) = extract_prior_review_context(&[
            ("review".to_owned(), pass_round),
            ("review_revision".to_owned(), rev_round),
        ]);
        assert_eq!(findings.len(), 2);
        assert!(findings[0].contains("Keep wrapping_add semantics documented."));
        assert!(findings[1].contains("checked_mul"));
        assert_eq!(assumptions.len(), 2);
        assert!(assumptions
            .iter()
            .any(|a| a.contains("[reviewer]") && a.contains("Overflow saturates to zero")));
        assert!(assumptions.iter().any(
            |a| a.contains("[coder]") && a.contains("Return 0 on i32 multiplication overflow")
        ));
    }

    #[test]
    fn dequeued_reconcile_throttle_bounds_entries_and_prunes_expired() {
        let mut throttle = DequeuedReconcileThrottle::new(3);
        let t0 = Instant::now();
        let cooldown = Duration::from_secs(60);

        assert!(throttle.allow_and_record(1, t0, cooldown));
        assert!(!throttle.allow_and_record(1, t0 + Duration::from_secs(10), cooldown));
        assert!(throttle.allow_and_record(2, t0 + Duration::from_secs(1), cooldown));
        assert!(throttle.allow_and_record(3, t0 + Duration::from_secs(2), cooldown));
        assert_eq!(throttle.entries.len(), 3);

        // Inserting a 4th entry evicts the oldest entry (1) while keeping 2 and 3 throttled.
        assert!(throttle.allow_and_record(4, t0 + Duration::from_secs(3), cooldown));
        assert_eq!(throttle.entries.len(), 3);
        assert!(!throttle.allow_and_record(2, t0 + Duration::from_secs(10), cooldown));
        assert!(!throttle.allow_and_record(3, t0 + Duration::from_secs(10), cooldown));
        assert!(throttle.allow_and_record(1, t0 + Duration::from_secs(10), cooldown));

        // After cooldown elapses, expired entries prune cleanly and are allowed again.
        assert!(throttle.allow_and_record(2, t0 + Duration::from_secs(120), cooldown));
        assert_eq!(throttle.entries.len(), 1);
    }

    #[tokio::test]
    async fn dequeued_reconcile_throttle_uses_per_entry_monotonic_admission_time() {
        use order_up_adapters::github::LandingChecksSummary;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Mutex;

        let mut throttle = DequeuedReconcileThrottle::new(2);
        let base_instant = Instant::now();
        let clock_secs = Arc::new(AtomicU64::new(0));
        let cooldown = Duration::from_secs(60);

        let registry = ProjectRegistry::from_toml_str(
            r#"
version = 2
[targets.demo]
name = "Demo"
repository = "o/r"
branch = "main"
project = "DEMO"
deployment = "None"
"#,
        )
        .unwrap();

        // Use a recent timestamp within DEQUEUED_RECONCILE_MAX_AGE_SECS.
        let recent_ts = (OffsetDateTime::now_utc() - time::Duration::seconds(300))
            .format(&Rfc3339)
            .unwrap();
        let mk_recent = |id: i64, pr_number: u64| {
            let mut e = entry(pr_number, None);
            e.id = id;
            e.state = LandQueueState::Dequeued;
            e.target_id = "demo".to_owned();
            e.updated_at = recent_ts.clone();
            e
        };

        let open_pr = |number: u64| LandingPrInfo {
            url: format!("https://github.com/o/r/pull/{number}"),
            number,
            state: PullRequestState::Open,
            is_draft: false,
            is_cross_repository: Some(false),
            head_ref_name: "branch".to_owned(),
            base_ref_name: "main".to_owned(),
            head_ref_oid: "abc".to_owned(),
            mergeable: "MERGEABLE".to_owned(),
            merge_state_status: "CLEAN".to_owned(),
            review_decision: order_up_adapters::github::LandingReviewDecision::NoneRequired,
            checks: LandingChecksSummary::default(),
            changed_files: None,
            additions: None,
            deletions: None,
            files: Vec::new(),
            files_truncated: false,
            all_commits_signed: None,
            unresolved_review_threads: None,
            squash_commit_body: None,
        };

        let inspected = Arc::new(Mutex::new(Vec::<u64>::new()));

        // Pass 1 starts at t=0s with [entry 1, entry 3]. Inspecting PR #101 takes 70s,
        // so entry 3 is sampled at t=70s (pruning expired entry 1 at t=0s).
        let clock_a = Arc::clone(&clock_secs);
        let clock_a_inspect = Arc::clone(&clock_secs);
        let inspected_a = Arc::clone(&inspected);
        reconcile_dequeued_entries_loop(
            vec![mk_recent(1, 101), mk_recent(3, 103)],
            &registry,
            CancellationToken::new(),
            0,
            cooldown,
            Some(&mut throttle),
            move || base_instant + Duration::from_secs(clock_a.load(Ordering::Acquire)),
            move |_repo, pr| {
                let inspected = Arc::clone(&inspected_a);
                let clock = Arc::clone(&clock_a_inspect);
                async move {
                    inspected.lock().unwrap().push(pr);
                    if pr == 101 {
                        clock.store(70, Ordering::Release);
                    }
                    Ok(open_pr(pr))
                }
            },
            |_, _, _, _| async { false },
        )
        .await;

        assert_eq!(
            throttle.entries.get(&3).copied(),
            Some(base_instant + Duration::from_secs(70)),
            "Pass 1 must sample current clock time per entry for entry 3"
        );
        assert!(
            !throttle.entries.contains_key(&1),
            "expired entry 1 must be pruned when entry 3 is recorded at t=70s"
        );

        // Pass 2 at t=75s admits entry 2 while keeping live entry 3 throttled.
        clock_secs.store(75, Ordering::Release);
        let clock_b = Arc::clone(&clock_secs);
        let inspected_b = Arc::clone(&inspected);
        reconcile_dequeued_entries_loop(
            vec![mk_recent(2, 102), mk_recent(3, 103)],
            &registry,
            CancellationToken::new(),
            0,
            cooldown,
            Some(&mut throttle),
            move || base_instant + Duration::from_secs(clock_b.load(Ordering::Acquire)),
            move |_repo, pr| {
                let inspected = Arc::clone(&inspected_b);
                async move {
                    inspected.lock().unwrap().push(pr);
                    Ok(open_pr(pr))
                }
            },
            |_, _, _, _| async { false },
        )
        .await;

        // Pass 3 at t=80s keeps live entry 2 throttled (no redundant GitHub inspect).
        clock_secs.store(80, Ordering::Release);
        let clock_c = Arc::clone(&clock_secs);
        let inspected_c = Arc::clone(&inspected);
        reconcile_dequeued_entries_loop(
            vec![mk_recent(2, 102)],
            &registry,
            CancellationToken::new(),
            0,
            cooldown,
            Some(&mut throttle),
            move || base_instant + Duration::from_secs(clock_c.load(Ordering::Acquire)),
            move |_repo, pr| {
                let inspected = Arc::clone(&inspected_c);
                async move {
                    inspected.lock().unwrap().push(pr);
                    Ok(open_pr(pr))
                }
            },
            |_, _, _, _| async { false },
        )
        .await;

        assert_eq!(
            *inspected.lock().unwrap(),
            vec![101, 103, 102],
            "live entries 2 and 3 must remain throttled across subsequent passes"
        );
    }

    #[test]
    fn batch_waiting_receipt_identity_rejects_mismatched_batch_id_and_verified_head() {
        let entry = LandQueueEntry {
            id: 99,
            target_id: "demo".to_owned(),
            repository: "owner/repo".to_owned(),
            pr_number: 42,
            pr_url: "https://github.com/owner/repo/pull/42".to_owned(),
            branch: "feat/x".to_owned(),
            base_branch: "main".to_owned(),
            queued_head: "1111111111111111111111111111111111111111".to_owned(),
            rebased_head: Some("2222222222222222222222222222222222222222".to_owned()),
            patch_id: None,
            run_id: None,
            state: LandQueueState::WaitingChecks,
            reason: String::new(),
            failing_checks: Vec::new(),
            failure_card: None,
            batch_id: Some("batch-7".to_owned()),
            queued_by: "test".to_owned(),
            queued_at: "2026-01-01T00:00:00+00:00".to_owned(),
            updated_at: "2026-01-01T00:00:00+00:00".to_owned(),
            depends_on_pr: None,
            stack_base: None,
        };
        let valid_tree = "a".repeat(40);
        let push_head = "2222222222222222222222222222222222222222";
        let stale_stacked_head = "9999999999999999999999999999999999999999";
        let good = BatchWaitingReceipt {
            expected_base_tree: valid_tree.clone(),
            policy_hash: "pol-1".to_owned(),
            batch_id: "batch-7".to_owned(),
            verified_head: Some(push_head.to_owned()),
        };
        assert_eq!(
            validate_batch_receipt_identity(&good, &entry, push_head),
            Some(push_head.to_owned())
        );

        // When a preceding squash/merge causes push_head != member.rebased_head, a receipt
        // bound to the stale stacked head must fail closed while the receipt bound to push_head passes.
        let stale_stacked_receipt = BatchWaitingReceipt {
            verified_head: Some(stale_stacked_head.to_owned()),
            ..good.clone()
        };
        assert_eq!(
            validate_batch_receipt_identity(&stale_stacked_receipt, &entry, push_head),
            None
        );

        // Legacy receipt missing `verified_head` must fail closed (never substitute expected_head).
        let legacy_no_head = BatchWaitingReceipt {
            verified_head: None,
            ..good.clone()
        };
        assert_eq!(
            validate_batch_receipt_identity(&legacy_no_head, &entry, push_head),
            None
        );

        // Entry with `batch_id: None` must fail closed against a batch receipt.
        let non_batch_entry = LandQueueEntry {
            batch_id: None,
            ..entry.clone()
        };
        assert_eq!(
            validate_batch_receipt_identity(&good, &non_batch_entry, push_head),
            None
        );

        let wrong_batch = BatchWaitingReceipt {
            batch_id: "batch-8".to_owned(),
            ..good.clone()
        };
        assert_eq!(
            validate_batch_receipt_identity(&wrong_batch, &entry, push_head),
            None
        );

        let wrong_head = BatchWaitingReceipt {
            verified_head: Some("3333333333333333333333333333333333333333".to_owned()),
            ..good
        };
        assert_eq!(
            validate_batch_receipt_identity(&wrong_head, &entry, push_head),
            None
        );
    }

    #[test]
    fn interrupted_merging_recovery_rejects_wrong_head_or_wrong_base_external_merge() {
        let merging_entry = LandQueueEntry {
            id: 101,
            target_id: "demo".to_owned(),
            repository: "owner/repo".to_owned(),
            pr_number: 55,
            pr_url: "https://github.com/owner/repo/pull/55".to_owned(),
            branch: "feat/y".to_owned(),
            base_branch: "main".to_owned(),
            queued_head: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
            rebased_head: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned()),
            patch_id: None,
            run_id: None,
            state: LandQueueState::Merging,
            reason: String::new(),
            failing_checks: Vec::new(),
            failure_card: None,
            batch_id: None,
            queued_by: "test".to_owned(),
            queued_at: "2026-01-01T00:00:00+00:00".to_owned(),
            updated_at: "2026-01-01T00:00:00+00:00".to_owned(),
            depends_on_pr: None,
            stack_base: None,
        };

        // Exact verified head + target base branch confirms target landing.
        assert_eq!(
            classify_interrupted_merged_pr(
                &merging_entry,
                "main",
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "main"
            ),
            InterruptedMergeRecovery::ConfirmedTargetLanding
        );

        // Wrong head SHA must NOT settle as ConfirmedTargetLanding.
        assert_eq!(
            classify_interrupted_merged_pr(
                &merging_entry,
                "main",
                "cccccccccccccccccccccccccccccccccccccccc",
                "main"
            ),
            InterruptedMergeRecovery::ExternalMismatch {
                expected_head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
                expected_base_branch: "main".to_owned(),
                observed_head: "cccccccccccccccccccccccccccccccccccccccc".to_owned(),
                observed_base_branch: "main".to_owned(),
            }
        );

        // Wrong base branch must NOT settle as ConfirmedTargetLanding.
        assert_eq!(
            classify_interrupted_merged_pr(
                &merging_entry,
                "main",
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "release/v2"
            ),
            InterruptedMergeRecovery::ExternalMismatch {
                expected_head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
                expected_base_branch: "main".to_owned(),
                observed_head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
                observed_base_branch: "release/v2".to_owned(),
            }
        );
    }

    #[test]
    fn skill_pr_urls_agree_with_the_github_adapter_at_the_identity_boundary() {
        for url in [
            "https://github.com/O/r/pull/42",
            "https://github.com/o/R/pull/42/",
            "https://github.com/A-b/C_d.e/pull/18446744073709551615",
            "https://github.com/o/r/pull/18446744073709551616",
            "https://github.com/o/r/pull/0",
            "https://github.com/o/r/pull/042",
            "https://github.com/o/r/pull/42//",
            "https://github.com/o/r/pull/42?tab=files",
            "https://github.com/o/r/pull/42#files",
            "https://github.com/./r/pull/42",
            "https://github.com/o/../pull/42",
            "https://github.com/o/r/pulls/42",
            "https://github.com/o/r/-/merge_requests/42",
            "http://github.com/o/r/pull/42",
            "https://GitHub.com/o/r/pull/42",
            " https://github.com/o/r/pull/42",
        ] {
            let typed = PrRef::parse_github_pr(url)
                .map(|pr| (pr.repo().path().as_str().to_owned(), pr.number()));
            assert_eq!(
                typed,
                order_up_adapters::github::parse_pr_url(url).ok(),
                "{url}"
            );
        }
    }

    #[test]
    fn skill_pr_live_identity_requires_the_queued_number_and_configured_repository() {
        let registry = ProjectRegistry::from_toml_str(
            r#"
version = 2
[targets.demo]
name = "Demo"
repository = "O/r"
branch = "main"
project = "DEMO"
deployment = "None"
"#,
        )
        .unwrap();
        let profile = &registry.targets["demo"];
        let queued = entry(42, None);
        let mut live = LandingPrInfo {
            url: "https://github.com/o/R/pull/42/".into(),
            number: 42,
            state: PullRequestState::Open,
            is_draft: false,
            is_cross_repository: Some(false),
            head_ref_name: queued.branch.clone(),
            base_ref_name: profile.branch.clone(),
            head_ref_oid: queued.queued_head.clone(),
            mergeable: "MERGEABLE".into(),
            merge_state_status: "CLEAN".into(),
            review_decision: order_up_adapters::github::LandingReviewDecision::NoneRequired,
            checks: Default::default(),
            changed_files: None,
            additions: None,
            deletions: None,
            files: Vec::new(),
            files_truncated: false,
            all_commits_signed: None,
            unresolved_review_threads: None,
            squash_commit_body: None,
        };
        assert!(live_pr_identity_matches(&live, profile, &queued));
        live.review_decision = order_up_adapters::github::LandingReviewDecision::Approved;
        assert!(live_pr_identity_matches(&live, profile, &queued));
        live.review_decision = order_up_adapters::github::LandingReviewDecision::Invalid;
        assert!(
            !live_pr_identity_matches(&live, profile, &queued),
            "invalid review decision must fail live PR identity check"
        );
        live.review_decision = order_up_adapters::github::LandingReviewDecision::NoneRequired;
        // Keep the separate metadata number unchanged so it cannot mask a URL mismatch.
        for url in [
            "https://github.com/o/r/pull/43",
            "https://github.com/o/other/pull/42",
            "https://github.com/other/r/pull/42",
            "https://github.com/o/r/pull/042",
            "https://github.com/o/r/pull/42//",
            "not a URL",
        ] {
            live.url = url.into();
            assert!(!live_pr_identity_matches(&live, profile, &queued), "{url}");
        }
    }

    #[test]
    fn skill_consolidate_singleton_guard_rejects_batch_speculative_stack_and_policy_review() {
        let base_entry = LandQueueEntry {
            id: 42,
            target_id: "demo".to_owned(),
            repository: "owner/repo".to_owned(),
            pr_number: 274,
            pr_url: "https://github.com/owner/repo/pull/274".to_owned(),
            branch: "order-up/skills-01".to_owned(),
            base_branch: "main".to_owned(),
            queued_head: "a".repeat(40),
            rebased_head: None,
            patch_id: None,
            run_id: Some("run-1".to_owned()),
            state: LandQueueState::Verifying,
            reason: String::new(),
            failing_checks: Vec::new(),
            failure_card: None,
            batch_id: None,
            queued_by: "owner".to_owned(),
            queued_at: "2026-01-01T00:00:00+00:00".to_owned(),
            updated_at: "2026-01-01T00:00:00+00:00".to_owned(),
            depends_on_pr: None,
            stack_base: None,
        };
        assert!(is_singleton_non_stacked_verification(
            &base_entry,
            &[42],
            CancelWatchMode::AllTerminal,
            false,
        ));
        assert!(!is_singleton_non_stacked_verification(
            &base_entry,
            &[42, 43],
            CancelWatchMode::AllTerminal,
            false,
        ));
        assert!(!is_singleton_non_stacked_verification(
            &base_entry,
            &[42],
            CancelWatchMode::AnyTerminal,
            false,
        ));
        assert!(!is_singleton_non_stacked_verification(
            &base_entry,
            &[42],
            CancelWatchMode::AllTerminal,
            true,
        ));
        let batched = LandQueueEntry {
            batch_id: Some("b1".to_owned()),
            ..base_entry.clone()
        };
        assert!(!is_singleton_non_stacked_verification(
            &batched,
            &[42],
            CancelWatchMode::AllTerminal,
            false,
        ));
        let stacked_dep = LandQueueEntry {
            depends_on_pr: Some(273),
            ..base_entry.clone()
        };
        assert!(!is_singleton_non_stacked_verification(
            &stacked_dep,
            &[42],
            CancelWatchMode::AllTerminal,
            false,
        ));
        let stacked_base = LandQueueEntry {
            stack_base: Some("b".repeat(40)),
            ..base_entry
        };
        assert!(!is_singleton_non_stacked_verification(
            &stacked_base,
            &[42],
            CancelWatchMode::AllTerminal,
            false,
        ));
    }

    #[test]
    fn check_skill_published_head_enforces_null_only_fallback_and_rejects_malformed_or_drifted() {
        let h0 = "a".repeat(40);
        let h1 = "b".repeat(40);
        let other = "c".repeat(40);

        // Absent (`None`) `published_head`: valid ONLY when valid 40-hex `run_head == queued_head`.
        assert_eq!(
            check_skill_published_head(None, &h0, &h0, &[&h1, &h0]),
            SkillPublishedHeadCheck::Valid
        );
        assert_eq!(
            check_skill_published_head(None, &h0, &h1, &[&h1, &h0]),
            SkillPublishedHeadCheck::InitialHeadMismatch
        );
        assert_eq!(
            check_skill_published_head(None, "not-a-sha", "not-a-sha", &[]),
            SkillPublishedHeadCheck::InitialHeadMismatch
        );

        // Explicit malformed (`Some("")`, `Some("bad")`): NEVER fall back to `run_head`.
        assert_eq!(
            check_skill_published_head(Some(""), &h0, &h0, &[&h0]),
            SkillPublishedHeadCheck::MalformedExplicit
        );
        assert_eq!(
            check_skill_published_head(Some("not-a-40-hex-sha"), &h0, &h0, &[&h0]),
            SkillPublishedHeadCheck::MalformedExplicit
        );

        // Explicit drifted 40-hex: NEVER fall back to `run_head`.
        assert_eq!(
            check_skill_published_head(Some(&other), &h0, &h0, &[&h1, &h0]),
            SkillPublishedHeadCheck::Drifted
        );

        // Explicit valid controller-tracked head: Valid.
        assert_eq!(
            check_skill_published_head(Some(&h1), &h0, &h0, &[&h1, &h0]),
            SkillPublishedHeadCheck::Valid
        );
    }

    #[test]
    fn should_use_github_update_branch_checks_signing_bounds_and_merge_method() {
        let profile_with =
            |bounds_enabled: bool, require_signed: bool, merge_method: Option<MergeMethod>| {
                TargetProfile {
                    name: "Demo".into(),
                    project: "DEMO".into(),
                    repository: "acme/demo".into(),
                    branch: "main".into(),
                    status_context: None,
                    deployment: "Manual".into(),
                    manifest: None,
                    signoff: false,
                    merge_method,
                    merge: order_up_core::git_queue::MergePolicy {
                        auto_bounds: Some(order_up_core::git_queue::AutoMergeBounds {
                            enabled: bounds_enabled,
                            require_signed_commits: require_signed,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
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
            };

        // Unsigned controller + require_signed_commits + Squash/Merge => true.
        assert!(should_use_github_update_branch(
            false,
            None,
            &profile_with(true, true, None)
        ));
        assert!(should_use_github_update_branch(
            false,
            None,
            &profile_with(true, true, Some(MergeMethod::Squash))
        ));
        assert!(should_use_github_update_branch(
            false,
            None,
            &profile_with(true, true, Some(MergeMethod::Merge))
        ));
        // Rebase merge method => false.
        assert!(!should_use_github_update_branch(
            false,
            None,
            &profile_with(true, true, Some(MergeMethod::Rebase))
        ));
        // require_signed_commits disabled or auto_bounds disabled => false.
        assert!(!should_use_github_update_branch(
            false,
            None,
            &profile_with(true, false, Some(MergeMethod::Squash))
        ));
        assert!(!should_use_github_update_branch(
            false,
            None,
            &profile_with(false, true, Some(MergeMethod::Squash))
        ));
        // Controller has local signing configured => false.
        assert!(!should_use_github_update_branch(
            true,
            None,
            &profile_with(true, true, Some(MergeMethod::Squash))
        ));
        assert!(!should_use_github_update_branch(
            false,
            Some(Path::new("/etc/order-up/signing.key")),
            &profile_with(true, true, Some(MergeMethod::Squash))
        ));
    }
}
