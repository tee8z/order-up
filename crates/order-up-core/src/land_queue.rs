//! Logical change identity (`git patch-id --stable`) and per-repository Land Queue
//! domain types, review carry-forward rules, and small-batch bisection helpers.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// Lifecycle state of one entry in `land_queue`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LandQueueState {
    Queued,
    Rebasing,
    Verifying,
    WaitingChecks,
    Merging,
    /// Stack child waiting on its parent PR (`depends_on_pr`).
    Blocked,
    Merged,
    Dequeued,
    Cancelled,
}

impl LandQueueState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Rebasing => "rebasing",
            Self::Verifying => "verifying",
            Self::WaitingChecks => "waiting_checks",
            Self::Merging => "merging",
            Self::Blocked => "blocked",
            Self::Merged => "merged",
            Self::Dequeued => "dequeued",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "queued" => Some(Self::Queued),
            "rebasing" => Some(Self::Rebasing),
            "verifying" => Some(Self::Verifying),
            "waiting_checks" => Some(Self::WaitingChecks),
            "merging" => Some(Self::Merging),
            "blocked" => Some(Self::Blocked),
            "merged" => Some(Self::Merged),
            "dequeued" => Some(Self::Dequeued),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }

    pub fn is_active(&self) -> bool {
        matches!(
            self,
            Self::Queued
                | Self::Rebasing
                | Self::Verifying
                | Self::WaitingChecks
                | Self::Merging
                | Self::Blocked
        )
    }

    /// States where `order-up-server` owns an in-flight rebase, local verification,
    /// or GitHub merge operation that blocks an auto-deploy restart.
    pub const DEPLOY_BLOCKING: [Self; 3] = [Self::Rebasing, Self::Verifying, Self::Merging];

    pub fn blocks_deploy(self) -> bool {
        matches!(self, Self::Rebasing | Self::Verifying | Self::Merging)
    }
}

/// Active state string constants for SQL filters.
pub const ACTIVE_LAND_STATES: &[&str] = &[
    "queued",
    "rebasing",
    "verifying",
    "waiting_checks",
    "merging",
    "blocked",
];

/// Persisted row in `land_queue`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LandQueueEntry {
    pub id: i64,
    pub repository: String,
    pub target_id: String,
    pub pr_number: u64,
    pub pr_url: String,
    pub branch: String,
    pub base_branch: String,
    pub queued_head: String,
    pub rebased_head: Option<String>,
    pub patch_id: Option<String>,
    pub run_id: Option<String>,
    pub state: LandQueueState,
    pub reason: String,
    pub failing_checks: Vec<String>,
    /// Structured failure card recorded when the entry was dequeued (absent on older rows).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_card: Option<FailureCard>,
    pub batch_id: Option<String>,
    pub queued_by: String,
    pub queued_at: String,
    pub updated_at: String,
    /// Parent PR number when this entry is a stack child.
    #[serde(default)]
    pub depends_on_pr: Option<u64>,
    /// Parent head the child was stacked on; rebase replays `stack_base..head`.
    #[serde(default)]
    pub stack_base: Option<String>,
}

/// Recorded logical change identity for a packaged run candidate (`change_identities`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeIdentityRecord {
    pub run_id: String,
    pub attempt: i64,
    pub head: String,
    pub base: String,
    pub patch_id: String,
    pub changed_paths: Vec<String>,
    pub review_passed: bool,
    pub review_detail: Option<String>,
    pub recorded_at: String,
}

/// Shared dependency/manifest files whose modification on `main` invalidates
/// automatic review carry-forward even when a PR's own diff is unchanged.
const GLOBAL_IMPACT_FILES: &[&str] = &[
    "Cargo.toml",
    "Cargo.lock",
    "flake.nix",
    "flake.lock",
    "rust-toolchain.toml",
    ".order-up.toml",
    ".orderup.toml",
    ".kitchen.toml",
    "package.json",
    "package-lock.json",
];

fn is_global_impact_path(path: &str) -> bool {
    let trimmed = path.trim_start_matches("./");
    GLOBAL_IMPACT_FILES.iter().any(|g| {
        trimmed == *g
            || trimmed
                .strip_suffix(*g)
                .is_some_and(|prefix| prefix.ends_with('/'))
    })
}

/// Conservative check for whether a passing independent AI review can be carried
/// forward across a clean rebase onto a newer base commit.
///
/// Requires:
/// 1. Exact same non-empty `git patch-id --stable`.
/// 2. Non-empty candidate changed path set.
/// 3. Zero overlap between candidate paths and paths touched on `main` between
///    `prior_base..current_base`.
/// 4. No workspace/dependency/policy manifest changes in `intervening_base_paths`.
///
/// Verification (building and testing against the new `base`) still ALWAYS runs;
/// only redundant cross-model review is avoided when the logical diff is unchanged.
pub fn can_carry_forward_review(
    prior_patch_id: &str,
    current_patch_id: &str,
    candidate_paths: &[String],
    intervening_base_paths: &[String],
) -> bool {
    if prior_patch_id.len() != 40
        || prior_patch_id != current_patch_id
        || !prior_patch_id
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return false;
    }
    if candidate_paths.is_empty() {
        return false;
    }
    if intervening_base_paths
        .iter()
        .any(|p| is_global_impact_path(p))
    {
        return false;
    }
    let cand_set: BTreeSet<&str> = candidate_paths.iter().map(String::as_str).collect();
    !intervening_base_paths
        .iter()
        .any(|p| cand_set.contains(p.as_str()))
}

/// Live GitHub state of a stack parent PR (core stays free of adapter types).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParentPrState {
    Open,
    Merged,
    Closed,
    /// GitHub could not be consulted; never acted on by itself.
    Unknown,
}

/// Decision for one `blocked` stack child given its parent's current status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StackDecision {
    /// Keep waiting; `reason` explains what the parent is doing.
    Wait { reason: String },
    /// Parent merged: retarget to the default branch and move to `queued`.
    Resume,
    /// Parent was cancelled/closed: the child can never land as stacked.
    Dequeue { reason: String },
}

/// Pure stack state transition for a `blocked` child.
///
/// `parent_merged_into_target` is false when the parent merged into a branch other than
/// the configured default (its commits then never reached the base).
///
/// `parent_queue` is the state of the parent's most recent land-queue entry (if any)
/// and `parent_pr` the live GitHub PR state.
///
/// - Parent merged (queue or GitHub) -> `Resume`.
/// - Parent closed unmerged on GitHub, or its latest entry was `Cancelled` -> `Dequeue`.
/// - Otherwise `Wait`: a parent that is merely `dequeued` (or not queued at all) keeps
///   the child `blocked` so a re-queued parent resumes it.
pub fn decide_blocked_child(
    parent_pr_number: u64,
    parent_queue: Option<LandQueueState>,
    parent_pr: ParentPrState,
    parent_merged_into_target: bool,
) -> StackDecision {
    if parent_queue == Some(LandQueueState::Merged) || parent_pr == ParentPrState::Merged {
        if !parent_merged_into_target {
            return StackDecision::Dequeue {
                reason: format!(
                    "Parent PR #{parent_pr_number} merged into a branch other than the configured base; its commits never landed on the base, so this PR cannot resume."
                ),
            };
        }
        return StackDecision::Resume;
    }
    if parent_pr == ParentPrState::Closed {
        return StackDecision::Dequeue {
            reason: format!("Parent PR #{parent_pr_number} was closed without merging."),
        };
    }
    if parent_queue == Some(LandQueueState::Cancelled) {
        return StackDecision::Dequeue {
            reason: format!("Parent PR #{parent_pr_number} was cancelled in the land queue."),
        };
    }
    let reason = match parent_queue {
        Some(s) if s.is_active() => {
            format!("Blocked on parent PR #{parent_pr_number} ({}).", s.as_str())
        }
        Some(_) => format!(
            "Blocked: parent PR #{parent_pr_number} was dequeued; re-queue it to resume this PR."
        ),
        None => format!(
            "Blocked: parent PR #{parent_pr_number} is not queued; queue it to resume this PR."
        ),
    };
    StackDecision::Wait { reason }
}

/// Whether a PR whose base is not the default branch may be queued as a stack child.
/// `Some(parent)` is the open PR whose head branch equals the PR's base.
pub fn stack_parent_for_enqueue(
    base_ref: &str,
    default_branch: &str,
    explicit_after: Option<u64>,
    detected_parent: Option<u64>,
    self_pr: u64,
) -> Result<Option<u64>, String> {
    if let Some(after) = explicit_after {
        if after == self_pr {
            return Err("A PR cannot depend on itself.".to_owned());
        }
        return Ok(Some(after));
    }
    if base_ref == default_branch {
        return Ok(None);
    }
    match detected_parent {
        Some(p) if p == self_pr => Err("A PR cannot depend on itself.".to_owned()),
        Some(p) => Ok(Some(p)),
        None => Err(format!(
            "targets `{base_ref}` instead of configured base branch `{default_branch}`, and no open PR has `{base_ref}` as its head branch"
        )),
    }
}

/// True when making `child` depend on `parent` would create a cycle, given the existing
/// `(child, parent)` dependency edges.
pub fn would_create_stack_cycle(edges: &[(u64, u64)], child: u64, parent: u64) -> bool {
    let mut cur = parent;
    for _ in 0..=edges.len() {
        if cur == child {
            return true;
        }
        match edges.iter().find(|(c, _)| *c == cur) {
            Some((_, p)) => cur = *p,
            None => return false,
        }
    }
    true
}

/// Select the next batch of consecutive `queued` entries targeting the same
/// `(repository, base_branch)`, capped to `max_batch_size.max(1)` (no upper ceiling).
pub fn plan_land_batch(queued: &[LandQueueEntry], max_batch_size: usize) -> Vec<usize> {
    let cap = max_batch_size.max(1);
    let Some(first_idx) = queued
        .iter()
        .position(|e| e.state == LandQueueState::Queued)
    else {
        return Vec::new();
    };
    let first = &queued[first_idx];
    let mut batch = vec![first_idx];
    if cap == 1 {
        return batch;
    }
    for (idx, entry) in queued.iter().enumerate().skip(first_idx + 1) {
        if batch.len() >= cap {
            break;
        }
        if entry.state == LandQueueState::Queued
            && entry.repository.eq_ignore_ascii_case(&first.repository)
            && entry.base_branch == first.base_branch
        {
            batch.push(idx);
        }
    }
    batch
}

/// Upper bound for `land_coalesce_secs`.
pub const MAX_COALESCE_SECS: u64 = 120;

/// Default automatic retries on transient Land Queue execution errors before dequeue.
pub const DEFAULT_EXEC_ERROR_RETRIES: u32 = 2;

/// Upper bound for `land_exec_error_retries`.
pub const MAX_EXEC_ERROR_RETRIES: u32 = 5;

/// Default bounded automatic conflict-resolution attempts per controller-owned PR
/// when The Pass hits a direct textual rebase conflict against the base branch.
pub const DEFAULT_CONFLICT_RECOVERIES: u32 = 1;

/// Upper bound for `land_conflict_recoveries`.
pub const MAX_CONFLICT_RECOVERIES: u32 = 2;

/// Decision for a transient execution/infrastructure error during single-entry
/// landing or speculative receipt promotion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecErrorDecision {
    /// Return the entry to `queued` for automatic retry on a later tick.
    Requeue {
        /// Consecutive transient execution errors recorded on this head (1-based).
        attempt: u32,
        /// Total attempts allowed before dequeue (`1 + max_retries`).
        max_attempts: u32,
    },
    /// Retry budget exhausted: dequeue with a structured failure card.
    Dequeue {
        /// Automatic retries already spent before this dequeue.
        retries_spent: u32,
    },
}

/// Decide whether a transient Land Queue execution error should requeue or dequeue.
///
/// `prior_errors` is the number of consecutive execution errors already recorded
/// on this entry's head (`0` on the first error). `max_retries` is clamped to
/// `0..=MAX_EXEC_ERROR_RETRIES`. When `max_retries == 0`, the first error dequeues
/// immediately; otherwise up to `max_retries` automatic requeues occur before the
/// `(max_retries + 1)`-th consecutive error dequeues with `retries_spent == prior_errors`.
pub fn decide_exec_error_retry(prior_errors: u32, max_retries: u32) -> ExecErrorDecision {
    let cap = max_retries.min(MAX_EXEC_ERROR_RETRIES);
    if prior_errors < cap {
        ExecErrorDecision::Requeue {
            attempt: prior_errors + 1,
            max_attempts: cap + 1,
        }
    } else {
        ExecErrorDecision::Dequeue {
            retries_spent: prior_errors,
        }
    }
}

/// Outcome of [`coalesce_decision`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoalesceDecision {
    /// Start the batch now.
    Proceed,
    /// Hold the batch; at most `remaining_secs` more seconds of waiting.
    Wait { remaining_secs: u64 },
}

/// Decide whether to hold a short batch so near-simultaneous queue adds can join it.
///
/// Waits only when batching is enabled (`max_batch_size >= 2`), coalescing is on
/// (`window_secs > 0`, clamped to [`MAX_COALESCE_SECS`]) and the planned batch is not
/// full. The deadline is `oldest queued_at + window`, so no entry ever waits longer than
/// the window (starvation guard). A head entry that already passed a batch (queued with a
/// `batch_id`) is never held again. Unparseable timestamps fail open (`Proceed`).
pub fn coalesce_decision(
    queued: &[LandQueueEntry],
    max_batch_size: usize,
    window_secs: u64,
    now: OffsetDateTime,
) -> CoalesceDecision {
    let cap = max_batch_size.max(1);
    let window = window_secs.min(MAX_COALESCE_SECS);
    if cap < 2 || window == 0 {
        return CoalesceDecision::Proceed;
    }
    let batch = plan_land_batch(queued, cap);
    if batch.is_empty() || batch.len() >= cap {
        return CoalesceDecision::Proceed;
    }
    // A queued entry that still carries a batch id already passed a batch: never hold it again.
    // Stack children are serial-only and can never be joined by later arrivals.
    let head = &queued[batch[0]];
    if head.batch_id.is_some() || head.stack_base.is_some() || head.depends_on_pr.is_some() {
        return CoalesceDecision::Proceed;
    }
    let mut oldest: Option<OffsetDateTime> = None;
    for idx in batch {
        let Ok(t) = OffsetDateTime::parse(queued[idx].queued_at.trim(), &Rfc3339) else {
            return CoalesceDecision::Proceed;
        };
        oldest = Some(oldest.map_or(t, |o| o.min(t)));
    }
    let Some(oldest) = oldest else {
        return CoalesceDecision::Proceed;
    };
    let waited = (now - oldest).whole_seconds().max(0) as u64;
    if waited >= window {
        CoalesceDecision::Proceed
    } else {
        CoalesceDecision::Wait {
            remaining_secs: window - waited,
        }
    }
}

/// Split a failing batch of length `>= 2` into two non-empty halves for bisection.
pub fn bisect_batch<T: Clone>(batch: &[T]) -> Option<(Vec<T>, Vec<T>)> {
    if batch.len() < 2 {
        return None;
    }
    let mid = batch.len() / 2;
    Some((batch[..mid].to_vec(), batch[mid..].to_vec()))
}

/// Outcome of [`plan_culprit`] for a failed multi-PR batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CulpritPlan {
    /// Exactly one member could have triggered the failure: dequeue it, then
    /// re-verify the remainder on the new tip.
    Suspect(usize),
    /// Ambiguous: fall back to blind bisection.
    Bisect,
}

/// Rank batch members as culprits of a failed stage. `stage_globs` is the failed
/// stage's `paths` + `always_on` scope (`None` when unscoped, so every member
/// qualifies); `member_paths[i]` holds member `i`'s own changed paths.
/// `path_matches(glob, path)` is the glob matcher. A suspect is chosen only when
/// exactly one member qualifies by scope; otherwise, when failed test names
/// reference files (by file stem) touched by exactly one qualifying member,
/// that member is chosen. Anything else is `Bisect`.
pub fn plan_culprit(
    stage_globs: Option<&[String]>,
    failed_tests: &[String],
    member_paths: &[Vec<String>],
    path_matches: impl Fn(&str, &str) -> bool,
) -> CulpritPlan {
    if member_paths.len() < 2 {
        return CulpritPlan::Bisect;
    }
    let in_scope: Vec<usize> = member_paths
        .iter()
        .enumerate()
        .filter(|(_, paths)| match stage_globs {
            None => true,
            Some(globs) => paths
                .iter()
                .any(|p| globs.iter().any(|g| path_matches(g, p))),
        })
        .map(|(i, _)| i)
        .collect();
    match in_scope.as_slice() {
        [only] => return CulpritPlan::Suspect(*only),
        [] => return CulpritPlan::Bisect,
        _ => {}
    }
    if failed_tests.is_empty() {
        return CulpritPlan::Bisect;
    }
    let tokens: Vec<&str> = failed_tests
        .iter()
        .flat_map(|t| t.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '-')))
        .filter(|t| !t.is_empty())
        .collect();
    let by_tests: Vec<usize> = in_scope
        .into_iter()
        .filter(|&i| {
            member_paths[i]
                .iter()
                .any(|p| path_stem(p).is_some_and(|stem| tokens.contains(&stem)))
        })
        .collect();
    match by_tests.as_slice() {
        [only] => CulpritPlan::Suspect(*only),
        _ => CulpritPlan::Bisect,
    }
}

fn path_stem(path: &str) -> Option<&str> {
    let file = path.rsplit('/').next()?;
    let stem = file.split('.').next()?;
    // Generic names appear in nearly every test path; they identify nothing.
    (stem.len() >= 3 && !matches!(stem, "mod" | "lib" | "main" | "index" | "test" | "tests"))
        .then_some(stem)
}

/// Lifecycle state of one speculative verification lane (`land_speculative_lanes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpeculativeLaneState {
    Verifying,
    Passed,
    Failed,
    Invalidated,
    Promoted,
}

impl SpeculativeLaneState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Verifying => "verifying",
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Invalidated => "invalidated",
            Self::Promoted => "promoted",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "verifying" => Some(Self::Verifying),
            "passed" => Some(Self::Passed),
            "failed" => Some(Self::Failed),
            "invalidated" => Some(Self::Invalidated),
            "promoted" => Some(Self::Promoted),
            _ => None,
        }
    }

    pub fn is_active(&self) -> bool {
        matches!(self, Self::Verifying | Self::Passed)
    }

    /// Active speculative lane state where a background verification task is running
    /// and blocks an auto-deploy restart.
    pub fn blocks_deploy(self) -> bool {
        matches!(self, Self::Verifying)
    }
}

/// Persisted row in `land_speculative_lanes`.
///
/// Tracks one speculative stack (`base + PR_0 + ... + PR_k`) verified in parallel
/// when `land_speculative_lanes >= 2` (Kubernetes / high-capacity host feature).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpeculativeLaneRecord {
    pub id: i64,
    pub train_id: String,
    pub entry_id: i64,
    pub repository: String,
    pub pr_number: u64,
    pub lane_index: usize,
    pub base_sha: String,
    pub queued_head: String,
    pub speculative_head: String,
    pub speculative_tree: String,
    pub policy_hash: String,
    pub predecessor_entry_ids: Vec<i64>,
    pub state: SpeculativeLaneState,
    pub detail: String,
    pub created_at: String,
    pub updated_at: String,
}

/// Outcome of one concurrent speculative lane verification run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpeculativeLaneOutcome {
    Passed,
    Failed { stage: String, tail: String },
    Cancelled,
    Errored(String),
}

/// Deterministic decision derived from a speculative train's parallel lane outcomes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpeculativeResolution {
    /// Contiguous leading prefix `0..k` whose speculative verification passed.
    pub promote_indices: Vec<usize>,
    /// First failing lane `k` (proven guilty because every predecessor `0..k` passed).
    pub dequeue_index: Option<usize>,
    /// Downstream lanes invalidated by an earlier failure, cancellation, or error
    /// (returned cleanly to `queued` without blaming or posting a dequeue comment).
    pub invalidate_indices: Vec<usize>,
}

/// Select up to `max_lanes.max(1)` (no upper ceiling) consecutive `queued` entries targeting the same
/// `(repository, base_branch)` for a speculative parallel verification train.
pub fn plan_speculative_train(queued: &[LandQueueEntry], max_lanes: usize) -> Vec<usize> {
    let cap = max_lanes.max(1);
    let Some(first_idx) = queued
        .iter()
        .position(|e| e.state == LandQueueState::Queued)
    else {
        return Vec::new();
    };
    let first = &queued[first_idx];
    let mut train = vec![first_idx];
    if cap == 1 {
        return train;
    }
    for (idx, entry) in queued.iter().enumerate().skip(first_idx + 1) {
        if train.len() >= cap {
            break;
        }
        if entry.state == LandQueueState::Queued
            && entry.repository.eq_ignore_ascii_case(&first.repository)
            && entry.base_branch == first.base_branch
        {
            train.push(idx);
        }
    }
    train
}

/// Resolve outcomes for a speculative parallel train (`lane 0`, `lane 1`, ..., `lane M-1`):
/// - Every contiguous leading `Passed` lane is eligible for ordered promotion.
/// - The first `Failed` lane (all predecessors passed) is proven guilty and dequeued;
///   every downstream lane is invalidated and returned to `queued` without blame.
/// - A `Cancelled` or `Errored` lane does NOT blame that PR; it and all downstream
///   lanes are invalidated and returned to `queued`.
pub fn resolve_speculative_train(outcomes: &[SpeculativeLaneOutcome]) -> SpeculativeResolution {
    let mut res = SpeculativeResolution::default();
    for (idx, outcome) in outcomes.iter().enumerate() {
        match outcome {
            SpeculativeLaneOutcome::Passed => res.promote_indices.push(idx),
            SpeculativeLaneOutcome::Failed { .. } => {
                res.dequeue_index = Some(idx);
                res.invalidate_indices.extend((idx + 1)..outcomes.len());
                break;
            }
            SpeculativeLaneOutcome::Cancelled | SpeculativeLaneOutcome::Errored(_) => {
                res.invalidate_indices.extend(idx..outcomes.len());
                break;
            }
        }
    }
    res
}

fn is_hex40(sha: &str) -> bool {
    sha.len() == 40 && sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Cryptographic fail-closed predicate deciding whether a previously `Passed`
/// speculative lane receipt proves the exact tree and policy of a rebased PR
/// candidate (even across GitHub squash-merges that mint new parent commit SHAs).
///
/// Requires:
/// 1. `lane.state == SpeculativeLaneState::Passed`
/// 2. Matching `entry_id` and `queued_head` (PR did not receive new commits)
/// 3. Valid 40-char lowercase hex git tree SHA matching `actual_tree` bit-for-bit
/// 4. Non-empty `.order-up.toml` `policy_hash` matching `current_policy_hash`
pub fn can_promote_speculative_lane(
    lane: &SpeculativeLaneRecord,
    entry: &LandQueueEntry,
    actual_tree: &str,
    current_policy_hash: &str,
) -> bool {
    lane.state == SpeculativeLaneState::Passed
        && lane.entry_id == entry.id
        && !entry.queued_head.is_empty()
        && lane.queued_head == entry.queued_head
        && is_hex40(actual_tree)
        && lane.speculative_tree == actual_tree
        && !current_policy_hash.is_empty()
        && lane.policy_hash == current_policy_hash
}

/// Cryptographic fail-closed predicate deciding whether a member of a passed
/// land-queue batch may land without re-verifying (including across GitHub
/// squash-merges that mint new commit SHAs on `main` while preserving the git tree).
///
/// Requires:
/// 1. Valid 40-char lowercase hex git tree SHAs for the live base and candidate commit
/// 2. Live `origin/<base>` tree equals `expected_base_tree` (previous batch prefix tree,
///    or initial `base_tree` for the head PR) — catches any external push to `main`
/// 3. Candidate commit's git tree equals `expected_member_tree` (`base + PR_0..=PR_i`)
/// 4. Non-empty `.order-up.toml` `verified_policy_hash` equals `current_policy_hash`
/// 5. Non-empty PR head matches `expected_pr_head` (PR did not receive new commits)
#[allow(clippy::too_many_arguments)]
pub fn can_land_verified_batch_member(
    expected_base_tree: &str,
    live_base_tree: &str,
    expected_member_tree: &str,
    actual_member_tree: &str,
    verified_policy_hash: &str,
    current_policy_hash: &str,
    expected_pr_head: &str,
    live_pr_head: &str,
) -> bool {
    is_hex40(expected_base_tree)
        && is_hex40(live_base_tree)
        && expected_base_tree == live_base_tree
        && is_hex40(expected_member_tree)
        && is_hex40(actual_member_tree)
        && expected_member_tree == actual_member_tree
        && !verified_policy_hash.is_empty()
        && verified_policy_hash == current_policy_hash
        && !expected_pr_head.is_empty()
        && expected_pr_head == live_pr_head
}

/// Return any stage keys required by the union of per-member changed paths that
/// were NOT selected by the combined batch's net diff.
///
/// If a later batch member reverts a file touched by an earlier member, that path
/// can disappear from `base..batch_tip` and cause path-scoped stages to be skipped.
/// When this returns a non-empty list, the batch must fall back to individual
/// verification instead of landing members without those scoped stages.
pub fn uncovered_batch_stages(net_stages: &[String], union_stages: &[String]) -> Vec<String> {
    let net: BTreeSet<&str> = net_stages.iter().map(String::as_str).collect();
    let mut missing: Vec<String> = union_stages
        .iter()
        .filter(|s| !net.contains(s.as_str()))
        .cloned()
        .collect();
    missing.sort();
    missing.dedup();
    missing
}

/// Verification breadth satisfied by a trusted [`VerificationReceipt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationTier {
    /// Change-scoped PR verification (`quick` + `verification` stages for `base..head`).
    Pr,
    /// Full omnibus / nightly / release verification.
    Full,
}

impl VerificationTier {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pr => "pr",
            Self::Full => "full",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pr" => Some(Self::Pr),
            "full" => Some(Self::Full),
            _ => None,
        }
    }

    /// Returns true when a receipt at `self` satisfies a caller requiring `required`.
    pub fn satisfies(self, required: Self) -> bool {
        match (self, required) {
            (Self::Full, Self::Full | Self::Pr) => true,
            (Self::Pr, Self::Pr) => true,
            (Self::Pr, Self::Full) => false,
        }
    }
}

/// Trusted Order Up execution path that minted a [`VerificationReceipt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationReceiptSource {
    Pipeline,
    LandQueue,
    SpeculativeLane,
    Batch,
    PrVerify,
}

impl VerificationReceiptSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pipeline => "pipeline",
            Self::LandQueue => "land_queue",
            Self::SpeculativeLane => "speculative_lane",
            Self::Batch => "batch",
            Self::PrVerify => "pr_verify",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pipeline" => Some(Self::Pipeline),
            "land_queue" => Some(Self::LandQueue),
            "speculative_lane" => Some(Self::SpeculativeLane),
            "batch" => Some(Self::Batch),
            "pr_verify" => Some(Self::PrVerify),
            _ => None,
        }
    }
}

/// Persisted row in `verification_receipts` (`0011_compatible_verification_receipts`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationReceipt {
    pub id: i64,
    pub target_id: String,
    pub repository: String,
    pub base_sha: String,
    pub commit_sha: String,
    pub tree_sha: String,
    pub policy_hash: String,
    pub profile_hash: String,
    pub tier: VerificationTier,
    pub source: VerificationReceiptSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_id: Option<String>,
    #[serde(default)]
    pub changed_paths: Vec<String>,
    #[serde(default)]
    pub passed_stages: Vec<String>,
    #[serde(default)]
    pub scope_json: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_number: Option<u64>,
    pub verified_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carry_from_base_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carry_from_tree_sha: Option<String>,
}

/// Extracts optional `(carry_from_base_sha, carry_from_tree_sha)` metadata embedded
/// in a carried verification receipt's `scope_json`.
pub fn parse_carry_metadata_from_scope_json(scope_json: &str) -> (Option<String>, Option<String>) {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(scope_json) else {
        return (None, None);
    };
    let Some(obj) = val.as_object() else {
        return (None, None);
    };
    let base = obj
        .get("carry_from_base_sha")
        .and_then(serde_json::Value::as_str)
        .filter(|s| is_hex40(s))
        .map(ToOwned::to_owned);
    let tree = obj
        .get("carry_from_tree_sha")
        .and_then(serde_json::Value::as_str)
        .filter(|s| is_hex40(s))
        .map(ToOwned::to_owned);
    (base, tree)
}

/// Outcome recorded for one verification phase/stage telemetry row (`0014_compatible_phase_telemetry`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PhaseTelemetryOutcome {
    Passed,
    Failed,
    Skipped,
}

impl PhaseTelemetryOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "passed" => Some(Self::Passed),
            "failed" => Some(Self::Failed),
            "skipped" => Some(Self::Skipped),
            _ => None,
        }
    }
}

/// Execution source recorded on a verification phase telemetry row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PhaseTelemetrySource {
    Pipeline,
    LandQueue,
    SpeculativeLane,
    Batch,
    PrVerify,
    Nightly,
}

impl PhaseTelemetrySource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pipeline => "pipeline",
            Self::LandQueue => "land_queue",
            Self::SpeculativeLane => "speculative_lane",
            Self::Batch => "batch",
            Self::PrVerify => "pr_verify",
            Self::Nightly => "nightly",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pipeline" => Some(Self::Pipeline),
            "land_queue" => Some(Self::LandQueue),
            "speculative_lane" => Some(Self::SpeculativeLane),
            "batch" => Some(Self::Batch),
            "pr_verify" => Some(Self::PrVerify),
            "nightly" => Some(Self::Nightly),
            _ => None,
        }
    }
}

/// Persisted row in `verification_phase_telemetry` (`0014_compatible_phase_telemetry`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseTelemetryRecord {
    pub id: i64,
    pub target_id: String,
    pub repository: String,
    pub source: PhaseTelemetrySource,
    pub tier: String,
    pub stage_key: String,
    pub phase_name: String,
    pub outcome: PhaseTelemetryOutcome,
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_number: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    pub recorded_at: String,
}

/// Aggregate phase telemetry counters for `/metrics` and operator summaries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseTelemetrySummary {
    pub recorded_phases: u64,
    pub passed_phases: u64,
    pub failed_phases: u64,
    pub skipped_phases: u64,
    pub total_duration_ms: u64,
}

/// Fail-closed cryptographic predicate deciding whether a persisted trusted
/// [`VerificationReceipt`] can be promoted directly without re-running the verifier.
///
/// Requires exact equality on:
/// - `target_id` (non-empty)
/// - `base_sha` (40-hex commit SHA)
/// - `tree_sha` (40-hex complete git tree SHA)
/// - `policy_hash` (non-empty resolved `.order-up.toml` digest)
/// - `profile_hash` (non-empty enrolled target profile digest)
///
/// Requires `receipt.tier.satisfies(required_tier)`.
pub fn can_promote_verification_receipt(
    receipt: &VerificationReceipt,
    target_id: &str,
    base_sha: &str,
    actual_tree: &str,
    current_policy_hash: &str,
    current_profile_hash: &str,
    required_tier: VerificationTier,
) -> bool {
    !target_id.is_empty()
        && receipt.target_id == target_id
        && is_hex40(base_sha)
        && receipt.base_sha == base_sha
        && is_hex40(actual_tree)
        && receipt.tree_sha == actual_tree
        && !current_policy_hash.is_empty()
        && receipt.policy_hash == current_policy_hash
        && !current_profile_hash.is_empty()
        && receipt.profile_hash == current_profile_hash
        && receipt.tier.satisfies(required_tier)
}

/// Maximum serialized (JSON) size of a persisted [`FailureCard`].
pub const FAILURE_CARD_MAX_BYTES: usize = 2048;

/// Why an entry left the queue. Extensible: unknown values deserialize as `Other`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    VerificationFailed,
    ChecksFailed,
    Conflict,
    PushedAfterQueue,
    #[serde(other)]
    Other,
}

impl FailureKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::VerificationFailed => "verification_failed",
            Self::ChecksFailed => "checks_failed",
            Self::Conflict => "conflict",
            Self::PushedAfterQueue => "pushed_after_queue",
            Self::Other => "other",
        }
    }
}

/// Bounded, structured explanation of a dequeue so agents can re-queue without digging logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureCard {
    pub kind: FailureKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_tests: Vec<String>,
    /// Scrubbed, truncated end of the failing log.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<String>,
    /// Exact local reproduction of the failed stage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_command: Option<String>,
    #[serde(default)]
    pub requeue_command: String,
    /// Free-form extension point (flaky-retry / culprit-selection annotations).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
    /// Automatic retries already spent before this dequeue.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub retries: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

fn truncate_chars(s: &mut String, max_chars: usize) {
    if let Some((idx, _)) = s.char_indices().nth(max_chars) {
        s.truncate(idx);
    }
}

fn keep_last_chars(s: &mut String, keep: usize) {
    let total = s.chars().count();
    if total > keep {
        let skip = total - keep;
        let idx = s.char_indices().nth(skip).map_or(s.len(), |(i, _)| i);
        s.drain(..idx);
    }
}

/// Redact common credential shapes from log text before it is persisted or posted.
///
/// Handles `key=value`, `key: value`, quoted JSON-style `"key": "value"`, `Bearer`/`Basic`
/// headers with arbitrary whitespace, and well-known token prefixes anywhere in a word.
pub fn scrub_secrets(text: &str) -> String {
    const PREFIXES: &[&str] = &[
        "github_pat_",
        "ghp_",
        "gho_",
        "ghs_",
        "ghu_",
        "sk-",
        "xoxb-",
        "xoxp-",
        "xoxa-",
        "xoxs-",
    ];
    const KEYS: &[&str] = &["token", "secret", "password", "passwd", "api_key", "apikey"];
    const SCHEMES: &[&str] = &["bearer", "basic"];
    fn value_end(s: &str, from: usize) -> usize {
        s[from..]
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | '}' | ')'))
            .map_or(s.len(), |n| from + n)
    }
    fn skip(s: &str, from: usize, pred: impl Fn(char) -> bool) -> usize {
        s[from..]
            .find(|c: char| !pred(c))
            .map_or(s.len(), |n| from + n)
    }
    let lower = text.to_ascii_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    'outer: while i < text.len() {
        let rest = &lower[i..];
        let prev_alnum = text[..i]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric());
        if !prev_alnum {
            for p in PREFIXES {
                if rest.starts_with(p) {
                    let end = skip(text, i, |c| c.is_ascii_alphanumeric() || "_-.".contains(c));
                    out.push_str("[REDACTED]");
                    i = end;
                    continue 'outer;
                }
            }
            for sch in SCHEMES {
                if rest.starts_with(sch) {
                    let j = skip(text, i + sch.len(), |c| c == ' ' || c == '\t');
                    let end = value_end(text, j);
                    if j > i + sch.len() && end > j {
                        out.push_str(&text[i..j]);
                        out.push_str("[REDACTED]");
                        i = end;
                        continue 'outer;
                    }
                }
            }
        }
        for k in KEYS {
            if rest.starts_with(k) {
                let mut j = skip(text, i + k.len(), |c| c == '"' || c == '\'');
                j = skip(text, j, |c| c == ' ' || c == '\t');
                if text[j..].starts_with([':', '=']) {
                    j = skip(text, j + 1, |c| {
                        c == ' ' || c == '\t' || c == '"' || c == '\''
                    });
                    let end = value_end(text, j);
                    if end > j {
                        out.push_str(&text[i..j]);
                        out.push_str("[REDACTED]");
                        i = end;
                        continue 'outer;
                    }
                }
            }
        }
        let ch = text[i..].chars().next().unwrap_or(' ');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

impl FailureCard {
    /// Minimal card for `kind` with a human summary and the standard requeue hint.
    pub fn new(kind: FailureKind, summary: impl Into<String>, requeue_command: String) -> Self {
        Self {
            kind,
            stage: None,
            summary: summary.into(),
            failed_tests: Vec::new(),
            tail: String::new(),
            base: None,
            head: None,
            log_path: None,
            retry_command: None,
            requeue_command,
            notes: None,
            retries: 0,
        }
    }

    pub fn serialized_len(&self) -> usize {
        serde_json::to_string(self).map_or(usize::MAX, |s| s.len())
    }

    /// Shrink the card until its JSON form is at most [`FAILURE_CARD_MAX_BYTES`].
    /// Order: cap fields, scrub+shrink tail (keeping its end), drop tests, then optional fields.
    pub fn enforce_bound(mut self) -> Self {
        self.tail = scrub_secrets(&self.tail);
        truncate_chars(&mut self.summary, 200);
        truncate_chars(&mut self.requeue_command, 160);
        if let Some(s) = &mut self.stage {
            truncate_chars(s, 96);
        }
        for s in [&mut self.base, &mut self.head].into_iter().flatten() {
            truncate_chars(s, 48);
        }
        if let Some(s) = &mut self.log_path {
            truncate_chars(s, 200);
        }
        // A partial shell command is worse than none: omit when oversized.
        if self
            .retry_command
            .as_ref()
            .is_some_and(|s| s.chars().count() > 600)
        {
            self.retry_command = None;
        }
        if let Some(s) = &mut self.notes {
            truncate_chars(s, 160);
        }
        for t in &mut self.failed_tests {
            truncate_chars(t, 120);
        }
        self.failed_tests.truncate(16);
        // Tail first (most relevant part is the end of the log).
        while self.serialized_len() > FAILURE_CARD_MAX_BYTES && !self.tail.is_empty() {
            let n = self.tail.chars().count();
            keep_last_chars(&mut self.tail, n / 2);
        }
        while self.serialized_len() > FAILURE_CARD_MAX_BYTES && !self.failed_tests.is_empty() {
            self.failed_tests.pop();
        }
        if self.serialized_len() > FAILURE_CARD_MAX_BYTES {
            self.notes = None;
            self.log_path = None;
        }
        if self.serialized_len() > FAILURE_CARD_MAX_BYTES {
            self.retry_command = None;
            self.base = None;
            self.head = None;
            self.stage = None;
        }
        if self.serialized_len() > FAILURE_CARD_MAX_BYTES {
            truncate_chars(&mut self.summary, 100);
        }
        self
    }

    /// Markdown bullet lines for PR comments and human output.
    pub fn render_lines(&self) -> Vec<String> {
        let mut out = vec![format!("kind: {}", self.kind.as_str())];
        if let Some(s) = &self.stage {
            out.push(format!("stage: {s}"));
        }
        if !self.failed_tests.is_empty() {
            out.push(format!("failed tests: {}", self.failed_tests.join(", ")));
        }
        if let (Some(b), Some(h)) = (&self.base, &self.head) {
            out.push(format!("base: {b} head: {h}"));
        }
        if let Some(p) = &self.log_path {
            out.push(format!("log: {p}"));
        }
        if let Some(r) = &self.retry_command {
            out.push(format!("retry: {r}"));
        }
        if !self.requeue_command.is_empty() {
            out.push(format!("requeue: {}", self.requeue_command));
        }
        if let Some(n) = &self.notes {
            out.push(format!("notes: {n}"));
        }
        out
    }
}

/// Shell-quote one argv word (POSIX single-quote style) only when needed.
pub fn shell_quote(word: &str) -> String {
    if !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_./=:@%+,".contains(c))
    {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', "'\\''"))
    }
}

/// Exact local reproduction for a failed stage. Mirrors the verifier, which runs the stage
/// argv directly in `cwd` (relative to the checkout) with the stage's `env` overrides; the
/// whole thing runs under `lab-gate` locally.
pub fn retry_command_for_stage(
    repository: &str,
    argv: &[String],
    cwd: Option<&str>,
    env: &[(String, String)],
) -> Option<String> {
    if argv.is_empty() {
        return None;
    }
    let mut words: Vec<String> = Vec::new();
    let cwd = cwd.filter(|c| !c.is_empty() && *c != ".");
    if cwd.is_some() || !env.is_empty() {
        words.push("env".to_owned());
        if let Some(c) = cwd {
            words.push("-C".to_owned());
            words.push(shell_quote(c));
        }
        for (k, v) in env {
            words.push(shell_quote(&format!("{k}={v}")));
        }
    }
    words.extend(argv.iter().map(|w| shell_quote(w)));
    Some(format!(
        "lab-gate --project {} --isolated -- {}",
        shell_quote(repository),
        words.join(" ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn review_carry_forward_requires_exact_patch_id_and_disjoint_non_global_base_diff() {
        let pid = "a".repeat(40);
        let other = "b".repeat(40);
        let cand = vec!["crates/foo/src/lib.rs".to_owned()];

        assert!(can_carry_forward_review(
            &pid,
            &pid,
            &cand,
            &["docs/guide.md".to_owned()]
        ));
        assert!(can_carry_forward_review(&pid, &pid, &cand, &[]));
        // Different patch-id refuses carry-forward.
        assert!(!can_carry_forward_review(&pid, &other, &cand, &[]));
        // Overlapping file touched on main refuses carry-forward.
        assert!(!can_carry_forward_review(&pid, &pid, &cand, &cand));
        // Workspace manifest change on main refuses carry-forward.
        assert!(!can_carry_forward_review(
            &pid,
            &pid,
            &cand,
            &["Cargo.lock".to_owned()]
        ));
        assert!(!can_carry_forward_review(
            &pid,
            &pid,
            &cand,
            &["plugin/package-lock.json".to_owned()]
        ));
    }

    #[test]
    fn batch_planner_and_bisector_respect_repo_branch_and_cap() {
        let mk = |id: i64, repo: &str, base: &str| LandQueueEntry {
            id,
            repository: repo.to_owned(),
            target_id: "order-up".to_owned(),
            pr_number: id as u64,
            pr_url: format!("https://github.com/{repo}/pull/{id}"),
            branch: format!("feat/{id}"),
            base_branch: base.to_owned(),
            queued_head: "a".repeat(40),
            rebased_head: None,
            patch_id: None,
            run_id: None,
            state: LandQueueState::Queued,
            reason: String::new(),
            failing_checks: Vec::new(),
            failure_card: None,
            batch_id: None,
            queued_by: "agent".to_owned(),
            queued_at: "2026-12-11T00:00:00Z".to_owned(),
            updated_at: "2026-12-11T00:00:00Z".to_owned(),
            depends_on_pr: None,
            stack_base: None,
        };
        let entries = vec![
            mk(1, "example/order-up", "main"),
            mk(2, "example/order-up", "main"),
            mk(3, "example/demo", "main"),
            mk(4, "example/order-up", "main"),
        ];
        assert_eq!(plan_land_batch(&entries, 1), vec![0]);
        assert_eq!(plan_land_batch(&entries, 3), vec![0, 1, 3]);
        // No upper ceiling: a large batch takes every matching queued entry.
        assert_eq!(plan_land_batch(&entries, 16), vec![0, 1, 3]);
        assert_eq!(bisect_batch(&[1, 2, 3]), Some((vec![1], vec![2, 3])));
        assert_eq!(bisect_batch(&[1]), None);
    }

    #[test]
    fn plan_culprit_picks_unique_scope_or_test_match_else_bisects() {
        let m = |g: &str, p: &str| p.starts_with(g.trim_end_matches("**"));
        let v = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let members = vec![v(&["docs/a.md"]), v(&["src/x.rs"]), v(&["docs/b.md"])];
        let globs = v(&["src/**"]);
        assert_eq!(
            plan_culprit(Some(&globs), &[], &members, m),
            CulpritPlan::Suspect(1)
        );
        // No member in scope (interaction failure): bisect.
        let none = v(&["ci/**"]);
        assert_eq!(
            plan_culprit(Some(&none), &[], &members, m),
            CulpritPlan::Bisect
        );
        // Unscoped stage, several qualify, no tests: bisect.
        assert_eq!(plan_culprit(None, &[], &members, m), CulpritPlan::Bisect);
        // Unscoped stage; failing test names a file touched by one member only.
        let members2 = vec![v(&["src/alpha.rs"]), v(&["src/beta.rs"])];
        assert_eq!(
            plan_culprit(None, &v(&["beta::tests::it_works"]), &members2, m),
            CulpritPlan::Suspect(1)
        );
        // Test matches both members: bisect.
        let both = vec![v(&["a/beta.rs"]), v(&["b/beta.rs"])];
        assert_eq!(
            plan_culprit(None, &v(&["beta::t"]), &both, m),
            CulpritPlan::Bisect
        );
        // Single-member input never yields a suspect.
        assert_eq!(
            plan_culprit(None, &[], &members2[..1], m),
            CulpritPlan::Bisect
        );
    }

    #[test]
    fn resolve_speculative_train_handles_pass_fail_cancel_and_error() {
        let all_pass = resolve_speculative_train(&[
            SpeculativeLaneOutcome::Passed,
            SpeculativeLaneOutcome::Passed,
            SpeculativeLaneOutcome::Passed,
        ]);
        assert_eq!(all_pass.promote_indices, vec![0, 1, 2]);
        assert_eq!(all_pass.dequeue_index, None);
        assert!(all_pass.invalidate_indices.is_empty());

        let mid_fail = resolve_speculative_train(&[
            SpeculativeLaneOutcome::Passed,
            SpeculativeLaneOutcome::Failed {
                stage: "unit".into(),
                tail: "boom".into(),
            },
            SpeculativeLaneOutcome::Passed,
        ]);
        assert_eq!(mid_fail.promote_indices, vec![0]);
        assert_eq!(mid_fail.dequeue_index, Some(1));
        assert_eq!(mid_fail.invalidate_indices, vec![2]);

        let head_fail = resolve_speculative_train(&[
            SpeculativeLaneOutcome::Failed {
                stage: "quick".into(),
                tail: "bad".into(),
            },
            SpeculativeLaneOutcome::Cancelled,
            SpeculativeLaneOutcome::Cancelled,
        ]);
        assert!(head_fail.promote_indices.is_empty());
        assert_eq!(head_fail.dequeue_index, Some(0));
        assert_eq!(head_fail.invalidate_indices, vec![1, 2]);

        // Infrastructure error or cancellation must not blame/dequeue the PR.
        let infra_err = resolve_speculative_train(&[
            SpeculativeLaneOutcome::Passed,
            SpeculativeLaneOutcome::Errored("transient io".into()),
            SpeculativeLaneOutcome::Passed,
        ]);
        assert_eq!(infra_err.promote_indices, vec![0]);
        assert_eq!(infra_err.dequeue_index, None);
        assert_eq!(infra_err.invalidate_indices, vec![1, 2]);
    }

    #[test]
    fn can_promote_speculative_lane_requires_exact_tree_policy_and_head() {
        let tree = "a".repeat(40);
        let other_tree = "b".repeat(40);
        let head = "c".repeat(40);
        let entry = LandQueueEntry {
            id: 7,
            repository: "example/demo".into(),
            target_id: "demo".into(),
            pr_number: 70,
            pr_url: "https://github.com/example/demo/pull/70".into(),
            branch: "feat/70".into(),
            base_branch: "main".into(),
            queued_head: head.clone(),
            rebased_head: None,
            patch_id: None,
            run_id: None,
            state: LandQueueState::Queued,
            reason: String::new(),
            failing_checks: Vec::new(),
            failure_card: None,
            batch_id: None,
            queued_by: "operator".into(),
            queued_at: "2026-12-11T00:00:00Z".into(),
            updated_at: "2026-12-11T00:00:00Z".into(),
            depends_on_pr: None,
            stack_base: None,
        };
        let mut lane = SpeculativeLaneRecord {
            id: 1,
            train_id: "train-1".into(),
            entry_id: 7,
            repository: "example/demo".into(),
            pr_number: 70,
            lane_index: 1,
            base_sha: "d".repeat(40),
            queued_head: head,
            speculative_head: "e".repeat(40),
            speculative_tree: tree.clone(),
            policy_hash: "policy-v2".into(),
            predecessor_entry_ids: vec![6],
            state: SpeculativeLaneState::Passed,
            detail: String::new(),
            created_at: "2026-12-11T00:00:00Z".into(),
            updated_at: "2026-12-11T00:00:00Z".into(),
        };
        assert!(can_promote_speculative_lane(
            &lane,
            &entry,
            &tree,
            "policy-v2"
        ));
        assert!(!can_promote_speculative_lane(
            &lane,
            &entry,
            &other_tree,
            "policy-v2"
        ));
        assert!(!can_promote_speculative_lane(
            &lane,
            &entry,
            &tree,
            "policy-v3"
        ));
        assert!(!can_promote_speculative_lane(
            &lane,
            &entry,
            "",
            "policy-v2"
        ));
        assert!(!can_promote_speculative_lane(&lane, &entry, &tree, ""));
        lane.state = SpeculativeLaneState::Invalidated;
        assert!(!can_promote_speculative_lane(
            &lane,
            &entry,
            &tree,
            "policy-v2"
        ));
    }

    use proptest::prelude::*;

    proptest! {
        #[test]
        fn failure_card_never_exceeds_bound(
            summary in ".{0,3000}",
            tail in ".{0,20000}",
            tests in proptest::collection::vec(".{0,400}", 0..60),
            stage in proptest::option::of(".{0,500}"),
            retry in proptest::option::of(".{0,3000}"),
            log in proptest::option::of(".{0,1000}"),
            notes in proptest::option::of(".{0,1000}"),
            requeue in ".{0,1000}",
        ) {
            let mut c = FailureCard::new(FailureKind::VerificationFailed, summary, requeue);
            c.tail = tail; c.failed_tests = tests; c.stage = stage;
            c.retry_command = retry; c.log_path = log; c.notes = notes;
            let c = c.enforce_bound();
            prop_assert!(c.serialized_len() <= FAILURE_CARD_MAX_BYTES);
            let round: FailureCard = serde_json::from_str(&serde_json::to_string(&c).unwrap()).unwrap();
            prop_assert_eq!(round, c);
        }

        #[test]
        fn failure_card_tail_with_control_chars_bounded(tail in proptest::collection::vec(0u8..32, 0..5000)) {
            let mut c = FailureCard::new(FailureKind::Other, "x", "requeue".into());
            c.tail = tail.into_iter().map(char::from).collect();
            prop_assert!(c.enforce_bound().serialized_len() <= FAILURE_CARD_MAX_BYTES);
        }
    }

    #[test]
    fn failure_card_keeps_tail_end_and_scrubs_secrets() {
        let mut c = FailureCard::new(FailureKind::VerificationFailed, "s", "r".into());
        c.tail = format!(
            "{}\nAuthorization: Bearer abc123\nTOKEN=hunter2 ghp_xyz\nlast line",
            "x".repeat(10_000)
        );
        let c = c.enforce_bound();
        assert!(c.tail.ends_with("last line"));
        assert!(
            !c.tail.contains("abc123")
                && !c.tail.contains("hunter2")
                && !c.tail.contains("ghp_xyz")
        );
    }

    #[test]
    fn legacy_entry_json_without_card_deserializes_and_unknown_kind_is_other() {
        let k: FailureKind = serde_json::from_str("\"future_kind\"").unwrap();
        assert_eq!(k, FailureKind::Other);
        let c: FailureCard = serde_json::from_str(r#"{"kind":"conflict","summary":"s"}"#).unwrap();
        assert_eq!(c.requeue_command, "");
    }

    #[test]
    fn retry_command_wraps_argv_in_lab_gate() {
        let argv = vec!["cargo".to_owned(), "test".to_owned(), "a b".to_owned()];
        assert_eq!(
            retry_command_for_stage("o/r", &argv, None, &[]).unwrap(),
            "lab-gate --project o/r --isolated -- cargo test 'a b'"
        );
        assert_eq!(
            retry_command_for_stage(
                "o/r",
                &argv[..2],
                Some("web"),
                &[("A".into(), "1 2".into())]
            )
            .unwrap(),
            "lab-gate --project o/r --isolated -- env -C web 'A=1 2' cargo test"
        );
        assert!(retry_command_for_stage("o/r", &[], None, &[]).is_none());
    }

    #[test]
    fn scrub_handles_separated_quoted_and_embedded_credentials() {
        let raw = "password: hunter2\n{\"token\": \"abc123\"}\nAuthorization: Bearer   tok999\nurl=https://x/?k=ghp_AAAA1111 ok\nAPI_KEY = zzz\nplain line";
        let out = scrub_secrets(raw);
        for secret in ["hunter2", "abc123", "tok999", "ghp_AAAA1111", "zzz"] {
            assert!(!out.contains(secret), "{secret} leaked: {out}");
        }
        assert!(out.contains("plain line") && out.contains("ok"));
    }

    #[test]
    fn oversized_retry_command_is_omitted_not_truncated() {
        let mut c = FailureCard::new(FailureKind::VerificationFailed, "s", "r".into());
        c.retry_command = Some(format!("lab-gate -- sh -c '{}'", "x".repeat(900)));
        assert!(c.enforce_bound().retry_command.is_none());
        let mut c = FailureCard::new(FailureKind::VerificationFailed, "s", "r".into());
        c.retry_command = Some("lab-gate -- cargo test".into());
        assert_eq!(
            c.enforce_bound().retry_command.as_deref(),
            Some("lab-gate -- cargo test")
        );
    }

    #[test]
    fn blocked_state_round_trips_and_is_active() {
        assert_eq!(
            LandQueueState::parse("blocked"),
            Some(LandQueueState::Blocked)
        );
        assert_eq!(LandQueueState::Blocked.as_str(), "blocked");
        assert!(LandQueueState::Blocked.is_active());
        assert!(ACTIVE_LAND_STATES.contains(&"blocked"));
    }

    #[test]
    fn land_queue_and_speculative_lane_blocks_deploy_predicates() {
        for st in LandQueueState::DEPLOY_BLOCKING {
            assert!(st.blocks_deploy(), "{st:?} should block deploy");
        }
        for st in [
            LandQueueState::Queued,
            LandQueueState::WaitingChecks,
            LandQueueState::Blocked,
            LandQueueState::Merged,
            LandQueueState::Dequeued,
            LandQueueState::Cancelled,
        ] {
            assert!(!st.blocks_deploy(), "{st:?} should not block deploy");
        }
        assert!(SpeculativeLaneState::Verifying.blocks_deploy());
        for st in [
            SpeculativeLaneState::Passed,
            SpeculativeLaneState::Failed,
            SpeculativeLaneState::Invalidated,
            SpeculativeLaneState::Promoted,
        ] {
            assert!(!st.blocks_deploy(), "{st:?} should not block deploy");
        }
    }

    #[test]
    fn blocked_child_resumes_when_parent_merges() {
        use LandQueueState::*;
        for q in [None, Some(Merged), Some(Merging), Some(Dequeued)] {
            assert_eq!(
                decide_blocked_child(7, q, ParentPrState::Merged, true),
                StackDecision::Resume
            );
        }
        assert_eq!(
            decide_blocked_child(7, Some(Merged), ParentPrState::Unknown, true),
            StackDecision::Resume
        );
    }

    #[test]
    fn blocked_child_waits_while_parent_active_dequeued_or_unqueued_then_resumes_on_requeue() {
        use LandQueueState::*;
        for q in [Queued, Rebasing, Verifying, WaitingChecks, Merging] {
            let StackDecision::Wait { reason } =
                decide_blocked_child(7, Some(q), ParentPrState::Open, true)
            else {
                panic!("active parent must keep child blocked");
            };
            assert!(reason.contains("#7") && reason.contains(q.as_str()));
        }
        // dequeue -> stays blocked, reason points at the parent
        let StackDecision::Wait { reason } =
            decide_blocked_child(7, Some(Dequeued), ParentPrState::Open, true)
        else {
            panic!("dequeued parent must not dequeue children");
        };
        assert!(reason.contains("#7") && reason.contains("dequeued"));
        assert!(matches!(
            decide_blocked_child(7, None, ParentPrState::Unknown, true),
            StackDecision::Wait { .. }
        ));
        // re-queue -> still waiting on the active parent, then merge -> resume
        assert!(matches!(
            decide_blocked_child(7, Some(Queued), ParentPrState::Open, true),
            StackDecision::Wait { .. }
        ));
        assert_eq!(
            decide_blocked_child(7, Some(Merged), ParentPrState::Merged, true),
            StackDecision::Resume
        );
    }

    #[test]
    fn blocked_child_dequeued_when_parent_cancelled_or_closed() {
        assert!(matches!(
            decide_blocked_child(
                7,
                Some(LandQueueState::Cancelled),
                ParentPrState::Open,
                true
            ),
            StackDecision::Dequeue { .. }
        ));
        assert!(matches!(
            decide_blocked_child(
                7,
                Some(LandQueueState::Dequeued),
                ParentPrState::Closed,
                true
            ),
            StackDecision::Dequeue { .. }
        ));
        assert!(matches!(
            decide_blocked_child(7, None, ParentPrState::Closed, true),
            StackDecision::Dequeue { .. }
        ));
    }

    #[test]
    fn parent_merged_into_other_branch_dequeues_child() {
        assert!(matches!(
            decide_blocked_child(7, None, ParentPrState::Merged, false),
            StackDecision::Dequeue { .. }
        ));
        assert!(matches!(
            decide_blocked_child(7, Some(LandQueueState::Merged), ParentPrState::Open, false),
            StackDecision::Dequeue { .. }
        ));
    }

    #[test]
    fn stack_parent_detection_rules() {
        assert_eq!(
            stack_parent_for_enqueue("main", "main", None, None, 5),
            Ok(None)
        );
        assert_eq!(
            stack_parent_for_enqueue("feat/a", "main", None, Some(4), 5),
            Ok(Some(4))
        );
        assert_eq!(
            stack_parent_for_enqueue("main", "main", Some(4), None, 5),
            Ok(Some(4))
        );
        assert!(stack_parent_for_enqueue("feat/a", "main", None, None, 5).is_err());
        assert!(stack_parent_for_enqueue("feat/a", "main", None, Some(5), 5).is_err());
        assert!(stack_parent_for_enqueue("main", "main", Some(5), None, 5).is_err());
    }

    #[test]
    fn stack_cycles_detected() {
        assert!(would_create_stack_cycle(&[(2, 1)], 1, 2));
        assert!(would_create_stack_cycle(&[(2, 1), (3, 2)], 1, 3));
        assert!(!would_create_stack_cycle(&[(2, 1)], 3, 2));
        assert!(would_create_stack_cycle(&[], 1, 1));
    }

    fn coalesce_entry(id: i64, queued_at: OffsetDateTime) -> LandQueueEntry {
        LandQueueEntry {
            id,
            repository: "o/r".into(),
            pr_number: id as u64,
            base_branch: "main".into(),
            state: LandQueueState::Queued,
            queued_at: queued_at.format(&Rfc3339).unwrap(),
            ..coalesce_template()
        }
    }

    fn coalesce_template() -> LandQueueEntry {
        LandQueueEntry {
            id: 0,
            target_id: "t".into(),
            repository: String::new(),
            pr_number: 0,
            pr_url: String::new(),
            branch: "h".into(),
            base_branch: String::new(),
            queued_head: "a".repeat(40),
            rebased_head: None,
            patch_id: None,
            run_id: None,
            state: LandQueueState::Queued,
            reason: String::new(),
            failing_checks: Vec::new(),
            failure_card: None,
            batch_id: None,
            queued_by: "u".into(),
            queued_at: String::new(),
            updated_at: String::new(),
            depends_on_pr: None,
            stack_base: None,
        }
    }

    #[test]
    fn coalesce_waits_for_short_batch_then_proceeds_at_window() {
        let t0 = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let q = vec![coalesce_entry(1, t0)];
        assert_eq!(
            coalesce_decision(&q, 2, 30, t0 + time::Duration::seconds(10)),
            CoalesceDecision::Wait { remaining_secs: 20 }
        );
        assert_eq!(
            coalesce_decision(&q, 2, 30, t0 + time::Duration::seconds(30)),
            CoalesceDecision::Proceed
        );
        // Disabled, serial, full batch, empty queue all proceed.
        assert_eq!(coalesce_decision(&q, 2, 0, t0), CoalesceDecision::Proceed);
        assert_eq!(coalesce_decision(&q, 1, 30, t0), CoalesceDecision::Proceed);
        assert_eq!(coalesce_decision(&[], 2, 30, t0), CoalesceDecision::Proceed);
        let full = vec![coalesce_entry(1, t0), coalesce_entry(2, t0)];
        assert_eq!(
            coalesce_decision(&full, 2, 30, t0),
            CoalesceDecision::Proceed
        );
        // Already passed a batch: never held a second time.
        let mut passed = q.clone();
        passed[0].batch_id = Some("b".into());
        assert_eq!(
            coalesce_decision(&passed, 2, 30, t0),
            CoalesceDecision::Proceed
        );
        // Serial-only stack children are never held.
        let mut child = q.clone();
        child[0].stack_base = Some("base".into());
        assert_eq!(
            coalesce_decision(&child, 2, 30, t0),
            CoalesceDecision::Proceed
        );
        // Bad timestamp fails open.
        let mut bad = q.clone();
        bad[0].queued_at = "nope".into();
        assert_eq!(
            coalesce_decision(&bad, 2, 30, t0),
            CoalesceDecision::Proceed
        );
    }

    #[test]
    fn coalesce_window_is_capped_and_anchored_to_oldest() {
        let t0 = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        // A fresh newest entry must not extend the wait beyond the oldest's window.
        let q = vec![
            coalesce_entry(1, t0),
            coalesce_entry(2, t0 + time::Duration::seconds(25)),
        ];
        assert_eq!(
            coalesce_decision(&q, 3, 30, t0 + time::Duration::seconds(30)),
            CoalesceDecision::Proceed
        );
        // Oversized configured windows clamp to MAX_COALESCE_SECS.
        assert_eq!(
            coalesce_decision(&q[..1], 2, 100_000, t0),
            CoalesceDecision::Wait {
                remaining_secs: MAX_COALESCE_SECS
            }
        );
    }

    proptest! {
        #[test]
        fn coalesce_never_waits_past_window_or_when_disabled_or_full(
            cap in 0usize..8,
            window in 0u64..1000,
            ages in proptest::collection::vec(0i64..500, 0..6),
        ) {
            let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
            let q: Vec<_> = ages
                .iter()
                .enumerate()
                .map(|(i, a)| coalesce_entry(i as i64 + 1, now - time::Duration::seconds(*a)))
                .collect();
            let d = coalesce_decision(&q, cap, window, now);
            if let CoalesceDecision::Wait { remaining_secs } = d {
                prop_assert!(q[plan_land_batch(&q, cap)[0]].batch_id.is_none());
                prop_assert!(cap >= 2 && window > 0);
                prop_assert!(remaining_secs <= window.min(MAX_COALESCE_SECS));
                prop_assert!(plan_land_batch(&q, cap).len() < cap.max(1));
                let oldest = *ages.iter().max().unwrap() as u64;
                prop_assert!(oldest < window.min(MAX_COALESCE_SECS));
                // Time advancing by remaining_secs always releases the batch.
                let later = now + time::Duration::seconds(remaining_secs as i64);
                prop_assert_eq!(coalesce_decision(&q, cap, window, later), CoalesceDecision::Proceed);
            }
        }

        #[test]
        fn exec_error_retry_is_always_bounded(
            prior in 0u32..20,
            max_retries in 0u32..20,
        ) {
            let cap = max_retries.min(MAX_EXEC_ERROR_RETRIES);
            match decide_exec_error_retry(prior, max_retries) {
                ExecErrorDecision::Requeue { attempt, max_attempts } => {
                    prop_assert!(prior < cap);
                    prop_assert_eq!(attempt, prior + 1);
                    prop_assert_eq!(max_attempts, cap + 1);
                    prop_assert!(attempt <= MAX_EXEC_ERROR_RETRIES);
                }
                ExecErrorDecision::Dequeue { retries_spent } => {
                    prop_assert!(prior >= cap);
                    prop_assert_eq!(retries_spent, prior);
                }
            }
        }
    }

    #[test]
    fn decide_exec_error_retry_respects_zero_default_and_cap() {
        assert_eq!(
            decide_exec_error_retry(0, 0),
            ExecErrorDecision::Dequeue { retries_spent: 0 }
        );
        assert_eq!(
            decide_exec_error_retry(0, DEFAULT_EXEC_ERROR_RETRIES),
            ExecErrorDecision::Requeue {
                attempt: 1,
                max_attempts: 3,
            }
        );
        assert_eq!(
            decide_exec_error_retry(1, DEFAULT_EXEC_ERROR_RETRIES),
            ExecErrorDecision::Requeue {
                attempt: 2,
                max_attempts: 3,
            }
        );
        assert_eq!(
            decide_exec_error_retry(2, DEFAULT_EXEC_ERROR_RETRIES),
            ExecErrorDecision::Dequeue { retries_spent: 2 }
        );
        // Oversized config clamps to MAX_EXEC_ERROR_RETRIES.
        assert_eq!(
            decide_exec_error_retry(MAX_EXEC_ERROR_RETRIES, 99),
            ExecErrorDecision::Dequeue {
                retries_spent: MAX_EXEC_ERROR_RETRIES,
            }
        );
    }

    #[test]
    fn can_land_verified_batch_member_enforces_exact_trees_policy_and_head() {
        let base_tree = "1".repeat(40);
        let member_tree = "2".repeat(40);
        let other_tree = "3".repeat(40);
        let policy = "sha256:abc123";
        let head = "4".repeat(40);

        assert!(can_land_verified_batch_member(
            &base_tree,
            &base_tree,
            &member_tree,
            &member_tree,
            policy,
            policy,
            &head,
            &head,
        ));
        // Base tree drift (external commit on main) fails closed.
        assert!(!can_land_verified_batch_member(
            &base_tree,
            &other_tree,
            &member_tree,
            &member_tree,
            policy,
            policy,
            &head,
            &head,
        ));
        // Rebased candidate tree mismatch fails closed.
        assert!(!can_land_verified_batch_member(
            &base_tree,
            &base_tree,
            &member_tree,
            &other_tree,
            policy,
            policy,
            &head,
            &head,
        ));
        // Policy hash drift or empty policy fails closed.
        assert!(!can_land_verified_batch_member(
            &base_tree,
            &base_tree,
            &member_tree,
            &member_tree,
            policy,
            "sha256:different",
            &head,
            &head,
        ));
        assert!(!can_land_verified_batch_member(
            &base_tree,
            &base_tree,
            &member_tree,
            &member_tree,
            "",
            "",
            &head,
            &head,
        ));
        // PR head movement or empty head fails closed.
        assert!(!can_land_verified_batch_member(
            &base_tree,
            &base_tree,
            &member_tree,
            &member_tree,
            policy,
            policy,
            &head,
            &other_tree,
        ));
        assert!(!can_land_verified_batch_member(
            &base_tree,
            &base_tree,
            &member_tree,
            &member_tree,
            policy,
            policy,
            "",
            "",
        ));
        // Non-hex40 tree SHAs fail closed.
        assert!(!can_land_verified_batch_member(
            "short",
            "short",
            &member_tree,
            &member_tree,
            policy,
            policy,
            &head,
            &head,
        ));
    }

    #[test]
    fn uncovered_batch_stages_detects_skipped_scoped_stages() {
        let net = vec!["unit".to_owned()];
        let union = vec![
            "rust-unit".to_owned(),
            "unit".to_owned(),
            "rust-unit".to_owned(),
        ];
        assert_eq!(uncovered_batch_stages(&net, &union), vec!["rust-unit"]);
        assert!(uncovered_batch_stages(&union, &net).is_empty());
        assert!(uncovered_batch_stages(&union, &union).is_empty());
    }

    #[test]
    fn verification_receipt_promotion_is_fail_closed() {
        let base = "1".repeat(40);
        let tree = "2".repeat(40);
        let commit = "3".repeat(40);
        let receipt = VerificationReceipt {
            id: 7,
            target_id: "demo".to_owned(),
            repository: "example/demo".to_owned(),
            base_sha: base.clone(),
            commit_sha: commit,
            tree_sha: tree.clone(),
            policy_hash: "pol-abc".to_owned(),
            profile_hash: "prof-xyz".to_owned(),
            tier: VerificationTier::Pr,
            source: VerificationReceiptSource::PrVerify,
            patch_id: Some("4".repeat(40)),
            changed_paths: vec!["crates/orchestrator/src/web/home.rs".to_owned()],
            passed_stages: vec!["gate".to_owned()],
            scope_json: "{}".to_owned(),
            run_id: None,
            pr_number: Some(666),
            verified_at: "2026-12-14T00:00:00Z".to_owned(),
            carry_from_base_sha: None,
            carry_from_tree_sha: None,
        };

        assert!(can_promote_verification_receipt(
            &receipt,
            "demo",
            &base,
            &tree,
            "pol-abc",
            "prof-xyz",
            VerificationTier::Pr,
        ));
        // Pr receipt does NOT satisfy Full requirement.
        assert!(!can_promote_verification_receipt(
            &receipt,
            "demo",
            &base,
            &tree,
            "pol-abc",
            "prof-xyz",
            VerificationTier::Full,
        ));
        // Full receipt satisfies both Pr and Full.
        let mut full_receipt = receipt.clone();
        full_receipt.tier = VerificationTier::Full;
        assert!(can_promote_verification_receipt(
            &full_receipt,
            "demo",
            &base,
            &tree,
            "pol-abc",
            "prof-xyz",
            VerificationTier::Pr,
        ));
        assert!(can_promote_verification_receipt(
            &full_receipt,
            "demo",
            &base,
            &tree,
            "pol-abc",
            "prof-xyz",
            VerificationTier::Full,
        ));
        // Any drift in target, base, tree, policy, or profile rejects promotion.
        assert!(!can_promote_verification_receipt(
            &receipt,
            "other",
            &base,
            &tree,
            "pol-abc",
            "prof-xyz",
            VerificationTier::Pr,
        ));
        assert!(!can_promote_verification_receipt(
            &receipt,
            "demo",
            &"9".repeat(40),
            &tree,
            "pol-abc",
            "prof-xyz",
            VerificationTier::Pr,
        ));
        assert!(!can_promote_verification_receipt(
            &receipt,
            "demo",
            &base,
            &"8".repeat(40),
            "pol-abc",
            "prof-xyz",
            VerificationTier::Pr,
        ));
        assert!(!can_promote_verification_receipt(
            &receipt,
            "demo",
            &base,
            &tree,
            "pol-changed",
            "prof-xyz",
            VerificationTier::Pr,
        ));
        assert!(!can_promote_verification_receipt(
            &receipt,
            "demo",
            &base,
            &tree,
            "pol-abc",
            "prof-changed",
            VerificationTier::Pr,
        ));
        // Non-hex40 base/tree or empty hashes always fail closed.
        assert!(!can_promote_verification_receipt(
            &receipt,
            "demo",
            "short",
            &tree,
            "pol-abc",
            "prof-xyz",
            VerificationTier::Pr,
        ));
        assert!(!can_promote_verification_receipt(
            &receipt,
            "demo",
            &base,
            &tree,
            "",
            "prof-xyz",
            VerificationTier::Pr,
        ));
        assert!(!can_promote_verification_receipt(
            &receipt,
            "demo",
            &base,
            &tree,
            "pol-abc",
            "",
            VerificationTier::Pr,
        ));
    }
}
