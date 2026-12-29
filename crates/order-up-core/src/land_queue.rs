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

/// Canonical lowercase credential prefixes recognized case-insensitively across
/// display scrubbing, controller event redaction, and expediter identity validation.
pub const CREDENTIAL_PREFIXES_CI: &[&str] = &[
    "github_pat_",
    "ghp_",
    "gho_",
    "ghs_",
    "ghu_",
    "ghr_",
    "glpat-",
    "sk-",
    "xoxb-",
    "xoxp-",
    "xoxa-",
    "xoxr-",
    "xoxs-",
    "xapp-",
    "nsec1",
    "oue_",
];

/// Canonical case-sensitive credential prefixes requiring a token tail
/// (`>= prefix.len() + 8` characters) so ordinary uppercase words such as `ASIA`
/// in prose are not redacted.
pub const CREDENTIAL_PREFIXES_EXACT: &[&str] = &["AKIA", "ASIA", "eyJ"];

/// Redact common credential shapes from log text before it is persisted or posted.
///
/// Handles `key=value`, `key: value`, quoted JSON-style `"key": "value"`, `Bearer`/`Basic`
/// headers with arbitrary whitespace, and well-known token prefixes anywhere in a word.
pub fn scrub_secrets(text: &str) -> String {
    const PREFIXES: &[&str] = CREDENTIAL_PREFIXES_CI;
    const EXACT_PREFIXES: &[&str] = CREDENTIAL_PREFIXES_EXACT;
    const KEYS: &[&str] = &["token", "secret", "password", "passwd", "api_key", "apikey"];
    const SCHEMES: &[&str] = &["bearer", "basic"];
    fn skip(s: &str, from: usize, pred: impl Fn(char) -> bool) -> usize {
        s[from..]
            .find(|c: char| !pred(c))
            .map_or(s.len(), |n| from + n)
    }
    fn scan_ident_segment(text: &str, from: usize) -> usize {
        skip(text, from, |c| {
            !c.is_whitespace()
                && !matches!(
                    c,
                    '=' | ':' | '"' | '\'' | '`' | ',' | ';' | '}' | ')' | '\\'
                )
        })
    }
    fn segment_has_key_suffix(seg: &str) -> bool {
        KEYS.iter().any(|key| seg.ends_with(key))
    }
    fn find_closing_quote(s: &str, from: usize, quote: char) -> usize {
        let mut escaped = false;
        for (rel, ch) in s[from..].char_indices() {
            if ch == '\n' || ch == '\r' {
                return from + rel;
            }
            if escaped {
                escaped = false;
                continue;
            }
            if ch == '\\' {
                escaped = true;
                continue;
            }
            if ch == quote {
                return from + rel;
            }
        }
        s.len()
    }
    fn find_closing_escaped_quote(s: &str, from: usize, quote: char) -> usize {
        let mut backslashes = 0usize;
        for (rel, ch) in s[from..].char_indices() {
            if ch == '\n' || ch == '\r' {
                return from + rel;
            }
            if ch == '\\' {
                backslashes += 1;
                continue;
            }
            if ch == quote {
                if backslashes.is_multiple_of(2) {
                    // Unescaped outer JSON quote closes the containing JSON string.
                    return from + rel;
                }
                if backslashes % 4 == 1 {
                    // Matching JSON-escaped closing quote (`\"` / `\'`), not an
                    // embedded escaped quote (`\\\"`). Stop right before `\"`.
                    return from + rel - 1;
                }
            }
            backslashes = 0;
        }
        s.len()
    }
    /// Check whether `anchor` is preceded (optionally across leading spaces/tabs)
    /// by an unescaped or single-escaped opening quote delimiter within
    /// `[window_start, anchor)`, never reading before `window_start`. Returns `None`
    /// when the lookbehind window is exhausted before backslash parity or the
    /// preceding character can be established.
    fn direct_enclosing_quote(
        text: &str,
        anchor: usize,
        window_start: usize,
    ) -> Option<&'static str> {
        let bytes = text.as_bytes();
        let mut q_end = anchor;
        while q_end > window_start && matches!(bytes[q_end - 1], b' ' | b'\t') {
            q_end -= 1;
        }
        if q_end <= window_start {
            return None;
        }
        let q_byte = bytes[q_end - 1];
        if !matches!(q_byte, b'"' | b'\'' | b'`') {
            return None;
        }
        let mut bs_idx = q_end - 1;
        while bs_idx > window_start && bytes[bs_idx - 1] == b'\\' {
            bs_idx -= 1;
        }
        if bs_idx == window_start && window_start > 0 {
            return None;
        }
        let bs = (q_end - 1) - bs_idx;
        let (quote, quote_start) = if bs.is_multiple_of(2) {
            let q = match q_byte {
                b'"' => "\"",
                b'\'' => "'",
                _ => "`",
            };
            (q, q_end - 1)
        } else if bs % 4 == 1 && matches!(q_byte, b'"' | b'\'') {
            let q = if q_byte == b'"' { "\\\"" } else { "\\'" };
            (q, q_end - 2)
        } else {
            return None;
        };
        fn quote_matches_at(bytes: &[u8], idx: usize, window_start: usize, quote: &str) -> bool {
            let q_byte = quote.as_bytes()[quote.len() - 1];
            if bytes[idx] != q_byte {
                return false;
            }
            let mut bs_idx = idx;
            while bs_idx > window_start && bytes[bs_idx - 1] == b'\\' {
                bs_idx -= 1;
            }
            if bs_idx == window_start && window_start > 0 {
                return false;
            }
            let bs = idx - bs_idx;
            if quote.len() == 1 {
                bs.is_multiple_of(2)
            } else {
                bs % 4 == 1
            }
        }
        fn find_matching_opener(
            bytes: &[u8],
            close_pos: usize,
            window_start: usize,
            quote: &str,
        ) -> Option<usize> {
            let close_b = bytes[close_pos];
            let open_b = if close_b == b']' { b'[' } else { b'{' };
            let mut idx = close_pos;
            let mut depth = 0usize;
            while idx > window_start {
                idx -= 1;
                if quote_matches_at(bytes, idx, window_start, quote) {
                    let mut q_scan = idx;
                    let mut found_open = false;
                    while q_scan > window_start {
                        q_scan -= 1;
                        if quote_matches_at(bytes, q_scan, window_start, quote) {
                            idx = q_scan;
                            found_open = true;
                            break;
                        }
                    }
                    if !found_open {
                        return None;
                    }
                    continue;
                }
                if matches!(bytes[idx], b']' | b'}') {
                    depth += 1;
                } else if matches!(bytes[idx], b'[' | b'{') {
                    if depth == 0 {
                        return (bytes[idx] == open_b).then_some(idx);
                    }
                    depth -= 1;
                }
            }
            None
        }
        enum BackCheck {
            Comma(usize),
            Opener(usize),
        }
        fn back_context_is_structural(
            bytes: &[u8],
            text: &str,
            mut state: BackCheck,
            window_start: usize,
            quote: &str,
        ) -> bool {
            loop {
                match state {
                    BackCheck::Comma(comma_pos) => {
                        let mut p = comma_pos;
                        while p > window_start
                            && matches!(bytes[p - 1], b' ' | b'\t' | b'\n' | b'\r')
                        {
                            p -= 1;
                        }
                        if p <= window_start {
                            return false;
                        }
                        let prev_b = bytes[p - 1];
                        if quote_matches_at(bytes, p - 1, window_start, quote) {
                            return true;
                        }
                        if matches!(prev_b, b'}' | b']') {
                            let Some(open_pos) =
                                find_matching_opener(bytes, p - 1, window_start, quote)
                            else {
                                return false;
                            };
                            state = BackCheck::Opener(open_pos);
                            continue;
                        }
                        // Before a structural `,` in JSON/code without a closing quote or
                        // validated container, only a JSON/Python scalar literal can appear,
                        // and its own left context must also be structural (never prose like
                        // `"hello, true,"` or `"hello [ok], true,"`).
                        let val_start = if prev_b.is_ascii_digit() {
                            let mut num_start = p;
                            while num_start > window_start
                                && (bytes[num_start - 1].is_ascii_digit()
                                    || matches!(
                                        bytes[num_start - 1],
                                        b'.' | b'+' | b'-' | b'e' | b'E'
                                    ))
                            {
                                num_start -= 1;
                            }
                            num_start
                        } else {
                            let mut word_start = p;
                            while word_start > window_start
                                && bytes[word_start - 1].is_ascii_alphabetic()
                            {
                                word_start -= 1;
                            }
                            let word = &text[word_start..p];
                            if !matches!(
                                word,
                                "true" | "false" | "null" | "True" | "False" | "None"
                            ) {
                                return false;
                            }
                            word_start
                        };
                        let mut before_val = val_start;
                        while before_val > window_start
                            && matches!(bytes[before_val - 1], b' ' | b'\t' | b'\n' | b'\r')
                        {
                            before_val -= 1;
                        }
                        if before_val <= window_start {
                            return false;
                        }
                        match bytes[before_val - 1] {
                            b',' => state = BackCheck::Comma(before_val - 1),
                            b':' => {
                                let mut before_colon = before_val - 1;
                                while before_colon > window_start
                                    && matches!(
                                        bytes[before_colon - 1],
                                        b' ' | b'\t' | b'\n' | b'\r'
                                    )
                                {
                                    before_colon -= 1;
                                }
                                return before_colon > window_start
                                    && quote_matches_at(
                                        bytes,
                                        before_colon - 1,
                                        window_start,
                                        quote,
                                    );
                            }
                            b'[' => state = BackCheck::Opener(before_val - 1),
                            _ => return false,
                        }
                    }
                    BackCheck::Opener(open_pos) => {
                        let mut bb = open_pos;
                        while bb > window_start
                            && matches!(bytes[bb - 1], b' ' | b'\t' | b'\n' | b'\r')
                        {
                            bb -= 1;
                        }
                        if bb == 0 {
                            return true;
                        }
                        if bb <= window_start {
                            return false;
                        }
                        match bytes[bb - 1] {
                            b'[' => state = BackCheck::Opener(bb - 1),
                            b',' => state = BackCheck::Comma(bb - 1),
                            b':' => {
                                let mut before_colon = bb - 1;
                                while before_colon > window_start
                                    && matches!(
                                        bytes[before_colon - 1],
                                        b' ' | b'\t' | b'\n' | b'\r'
                                    )
                                {
                                    before_colon -= 1;
                                }
                                return before_colon > window_start
                                    && quote_matches_at(
                                        bytes,
                                        before_colon - 1,
                                        window_start,
                                        quote,
                                    );
                            }
                            b'=' => {
                                let mut ie = bb - 1;
                                while ie > window_start && matches!(bytes[ie - 1], b' ' | b'\t') {
                                    ie -= 1;
                                }
                                let mut is = ie;
                                while is > window_start
                                    && (bytes[is - 1].is_ascii_alphanumeric()
                                        || matches!(bytes[is - 1], b'_' | b'-'))
                                {
                                    is -= 1;
                                }
                                if is == ie {
                                    return false;
                                }
                                let mut bi = is;
                                while bi > window_start && matches!(bytes[bi - 1], b' ' | b'\t') {
                                    bi -= 1;
                                }
                                return bi == 0
                                    || (bi > window_start
                                        && matches!(bytes[bi - 1], b'\n' | b'\r'));
                            }
                            _ => return false,
                        }
                    }
                }
            }
        }
        if quote_start > 0 {
            // Require `quote_start` to sit at BOF or immediately after a validated
            // structural JSON/code delimiter (allowing horizontal and newline
            // whitespace for pretty-printed JSON like `[\n  "prefix token:..."]`).
            // Reject ambiguous non-structural boundaries regardless of whitespace
            // before or after the quote (e.g. `"hello; "Bearer`, `"hello; " Bearer`,
            // `"hello [ok],"Bearer`, `"multiline\n"Bearer`).
            let mut prev = quote_start;
            while prev > window_start && matches!(bytes[prev - 1], b' ' | b'\t' | b'\n' | b'\r') {
                prev -= 1;
            }
            if prev > 0 {
                if prev <= window_start {
                    return None;
                }
                let delim_byte = bytes[prev - 1];
                if !matches!(delim_byte, b':' | b'=' | b',' | b'{' | b'[' | b'(') {
                    return None;
                }
                if delim_byte == b',' {
                    if !back_context_is_structural(
                        bytes,
                        text,
                        BackCheck::Comma(prev - 1),
                        window_start,
                        quote,
                    ) {
                        return None;
                    }
                } else if matches!(delim_byte, b'[' | b'{') {
                    if !back_context_is_structural(
                        bytes,
                        text,
                        BackCheck::Opener(prev - 1),
                        window_start,
                        quote,
                    ) {
                        return None;
                    }
                } else {
                    let mut p = prev - 1;
                    while p > window_start
                        && (matches!(bytes[p - 1], b' ' | b'\t')
                            || (delim_byte == b':' && matches!(bytes[p - 1], b'\n' | b'\r')))
                    {
                        p -= 1;
                    }
                    if p <= window_start {
                        if p > 0 {
                            return None;
                        }
                    } else if !quote_matches_at(bytes, p - 1, window_start, quote) {
                        match delim_byte {
                            b':' => {
                                // Before `:` in JSON/object literals, an unquoted key
                                // must be a bare identifier immediately preceded by
                                // a validated `{`, a structural `,`, or BOF — never prose
                                // like `"hello: world:"`, `"hello, world:"`, or `"hello {world:"`.
                                let mut key_start = p;
                                while key_start > window_start
                                    && (bytes[key_start - 1].is_ascii_alphanumeric()
                                        || matches!(bytes[key_start - 1], b'_' | b'-'))
                                {
                                    key_start -= 1;
                                }
                                if key_start == p {
                                    return None;
                                }
                                let mut before_key = key_start;
                                while before_key > window_start
                                    && matches!(bytes[before_key - 1], b' ' | b'\t' | b'\n' | b'\r')
                                {
                                    before_key -= 1;
                                }
                                if before_key > 0 {
                                    if before_key <= window_start {
                                        return None;
                                    }
                                    match bytes[before_key - 1] {
                                        b'{' => {
                                            if !back_context_is_structural(
                                                bytes,
                                                text,
                                                BackCheck::Opener(before_key - 1),
                                                window_start,
                                                quote,
                                            ) {
                                                return None;
                                            }
                                        }
                                        b',' => {
                                            if !back_context_is_structural(
                                                bytes,
                                                text,
                                                BackCheck::Comma(before_key - 1),
                                                window_start,
                                                quote,
                                            ) {
                                                return None;
                                            }
                                        }
                                        _ => return None,
                                    }
                                }
                            }
                            _ => {
                                // For `=` or `(`, require a bare identifier preceded
                                // strictly by BOF or newline (never prose semicolons
                                // like `"hello;foo="Bearer password=" spaced_secret`).
                                let mut ident_start = p;
                                while ident_start > window_start
                                    && (bytes[ident_start - 1].is_ascii_alphanumeric()
                                        || matches!(bytes[ident_start - 1], b'_' | b'-'))
                                {
                                    ident_start -= 1;
                                }
                                if ident_start == p {
                                    return None;
                                }
                                let mut before_ident = ident_start;
                                while before_ident > window_start
                                    && matches!(bytes[before_ident - 1], b' ' | b'\t')
                                {
                                    before_ident -= 1;
                                }
                                if before_ident > 0
                                    && (before_ident <= window_start
                                        || !matches!(bytes[before_ident - 1], b'\n' | b'\r'))
                                {
                                    return None;
                                }
                            }
                        }
                    }
                }
            }
        }
        Some(quote)
    }

    /// Detect within a single 64-byte lookbehind window whether `pos` is enclosed
    /// inside a structurally opened string literal — either directly (`"token:..."`,
    /// `" token:..."`) or after plain prefix text inside a JSON/code string
    /// (`["prefix token:abcdefghiapiKeY=", "hello ..."]`,
    /// `[\n  "prefix token:abcdefghiapiKeY=", ...]`,
    /// `{"header":"prefix Bearer abcdefghiapiKeY=", ...}`).
    /// Never crosses newlines, closing container brackets, or earlier quote delimiters.
    fn enclosing_quote_in_window(
        text: &str,
        pos: usize,
        window_start: usize,
    ) -> Option<&'static str> {
        if let Some(q) = direct_enclosing_quote(text, pos, window_start) {
            return Some(q);
        }
        let bytes = text.as_bytes();
        let mut scan = pos;
        while scan > window_start {
            scan -= 1;
            let b = bytes[scan];
            if matches!(b, b'\n' | b'\r' | b'}' | b']') {
                return None;
            }
            if matches!(b, b'"' | b'\'' | b'`') {
                return direct_enclosing_quote(text, scan + 1, window_start);
            }
        }
        None
    }

    /// Detect within a single 64-byte scheme-relative lookbehind window whether
    /// a `Bearer`/`Basic` scheme starting at `scheme_start` is directly enclosed
    /// in a quote delimiter — either `"Bearer ..."` / `\"Bearer ...\"` /
    /// `'Bearer ...'` / `` `Bearer ...` `` or `"Authorization:Bearer ..."` /
    /// `"Authorization: Bearer ..."` / `"X-Token=Bearer ..."` /
    /// `"prefix Bearer ..."`.
    /// Never tracks line-wide quote parity across unrelated prose, so unmatched
    /// prose quotes and ASCII/Unicode apostrophes (`users'`, `café's`, `unmatched "`)
    /// can never suppress redaction of subsequent quoted credentials.
    fn enclosing_quote_for_scheme(text: &str, scheme_start: usize) -> Option<&'static str> {
        const MAX_LOOKBEHIND: usize = 64;
        let bytes = text.as_bytes();
        let window_start = scheme_start.saturating_sub(MAX_LOOKBEHIND);
        let mut anchor = scheme_start;
        let mut before_ws = anchor;
        while before_ws > window_start && matches!(bytes[before_ws - 1], b' ' | b'\t') {
            before_ws -= 1;
        }
        if before_ws > window_start && matches!(bytes[before_ws - 1], b':' | b'=') {
            let mut before_delim = before_ws - 1;
            while before_delim > window_start && matches!(bytes[before_delim - 1], b' ' | b'\t') {
                before_delim -= 1;
            }
            let mut header_start = before_delim;
            while header_start > window_start
                && (bytes[header_start - 1].is_ascii_alphanumeric()
                    || matches!(bytes[header_start - 1], b'_' | b'-'))
            {
                header_start -= 1;
            }
            if header_start < before_delim {
                anchor = header_start;
            }
        }
        enclosing_quote_in_window(text, anchor, window_start)
    }
    /// Return `true` in strictly O(1) bounded lookahead (never reading beyond
    /// `pos + q.len() + 64`) when `q` at `pos` looks like a closing string
    /// delimiter — followed by EOF/newline, or by optional horizontal whitespace
    /// and JSON/code structural separators up to EOF/newline/next `q` (such as
    /// `"}`, `" }`, `","user"`, `" , "user"`, `"}, "next"`), rather than an
    /// opening quote of a real credential body like `", sample_value"` or
    /// `" spaced_val"`.
    fn quote_looks_like_closing_delim(
        text: &str,
        pos: usize,
        q: &str,
        allow_inconclusive: bool,
    ) -> bool {
        let after_q = pos + q.len();
        let mut end_bound = text.len().min(after_q + 64);
        while end_bound > after_q && !text.is_char_boundary(end_bound) {
            end_bound -= 1;
        }
        let window = &text[after_q..end_bound];
        let reached_eof = end_bound == text.len();
        if window.is_empty() {
            return reached_eof;
        }
        let mut scan = 0;
        let mut saw_structural = false;
        let mut can_open_next_string = false;
        let mut last_json_sep = false;
        while scan < window.len() {
            if window[scan..].starts_with(q) {
                if !can_open_next_string {
                    return false;
                }
                // Require concrete evidence that `q` opens a subsequent JSON string
                // (e.g. `,"user":"alice"` or `, 42, "ok"]`), not the closing quote
                // of a quoted credential ending in a comma (e.g. `Bearer custom_token=", 42,"`).
                let after_open = scan + q.len();
                if after_open >= window.len() {
                    return !reached_eof && allow_inconclusive;
                }
                let wb = window.as_bytes();
                let is_ident_frag = |slice: &[u8]| {
                    !slice.is_empty()
                        && slice
                            .iter()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                };
                let mut i = after_open;
                while i < window.len() {
                    if window[i..].starts_with(q) {
                        let tail = window[i + q.len()..].trim_start_matches([' ', '\t']);
                        if tail.is_empty() {
                            // If the closing quote landed right at the 64-byte boundary
                            // (before EOF), accept when already inside a verified
                            // enclosing quote or when the enclosed body is a valid
                            // identifier fragment, while rejecting EOF cases like `", 42," "foo"`.
                            return !reached_eof
                                && (allow_inconclusive || is_ident_frag(&wb[after_open..i]));
                        }
                        if q.len() == 2 && tail.as_bytes()[0] == q.as_bytes()[1] {
                            return true;
                        }
                        return tail.chars().next().is_some_and(|c| {
                            c == '\n' || c == '\r' || matches!(c, ',' | ':' | '}' | ']')
                        });
                    }
                    if matches!(wb[i], b'\n' | b'\r') {
                        return false;
                    }
                    if q.len() == 1 && wb[i] == b'\\' {
                        i += 1;
                        if let Some(esc) = window[i..].chars().next() {
                            i += esc.len_utf8();
                        }
                        continue;
                    }
                    if q.len() == 2 && window[i..].starts_with("\\\\") {
                        i += 2;
                        continue;
                    }
                    let Some(c) = window[i..].chars().next() else {
                        break;
                    };
                    i += c.len_utf8();
                }
                // Unclosed within the 64-byte window: accept only if truncated before EOF
                // and either we are already inside a verified enclosing quote or the
                // ENTIRE observed fragment satisfies the identifier rule (so
                // `", 42,"trailing_ok followed by prose...` is rejected). For escaped
                // quotes (`\"`), allow a single trailing `\` split right across byte 64.
                let body_end = if q.len() == 2 && !reached_eof && wb.last() == Some(&b'\\') {
                    wb.len() - 1
                } else {
                    wb.len()
                };
                return !reached_eof
                    && (allow_inconclusive || is_ident_frag(&wb[after_open..body_end]));
            }
            let Some(ch) = window[scan..].chars().next() else {
                break;
            };
            if ch == '\n' || ch == '\r' {
                return true;
            }
            if q.len() == 2 && ch == q.as_bytes()[1] as char {
                return saw_structural;
            }
            if matches!(ch, ',' | ';' | ':' | '}' | ']' | ')') {
                saw_structural = true;
                can_open_next_string = matches!(ch, ',' | ';' | ':');
                last_json_sep = matches!(ch, ',' | ':');
                scan += ch.len_utf8();
                continue;
            }
            if matches!(ch, '{' | '[') {
                if saw_structural {
                    can_open_next_string = true;
                    last_json_sep = ch == '[';
                    scan += ch.len_utf8();
                    continue;
                }
                return false;
            }
            if ch == ' ' || ch == '\t' {
                scan += 1;
                continue;
            }
            if last_json_sep {
                // After a JSON separator (e.g. `["prefix token:abc=" , 42]`,
                // `["prefix token:abc=", true]`, `["prefix token:abc=", null]`),
                // recognize an unquoted JSON scalar only when terminated by EOF,
                // newline, or JSON container/element punctuation (`,`, `}`, `]`) —
                // never non-JSON punctuation like `;` or `)` or a closing `q`.
                let rem = &window[scan..];
                let scalar_len = if let Some(lit) = ["true", "false", "null"]
                    .iter()
                    .find(|&&lit| rem.starts_with(lit))
                {
                    Some(lit.len())
                } else if matches!(ch, '-' | '0'..='9') {
                    let mut n = 0;
                    let rb = rem.as_bytes();
                    if rb.first() == Some(&b'-') {
                        n += 1;
                    }
                    let digits_start = n;
                    while n < rb.len() && rb[n].is_ascii_digit() {
                        n += 1;
                    }
                    if n > digits_start {
                        if n < rb.len() && rb[n] == b'.' {
                            let frac_start = n + 1;
                            let mut f = frac_start;
                            while f < rb.len() && rb[f].is_ascii_digit() {
                                f += 1;
                            }
                            if f > frac_start {
                                n = f;
                            }
                        }
                        if n < rb.len() && matches!(rb[n], b'e' | b'E') {
                            let mut e = n + 1;
                            if e < rb.len() && matches!(rb[e], b'+' | b'-') {
                                e += 1;
                            }
                            let exp_start = e;
                            while e < rb.len() && rb[e].is_ascii_digit() {
                                e += 1;
                            }
                            if e > exp_start {
                                n = e;
                            }
                        }
                        Some(n)
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(len) = scalar_len {
                    let after_scalar = scan + len;
                    if after_scalar == window.len() {
                        return reached_eof || allow_inconclusive;
                    }
                    if window[after_scalar..].starts_with(q) {
                        return false;
                    }
                    if allow_inconclusive
                        && !reached_eof
                        && matches!(
                            &window[after_scalar..],
                            "." | "e" | "E" | "e+" | "e-" | "E+" | "E-"
                        )
                    {
                        return true;
                    }
                    let next_after = window[after_scalar..].chars().next();
                    if next_after.is_some_and(|c| c.is_whitespace() || matches!(c, ',' | '}' | ']'))
                    {
                        // Also make sure a trailing space is not immediately followed by `q`
                        // (e.g. `password=", 42 "`).
                        let tail = window[after_scalar..].trim_start_matches([' ', '\t']);
                        if tail.is_empty() {
                            return reached_eof || allow_inconclusive;
                        }
                        if tail.starts_with(q) {
                            return false;
                        }
                        if tail
                            .chars()
                            .next()
                            .is_some_and(|c| c == '\n' || c == '\r' || matches!(c, ',' | '}' | ']'))
                        {
                            // Advance past the scalar so the outer loop validates
                            // what follows `,`/`}`/`]` (rejecting quoted credentials like
                            // `Bearer custom_token=", 42, private_value"` and `", 42]"`).
                            scan = after_scalar;
                            last_json_sep = false;
                            continue;
                        }
                    }
                } else if allow_inconclusive
                    && !reached_eof
                    && (["true", "false", "null"]
                        .iter()
                        .any(|lit| lit.starts_with(rem))
                        || rem == "-")
                {
                    return true;
                }
            }
            return false;
        }
        reached_eof || (allow_inconclusive && saw_structural)
    }
    fn is_enclosing_closing_quote(text: &str, pos: usize, enclosing_quote: Option<&str>) -> bool {
        let Some(eq) = enclosing_quote else {
            return false;
        };
        if !text[pos..].starts_with(eq) {
            return false;
        }
        if quote_looks_like_closing_delim(text, pos, eq, true) {
            return true;
        }
        let after_q = pos + eq.len();
        if text[after_q..].starts_with([' ', '\t']) {
            // Trailing prose after an enclosing closing quote (e.g.
            // `"Bearer abc=" trailing_ok`) has no matching closing quote on the
            // rest of the line, whereas a whitespace-leading quoted credential
            // (`password=" spaced_val"`) is closed by a matching `eq`.
            let has_closing = if eq.len() == 2 {
                let q = eq.as_bytes()[1] as char;
                let close = find_closing_escaped_quote(text, after_q, q);
                close < text.len() && text[close..].starts_with(eq)
            } else {
                let q = eq.as_bytes()[0] as char;
                let close = find_closing_quote(text, after_q, q);
                close < text.len() && text[close..].starts_with(eq)
            };
            return !has_closing;
        }
        false
    }
    fn has_quoted_rhs(text: &str, pos: usize) -> (bool, bool) {
        let rest = &text[pos..];
        let q = if rest.starts_with("\\\"") {
            Some("\\\"")
        } else if rest.starts_with("\\'") {
            Some("\\'")
        } else if rest.starts_with('"') {
            Some("\"")
        } else if rest.starts_with('\'') {
            Some("'")
        } else if rest.starts_with('`') {
            Some("`")
        } else {
            None
        };
        match q {
            Some(delim) => (
                true,
                !quote_looks_like_closing_delim(text, pos, delim, false),
            ),
            None => (false, false),
        }
    }
    const SCHEME_PROSE_NOUNS: &[&str] = &[
        "token",
        "tokens",
        "auth",
        "authentication",
        "authorization",
        "header",
        "headers",
        "scheme",
        "credential",
        "credentials",
    ];
    fn cached_scan_ident_segment(text: &str, from: usize, cache: &mut (usize, usize)) -> usize {
        if from >= cache.0 && from < cache.1 {
            return cache.1;
        }
        let end = scan_ident_segment(text, from);
        if end > cache.1 {
            *cache = (from, end);
        }
        end
    }
    /// Match a standalone credential prefix at `pos` using the exact token span
    /// rules shared by the main scrubber, `first_prefix_offset`, and
    /// `scrub_prefix_chain`.
    fn standalone_prefix_token_end(text: &str, lower: &str, pos: usize) -> Option<usize> {
        if let Some(&first) = lower.as_bytes().get(pos) {
            if matches!(first, b'g' | b's' | b'x' | b'n' | b'o') {
                let rest = &lower[pos..];
                if let Some(end) = PREFIXES.iter().find_map(|p| {
                    if !rest.starts_with(p) {
                        return None;
                    }
                    if *p == "oue_"
                        && rest[p.len()..]
                            .bytes()
                            .take_while(u8::is_ascii_hexdigit)
                            .count()
                            < 8
                    {
                        return None;
                    }
                    Some(skip(text, pos, |c| {
                        c.is_ascii_alphanumeric() || "_-.".contains(c)
                    }))
                }) {
                    return Some(end);
                }
            }
        }
        if let Some(&first) = text.as_bytes().get(pos) {
            if matches!(first, b'A' | b'e') {
                let orig_rest = &text[pos..];
                return EXACT_PREFIXES.iter().find_map(|p| {
                    if !orig_rest.starts_with(p) {
                        return None;
                    }
                    if matches!(*p, "AKIA" | "ASIA")
                        && !orig_rest
                            .as_bytes()
                            .get(p.len())
                            .is_some_and(u8::is_ascii_alphanumeric)
                    {
                        return None;
                    }
                    let end = if *p == "eyJ" {
                        skip(text, pos, |c| {
                            c.is_ascii_alphanumeric() || "_-.".contains(c)
                        })
                    } else {
                        skip(text, pos, |c| c.is_ascii_alphanumeric() || "_-".contains(c))
                    };
                    (end.saturating_sub(pos) >= p.len() + 8).then_some(end)
                });
            }
        }
        None
    }
    /// Parse a credential key assignment prefix (`<key>[:=]<ws>`) starting at `pos`.
    /// Returns `Ok(after_sep)` when a valid assignment prefix is found, or `Err(failed_until)`
    /// indicating the byte offset up to which an unquoted non-matching token/chain was already
    /// examined so the caller avoids quadratic rescanning on long punctuation runs.
    fn parse_key_assignment_prefix(
        text: &str,
        lower: &str,
        pos: usize,
        reject_base64_padding: bool,
        enclosing_quote: Option<&str>,
        ident_cache: &mut (usize, usize),
    ) -> Result<usize, usize> {
        let mut cur = pos;
        let open_quote = if text[cur..].starts_with("\\\"") {
            Some("\\\"")
        } else if text[cur..].starts_with("\\'") {
            Some("\\'")
        } else if text[cur..].starts_with('"') {
            Some("\"")
        } else if text[cur..].starts_with('\'') {
            Some("'")
        } else if text[cur..].starts_with('`') {
            Some("`")
        } else {
            None
        };
        if let Some(q) = open_quote {
            cur += q.len();
        }
        let mut ident_end = cached_scan_ident_segment(text, cur, ident_cache);
        if ident_end == cur {
            return Err(pos);
        }
        const COMPOUND_KEY_PREFIXES: &[&str] = &[
            "access",
            "refresh",
            "auth",
            "bearer",
            "session",
            "client",
            "api",
            "app",
            "user",
            "db",
            "database",
            "admin",
            "root",
            "service",
            "bot",
            "oauth",
            "jwt",
            "id",
            "csrf",
            "xsrf",
            "webhook",
            "signing",
            "encryption",
            "master",
            "private",
            "secret",
            "github",
            "gitlab",
            "aws",
            "gcp",
            "azure",
            "stripe",
            "slack",
            "nostr",
            "http",
            "header",
            "config",
            "x",
        ];
        let classify_ident = |ident: &str| -> Option<(bool, bool)> {
            let mut is_exact_key = false;
            let mut is_known_compound_key = false;
            let has_key_suffix = KEYS.iter().any(|key| {
                ident.strip_suffix(key).is_some_and(|prefix| {
                    if prefix.is_empty() {
                        is_exact_key = true;
                        return true;
                    }
                    let mut prefix_segments = prefix
                        .split(|c: char| !c.is_ascii_alphanumeric())
                        .filter(|seg| !seg.is_empty())
                        .peekable();
                    let all_known_prefix_segments = prefix_segments.peek().is_some()
                        && prefix_segments.all(|seg| COMPOUND_KEY_PREFIXES.contains(&seg));
                    let is_base64_std = ident
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'));
                    let is_base64_url = ident
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
                    let could_be_padded_base64 = is_base64_std || is_base64_url;
                    if !could_be_padded_base64 || all_known_prefix_segments {
                        is_known_compound_key = true;
                    }
                    true
                })
            });
            has_key_suffix.then_some((is_exact_key, is_known_compound_key))
        };
        // Scan forward in a single pass stopping immediately at the FIRST
        // recognized credential prefix (`ghp_`, `sk-`, `oue_<>=8 hex>`, `AKIA<alnum>`,
        // `eyJ...`, etc.), using the exact same recognition rules as the main
        // scrubber so inputs such as `"!!ghp_example".repeat(n)` and `"oue_".repeat(n)`
        // stay strictly O(n).
        let first_prefix_offset = |orig_seg: &str, seg: &str| -> Option<usize> {
            let bytes = seg.as_bytes();
            let mut idx = 0;
            while idx < bytes.len() {
                let boundary_ok = idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric();
                if boundary_ok && standalone_prefix_token_end(orig_seg, seg, idx).is_some() {
                    return Some(idx);
                }
                idx += 1;
            }
            None
        };
        let mut classified = classify_ident(&lower[cur..ident_end]);
        let first_ident_end = ident_end;
        let mut max_scanned = ident_end;
        // Support colon-separated qualified keys such as `"client_secret:access_token"= val`
        // and key-only colon chains like `secret:custom_token= val`:
        // - Inside a quoted key (`open_quote = Some(q)`), keep extending across internal `:`
        //   segments until the closing quote `q` is reached even when an earlier segment
        //   (e.g. `client_secret`) is itself a recognized key.
        // - For unquoted keys that already match a recognized key (`classified.is_some()`),
        //   extend across immediately adjacent `:seg` segments ONLY while each consecutive
        //   segment is itself a recognized key followed by `=` or `:`. Never skip past a
        //   non-key segment (e.g. `token:plain_first_val:secret="second"` or
        //   `Bearer plain_val:secret="second"`), so earlier values before a nested `:key=`
        //   assignment are always redacted at their own boundary.
        if let Some(q) = open_quote {
            while !text[ident_end..].starts_with(q) && text[ident_end..].starts_with(':') {
                let after_colon = ident_end + 1;
                let next_end = scan_ident_segment(text, after_colon);
                if next_end == after_colon {
                    break;
                }
                ident_end = next_end;
                max_scanned = max_scanned.max(ident_end);
            }
            classified = classify_ident(&lower[cur..ident_end]);
        } else if classified.is_some_and(|(is_exact, _)| is_exact)
            && text[ident_end..].starts_with(':')
        {
            let mut probe = ident_end;
            let mut extended = false;
            while text[probe..].starts_with(':') {
                let after_colon = probe + 1;
                let next_end = scan_ident_segment(text, after_colon);
                if next_end == after_colon
                    || first_prefix_offset(
                        &text[after_colon..next_end],
                        &lower[after_colon..next_end],
                    )
                    .is_some()
                {
                    break;
                }
                let seg = &lower[after_colon..next_end];
                let after_ws = skip(text, next_end, |ch| ch == ' ' || ch == '\t');
                let next_is_eq = text[after_ws..].starts_with('=');
                let next_is_colon = text[after_ws..].starts_with(':');
                let eq_is_assignment = next_is_eq && {
                    let after_eq = skip(text, after_ws + 1, |ch| ch == ' ' || ch == '\t');
                    if after_eq >= text.len()
                        || text[after_eq..].starts_with('=')
                        || is_enclosing_closing_quote(text, after_eq, enclosing_quote)
                    {
                        false
                    } else if let Some((seg_is_exact, seg_is_known_compound)) = classify_ident(seg)
                    {
                        let eq_next_ch = text[after_eq..].chars().next().unwrap_or('\n');
                        if eq_next_ch.is_whitespace() || matches!(eq_next_ch, ',' | ';' | '}' | ')')
                        {
                            false
                        } else {
                            let (eq_rhs_is_quoted_delim, eq_rhs_is_quoted) =
                                has_quoted_rhs(text, after_eq);
                            let had_ws_before_eq = after_ws > next_end;
                            let looks_like_padding = !had_ws_before_eq
                                && !seg_is_exact
                                && !seg_is_known_compound
                                && ((after_eq > after_ws + 1 && !eq_rhs_is_quoted)
                                    || (after_eq == after_ws + 1
                                        && eq_rhs_is_quoted_delim
                                        && !eq_rhs_is_quoted));
                            !looks_like_padding
                        }
                    } else {
                        false
                    }
                };
                let can_extend = eq_is_assignment || (next_is_colon && KEYS.contains(&seg));
                if !can_extend {
                    break;
                }
                probe = next_end;
                ident_end = next_end;
                max_scanned = max_scanned.max(probe);
                extended = true;
                if next_is_eq {
                    break;
                }
            }
            if extended {
                classified = classify_ident(&lower[cur..ident_end]);
            }
        }
        // Only skip over `cur..max_scanned` on failure when no assignment delimiter
        // immediately follows the first segment of a quoted prefix (e.g.
        // `"token=sample123"` or `\"token:value\"` must still allow the inner
        // assignment to be scanned at `cur`).
        let miss_until = if open_quote.is_some() && text[first_ident_end..].starts_with(['=', ':'])
        {
            pos
        } else {
            max_scanned
        };
        let Some((is_exact_key, is_known_compound_key)) = classified else {
            return Err(miss_until);
        };
        let mut after = ident_end;
        if let Some(q) = open_quote {
            if !text[after..].starts_with(q) {
                return Err(miss_until);
            }
            after += q.len();
        }
        let after_quote = after;
        after = skip(text, after, |c| c == ' ' || c == '\t');
        let had_ws_before_delim = after > after_quote;
        let Some(delim) = text[after..]
            .chars()
            .next()
            .filter(|&c| matches!(c, '=' | ':'))
        else {
            return Err(miss_until);
        };
        let after_sep = skip(text, after + delim.len_utf8(), |c| c == ' ' || c == '\t');
        if after_sep >= text.len() {
            return Err(miss_until);
        }
        // When parsing inside an enclosing quoted scheme (e.g.
        // `{"authorization":"Bearer abcdefghiapiKeY="}`), reject the enclosing
        // closing quote at `after_sep` so it is never mistaken for the opening
        // quote of an assignment value.
        if is_enclosing_closing_quote(text, after_sep, enclosing_quote) {
            return Err(miss_until);
        }
        let next_ch = text[after_sep..].chars().next().unwrap_or('\n');
        let (rhs_is_quoted_delimiter, rhs_is_quoted) = has_quoted_rhs(text, after_sep);
        // When invoked inside a scheme (`Bearer` / `Basic`) or nested assignment,
        // distinguish trailing base64 padding (`=` / `==`) — including immediately
        // before a truncated closing quote like `Bearer abcdefghiapiKeY="}` — from
        // genuine key-value assignments. An explicit quoted value after `=`
        // (e.g. `Bearer custom_token= "sample123"`) is always treated as an
        // assignment rather than trailing prose.
        if reject_base64_padding
            && ((delim == '='
                && (next_ch == '='
                    || (open_quote.is_none()
                        && !had_ws_before_delim
                        && !is_exact_key
                        && !is_known_compound_key
                        && ((after_sep > after + 1 && !rhs_is_quoted)
                            || (after_sep == after + 1
                                && rhs_is_quoted_delimiter
                                && !rhs_is_quoted)))))
                || (delim == ':'
                    && open_quote.is_none()
                    && !had_ws_before_delim
                    && after_sep == after + 1
                    && !rhs_is_quoted
                    && !is_exact_key
                    && !is_known_compound_key))
        {
            return Err(miss_until);
        }
        if next_ch.is_whitespace() || matches!(next_ch, ',' | ';' | '}' | ')') {
            return Err(miss_until);
        }
        Ok(after_sep)
    }

    fn match_scheme_ws(text: &str, lower: &str, from: usize) -> Option<(usize, usize)> {
        for sch in SCHEMES {
            if lower[from..].starts_with(sch) {
                let ws_end = skip(text, from + sch.len(), |c| c == ' ' || c == '\t');
                if ws_end > from + sch.len() {
                    return Some((sch.len(), ws_end));
                }
            }
        }
        None
    }

    fn quoted_value_span(
        text: &str,
        lower: &str,
        after_sep: usize,
    ) -> Option<(usize, usize, &'static str)> {
        if let Some(quote) = text[after_sep..]
            .strip_prefix('\\')
            .and_then(|rest| rest.chars().next())
            .filter(|&c| matches!(c, '"' | '\''))
        {
            let open_delim = if quote == '"' { "\\\"" } else { "\\'" };
            let outer_end = find_closing_escaped_quote(text, after_sep + 2, quote);
            let val_start = skip(text, after_sep + 2, |c| c == ' ' || c == '\t').min(outer_end);
            if outer_end > val_start {
                let mut redact_start = val_start;
                for sch in SCHEMES {
                    if lower[val_start..outer_end].starts_with(sch) {
                        let ws_end = skip(text, val_start + sch.len(), |c| c == ' ' || c == '\t')
                            .min(outer_end);
                        if ws_end > val_start + sch.len() && outer_end > ws_end {
                            redact_start = ws_end;
                            break;
                        }
                    }
                }
                return Some((redact_start, outer_end, open_delim));
            }
            return None;
        }
        if let Some(quote) = text[after_sep..]
            .chars()
            .next()
            .filter(|&c| matches!(c, '"' | '\'' | '`'))
        {
            let open_delim = match quote {
                '"' => "\"",
                '\'' => "'",
                _ => "`",
            };
            let outer_end = find_closing_quote(text, after_sep + 1, quote);
            let val_start = skip(text, after_sep + 1, |c| c == ' ' || c == '\t').min(outer_end);
            if outer_end > val_start {
                // Bound scheme parsing strictly to the outer quoted value and
                // replace the entire scheme argument through `outer_end` so
                // nested quotes (e.g. `token="Bearer 'abc'" keep`) never leave
                // unbalanced inner delimiters across repeated passes.
                let mut redact_start = val_start;
                for sch in SCHEMES {
                    if lower[val_start..outer_end].starts_with(sch) {
                        let ws_end = skip(text, val_start + sch.len(), |c| c == ' ' || c == '\t')
                            .min(outer_end);
                        if ws_end > val_start + sch.len() && outer_end > ws_end {
                            redact_start = ws_end;
                            break;
                        }
                    }
                }
                return Some((redact_start, outer_end, open_delim));
            }
            return None;
        }
        None
    }

    /// Single-pass linear end-of-value scanner shared by unquoted scheme arguments
    /// and unquoted key-assignment values.
    ///
    /// Scans forward once for either a standard value terminator or a `:` / `=`
    /// delimiter introducing a nested scheme (`:Bearer `, `=Bearer `, `:Basic `)
    /// or key assignment (`:secret="opaque"`, `:accessToken="opaque"`,
    /// `:secret= "opaque"`, `:"secret"="opaque"`, `:\`secret\`= "opaque"`,
    /// `:\"secret\"=\"opaque\"`), including at `pos == start` (e.g.
    /// `token=:Bearer val`, `token==secret="val"`), stopping before the delimiter
    /// so all credentials are redacted cleanly and repeated chains such as
    /// `"token=ghp_example:".repeat(n)`, `"Bearer ghp_example:".repeat(n)`,
    /// `"token=plain:".repeat(n)`, `"token=:".repeat(n)`, and `"Bearer :".repeat(n)`
    /// stay strictly O(n).
    fn unquoted_value_end(
        text: &str,
        lower: &str,
        start: usize,
        enclosing_quote: Option<&str>,
        ident_cache: &mut (usize, usize),
    ) -> usize {
        let mut scan = start;
        while let Some(rel) = text[scan..].find(|c: char| {
            c.is_whitespace()
                || matches!(c, ':' | '=' | '"' | '\'' | ',' | ';' | '}' | ')')
                || (enclosing_quote == Some("`") && c == '`')
        }) {
            let pos = scan + rel;
            let delim = text.as_bytes()[pos];
            if delim != b':' && delim != b'=' {
                // Inside a JSON-escaped string (either directly enclosed in `\"` / `\'`
                // or terminated by an escaped closing delimiter like `\",\"`), stop
                // BEFORE the escaping backslash so serialized JSON stays valid and
                // idempotent.
                if matches!(delim, b'"' | b'\'') && pos > start {
                    let esc_q = if delim == b'"' { "\\\"" } else { "\\'" };
                    let bs = text[start..pos]
                        .bytes()
                        .rev()
                        .take_while(|&b| b == b'\\')
                        .count();
                    if bs % 4 == 1
                        && (enclosing_quote == Some(esc_q)
                            || quote_looks_like_closing_delim(text, pos - 1, esc_q, false))
                    {
                        return pos - 1;
                    }
                }
                return pos;
            }
            let seg_start = pos + 1;
            if match_scheme_ws(text, lower, seg_start).is_some() {
                return pos;
            }
            let rest_after_delim = &text[seg_start..];
            if rest_after_delim.starts_with(['"', '\'', '`'])
                || rest_after_delim.starts_with("\\\"")
                || rest_after_delim.starts_with("\\'")
            {
                if parse_key_assignment_prefix(
                    text,
                    lower,
                    seg_start,
                    false,
                    enclosing_quote,
                    ident_cache,
                )
                .is_ok()
                {
                    return pos;
                }
                scan = seg_start;
                continue;
            }
            let seg_end = scan_ident_segment(text, seg_start);
            if seg_end > seg_start {
                if segment_has_key_suffix(&lower[seg_start..seg_end]) {
                    let after_ws = skip(text, seg_end, |c| c == ' ' || c == '\t');
                    if text[after_ws..].starts_with(['=', ':']) {
                        let after_nested_sep = skip(text, after_ws + 1, |c| c == ' ' || c == '\t');
                        if after_nested_sep < text.len()
                            && !is_enclosing_closing_quote(text, after_nested_sep, enclosing_quote)
                            && !text[after_nested_sep..].chars().next().is_none_or(|c| {
                                c.is_whitespace() || matches!(c, ',' | ';' | '}' | ')')
                            })
                        {
                            return pos;
                        }
                    }
                }
                scan = seg_end;
                continue;
            }
            scan = pos + 1;
        }
        text.len()
    }

    fn scheme_argument_span(
        text: &str,
        lower: &str,
        scheme_start: usize,
        sch_len: usize,
        ws_end: usize,
        enclosing_quote: Option<&str>,
        ident_cache: &mut (usize, usize),
    ) -> Option<(usize, usize, Option<&'static str>)> {
        if !is_enclosing_closing_quote(text, ws_end, enclosing_quote) {
            if let Some(quote) = text[ws_end..]
                .strip_prefix('\\')
                .and_then(|rest| rest.chars().next())
                .filter(|&c| matches!(c, '"' | '\''))
            {
                let open_delim = if quote == '"' { "\\\"" } else { "\\'" };
                let val_start = skip(text, ws_end + 2, |c| c == ' ' || c == '\t');
                let end = find_closing_escaped_quote(text, val_start, quote);
                if end > val_start {
                    return Some((val_start, end, Some(open_delim)));
                }
                return None;
            }
            if let Some(quote) = text[ws_end..]
                .chars()
                .next()
                .filter(|&c| matches!(c, '"' | '\'' | '`'))
            {
                let open_delim = match quote {
                    '"' => "\"",
                    '\'' => "'",
                    _ => "`",
                };
                let val_start = skip(text, ws_end + 1, |c| c == ' ' || c == '\t');
                let end = find_closing_quote(text, val_start, quote);
                if end > val_start {
                    return Some((val_start, end, Some(open_delim)));
                }
                return None;
            }
        }
        let end = unquoted_value_end(text, lower, ws_end, enclosing_quote, ident_cache);
        if end > ws_end {
            // Do not clobber ordinary English prose like
            // `"Accepts any non-empty bearer token"` or
            // `"Missing basic auth header"` when the scheme word
            // is lowercase and not preceded by a header delimiter
            // (`:` / `=`). Still redact `Authorization: bearer ...`,
            // capitalized `Bearer ...`, quoted values, and any
            // non-prose token.
            let scheme_is_lowercase = text[scheme_start..scheme_start + sch_len]
                .chars()
                .all(|c| c.is_ascii_lowercase());
            let bytes = text.as_bytes();
            let min_p = scheme_start.saturating_sub(64);
            let mut p = scheme_start;
            while p > min_p && bytes[p - 1].is_ascii_whitespace() {
                p -= 1;
            }
            let after_header_delim = p > min_p && matches!(bytes[p - 1], b':' | b'=');
            let word = lower[ws_end..end].trim_end_matches('.');
            if scheme_is_lowercase && !after_header_delim && SCHEME_PROSE_NOUNS.contains(&word) {
                return None;
            }
            return Some((ws_end, end, None));
        }
        None
    }

    /// Iteratively peel arbitrary chains of nested `Bearer`/`Basic` schemes and
    /// credential key assignments (e.g. `Bearer token: Bearer token: ... sample123`,
    /// `token=accessToken="sample_value"`, `token="secret"="sample_value"`)
    /// in O(1) stack space and O(n) time. Returns `Ok((val_start, end, open_delim))`
    /// for the innermost credential span and any opening quote delimiter skipped
    /// by the value parser, or `Err(furthest_after_sep)` when the chain
    /// terminates in an empty value (e.g. `""`) so the caller can skip past the
    /// already-examined prefix in O(1) while preserving trailing-secret detection.
    fn value_span_after_sep(
        text: &str,
        lower: &str,
        mut after_sep: usize,
        mut enclosing_quote: Option<&str>,
        ident_cache: &mut (usize, usize),
    ) -> Result<(usize, usize, Option<&'static str>), usize> {
        loop {
            if let Ok(next_sep) = parse_key_assignment_prefix(
                text,
                lower,
                after_sep,
                true,
                enclosing_quote,
                ident_cache,
            ) {
                after_sep = next_sep;
                continue;
            }
            if !is_enclosing_closing_quote(text, after_sep, enclosing_quote) {
                if let Some((val_start, end, open_delim)) =
                    quoted_value_span(text, lower, after_sep)
                {
                    return Ok((val_start, end, Some(open_delim)));
                }
            }
            if let Some((sch_len, ws_end)) = match_scheme_ws(text, lower, after_sep) {
                let scheme_enclosing =
                    enclosing_quote.or_else(|| enclosing_quote_for_scheme(text, after_sep));
                if let Ok(next_sep) = parse_key_assignment_prefix(
                    text,
                    lower,
                    ws_end,
                    true,
                    scheme_enclosing,
                    ident_cache,
                ) {
                    enclosing_quote = scheme_enclosing;
                    after_sep = next_sep;
                    continue;
                }
                if let Some(span) = scheme_argument_span(
                    text,
                    lower,
                    after_sep,
                    sch_len,
                    ws_end,
                    scheme_enclosing,
                    ident_cache,
                ) {
                    return Ok(span);
                }
                return Err(ws_end);
            }
            let end = unquoted_value_end(text, lower, after_sep, enclosing_quote, ident_cache);
            if end > after_sep {
                return Ok((after_sep, end, None));
            }
            return Err(after_sep);
        }
    }

    fn scheme_value_span(
        text: &str,
        lower: &str,
        from: usize,
        ident_cache: &mut (usize, usize),
    ) -> Result<(usize, usize, Option<&'static str>), usize> {
        let Some((sch_len, ws_end)) = match_scheme_ws(text, lower, from) else {
            return Err(from);
        };
        let enclosing_quote = enclosing_quote_for_scheme(text, from);
        if let Ok(after_sep) =
            parse_key_assignment_prefix(text, lower, ws_end, true, enclosing_quote, ident_cache)
        {
            return value_span_after_sep(text, lower, after_sep, enclosing_quote, ident_cache);
        }
        scheme_argument_span(
            text,
            lower,
            from,
            sch_len,
            ws_end,
            enclosing_quote,
            ident_cache,
        )
        .ok_or(ws_end)
    }

    /// Scrub standalone credential prefixes anywhere inside an assignment or scheme
    /// prefix slice (such as nested `Bearer ghp_..._token=`, `token=ghp_..._token=`,
    /// escaped JSON keys `\"ghp_..._token\": `, or dot-qualified keys
    /// `OUE_CONFIG.ghp_..._token=`) without touching ordinary env-var key names
    /// like `OUE_API_KEY`, `OUE_CONFIG.access_token`, or `ASIA_ACCESS_TOKEN`.
    fn scrub_prefix_chain(slice: &str, slice_lower: &str) -> String {
        let mut res = String::with_capacity(slice.len());
        let mut k = 0;
        while k < slice.len() {
            let prev_alnum = slice[..k]
                .chars()
                .next_back()
                .is_some_and(|c| c.is_ascii_alphanumeric());
            if !prev_alnum {
                if let Some(end) = standalone_prefix_token_end(slice, slice_lower, k) {
                    res.push_str("[REDACTED]");
                    k = end;
                    continue;
                }
            }
            let ch = slice[k..].chars().next().unwrap();
            res.push(ch);
            k += ch.len_utf8();
        }
        res
    }

    /// When collapsing a nested credential chain drops an opening quote delimiter
    /// returned by the value parser (`open_delim`), also consume its matching
    /// closing delimiter at `end` so the collapsed output never leaves an
    /// unmatched trailing quote/backtick even when `quoted_value_span` or
    /// `scheme_argument_span` skipped leading whitespace or a `Bearer`/`Basic` prefix.
    fn consume_matched_nested_close(text: &str, end: usize, open_delim: Option<&str>) -> usize {
        if let Some(delim) = open_delim {
            if end < text.len() && text[end..].starts_with(delim) {
                return end + delim.len();
            }
        }
        end
    }

    let lower = text.to_ascii_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    let mut key_miss_until: usize = 0;
    let mut ident_cache: (usize, usize) = (0, 0);
    'outer: while i < text.len() {
        let rest = &lower[i..];
        let prev_alnum = text[..i]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric());
        if !prev_alnum {
            if let Some(end) = standalone_prefix_token_end(text, &lower, i) {
                let key_enclosing = enclosing_quote_in_window(text, i, i.saturating_sub(64));
                let is_sensitive_key_assignment = if i >= key_miss_until {
                    match parse_key_assignment_prefix(
                        text,
                        &lower,
                        i,
                        false,
                        key_enclosing,
                        &mut ident_cache,
                    ) {
                        Ok(_) => true,
                        Err(failed_until) => {
                            key_miss_until = key_miss_until.max(failed_until);
                            false
                        }
                    }
                } else {
                    false
                };
                if !is_sensitive_key_assignment {
                    out.push_str("[REDACTED]");
                    i = end;
                    continue 'outer;
                }
            }
            match scheme_value_span(text, &lower, i, &mut ident_cache) {
                Ok((val_start, end, open_delim)) => {
                    let scrubbed_prefix =
                        scrub_prefix_chain(&text[i..val_start], &lower[i..val_start]);
                    let final_end = if scrubbed_prefix.contains("[REDACTED]") {
                        let ws_start = skip(text, i, |c| c.is_ascii_alphanumeric());
                        let arg_start = skip(text, ws_start, |c| c == ' ' || c == '\t');
                        out.push_str(&text[i..arg_start]);
                        consume_matched_nested_close(text, end, open_delim)
                    } else {
                        out.push_str(&scrubbed_prefix);
                        end
                    };
                    out.push_str("[REDACTED]");
                    i = final_end;
                    continue 'outer;
                }
                Err(furthest) if furthest > i => {
                    out.push_str(&scrub_prefix_chain(&text[i..furthest], &lower[i..furthest]));
                    i = furthest;
                    continue 'outer;
                }
                Err(_) => {}
            }
            if i >= key_miss_until {
                let key_enclosing = enclosing_quote_in_window(text, i, i.saturating_sub(64));
                match parse_key_assignment_prefix(
                    text,
                    &lower,
                    i,
                    false,
                    key_enclosing,
                    &mut ident_cache,
                ) {
                    Ok(after_sep) => {
                        match value_span_after_sep(
                            text,
                            &lower,
                            after_sep,
                            key_enclosing,
                            &mut ident_cache,
                        ) {
                            Ok((val_start, end, open_delim)) => {
                                let outer_prefix =
                                    scrub_prefix_chain(&text[i..after_sep], &lower[i..after_sep]);
                                out.push_str(&outer_prefix);
                                let final_end = if val_start > after_sep {
                                    let inner_prefix = scrub_prefix_chain(
                                        &text[after_sep..val_start],
                                        &lower[after_sep..val_start],
                                    );
                                    if inner_prefix.contains("[REDACTED]") {
                                        let inner_ws =
                                            skip(text, after_sep, |c| c == ' ' || c == '\t');
                                        out.push_str(&text[after_sep..inner_ws]);
                                        consume_matched_nested_close(text, end, open_delim)
                                    } else {
                                        out.push_str(&inner_prefix);
                                        end
                                    }
                                } else {
                                    end
                                };
                                out.push_str("[REDACTED]");
                                i = final_end;
                                continue 'outer;
                            }
                            Err(furthest) => {
                                if furthest > i {
                                    out.push_str(&scrub_prefix_chain(
                                        &text[i..furthest],
                                        &lower[i..furthest],
                                    ));
                                    i = furthest;
                                    continue 'outer;
                                }
                                key_miss_until = key_miss_until.max(after_sep);
                            }
                        }
                    }
                    Err(failed_until) => {
                        key_miss_until = key_miss_until.max(failed_until);
                    }
                }
            }
        }
        for k in KEYS {
            if rest.starts_with(k) {
                let quote_end = skip(text, i + k.len(), |c| matches!(c, '\\' | '"' | '\'' | '`'));
                let key_was_quoted = quote_end > i + k.len();
                let j = skip(text, quote_end, |c| c == ' ' || c == '\t');
                if text[j..].starts_with([':', '=']) {
                    let after_sep = skip(text, j + 1, |c| c == ' ' || c == '\t');
                    let key_enclosing = if key_was_quoted {
                        None
                    } else {
                        enclosing_quote_in_window(text, i, i.saturating_sub(64))
                    };
                    match value_span_after_sep(
                        text,
                        &lower,
                        after_sep,
                        key_enclosing,
                        &mut ident_cache,
                    ) {
                        Ok((val_start, end, open_delim)) => {
                            let outer_prefix =
                                scrub_prefix_chain(&text[i..after_sep], &lower[i..after_sep]);
                            out.push_str(&outer_prefix);
                            let final_end = if val_start > after_sep {
                                let inner_prefix = scrub_prefix_chain(
                                    &text[after_sep..val_start],
                                    &lower[after_sep..val_start],
                                );
                                if inner_prefix.contains("[REDACTED]") {
                                    let inner_ws = skip(text, after_sep, |c| c == ' ' || c == '\t');
                                    out.push_str(&text[after_sep..inner_ws]);
                                    consume_matched_nested_close(text, end, open_delim)
                                } else {
                                    out.push_str(&inner_prefix);
                                    end
                                }
                            } else {
                                end
                            };
                            out.push_str("[REDACTED]");
                            i = final_end;
                            continue 'outer;
                        }
                        Err(furthest) if furthest > i => {
                            out.push_str(&scrub_prefix_chain(
                                &text[i..furthest],
                                &lower[i..furthest],
                            ));
                            i = furthest;
                            continue 'outer;
                        }
                        Err(_) => {}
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
        let raw = "password: hunter2\npassword=unquoted_tick_a`unquoted_tick_b\npassword=\\\"esc_assign_first esc_assign_second\\\"\npassword=\\\"esc_assign_nest_a\\\\\\\" esc_assign_nest_b\\\"\n{\\\"password\\\":\\\"esc_key_first esc_key_second\\\"}\n{\\\"token\\\":\\\"Bearer esc_key_bearer_a esc_key_bearer_b\\\"}\n{\"token\": \"abc123\"}\n{\"password\":\"esc_first\\\" esc_second\"}\n{\"authorization\":\"Bearer \\\"json_bearer_first json_bearer_second\\\"\"}\n{\"authorization\":\"Bearer \\\"nested_esc_a\\\\\\\" nested_esc_b\\\"\"}\nAuthorization: Bearer   tok999\nAuthorization: Bearer \"bearer_esc\\\" bearer_tail\"\nurl=https://x/?k=ghp_AAAA1111 ok\nAPI_KEY = zzz\n`token`=`opaque_key_val`\n`token`=` spaced_key_val`\n`password`=`first_pw second_pw`\npassword=\"pre_tick`post_tick\"\npassword='single \"inner\" tail_pw'\ntoken=\"Bearer multi_word_a multi_word_b\"\ntoken=\"Bearer 'nested_inner'\" keep_after\n`token`: Bearer ` spaced_bearer_val`\ntoken: Bearer \" quoted_bearer_val\"\nplain line";
        let out = scrub_secrets(raw);
        for secret in [
            "hunter2",
            "unquoted_tick_a",
            "unquoted_tick_b",
            "esc_assign_first",
            "esc_assign_second",
            "esc_assign_nest_a",
            "esc_assign_nest_b",
            "esc_key_first",
            "esc_key_second",
            "esc_key_bearer_a",
            "esc_key_bearer_b",
            "abc123",
            "esc_first",
            "esc_second",
            "json_bearer_first",
            "json_bearer_second",
            "nested_esc_a",
            "nested_esc_b",
            "tok999",
            "bearer_esc",
            "bearer_tail",
            "ghp_AAAA1111",
            "zzz",
            "opaque_key_val",
            "spaced_key_val",
            "first_pw",
            "second_pw",
            "pre_tick",
            "post_tick",
            "tail_pw",
            "multi_word_a",
            "multi_word_b",
            "nested_inner",
            "spaced_bearer_val",
            "quoted_bearer_val",
        ] {
            assert!(!out.contains(secret), "{secret} leaked: {out}");
        }
        assert!(out.contains("plain line") && out.contains("ok") && out.contains("keep_after"));
        let twice = scrub_secrets(&out);
        assert_eq!(
            twice, out,
            "scrub_secrets must be idempotent across repeated passes"
        );
        assert!(twice.contains("keep_after"));

        // Ordinary prose phrases like `"Accepts any non-empty bearer token"` stay readable,
        // while header-delimited, capitalized, quoted, or non-prose values are still redacted.
        assert_eq!(
            scrub_secrets("Accepts any non-empty bearer token"),
            "Accepts any non-empty bearer token"
        );
        assert_eq!(
            scrub_secrets("Authorization: bearer token"),
            "Authorization: bearer [REDACTED]"
        );
        assert_eq!(scrub_secrets("Bearer token"), "Bearer [REDACTED]");
        assert_eq!(scrub_secrets("bearer \"token\""), "bearer \"[REDACTED]\"");
        assert_eq!(scrub_secrets("bearer secret99"), "bearer [REDACTED]");
        // Nested credential assignments following a scheme name must redact the
        // assigned secret rather than swallowing the key and exposing the value.
        for (input, leaked) in [
            ("Bearer token: opaque_value", "opaque_value"),
            ("Bearer token=opaque_value", "opaque_value"),
            ("Bearer access_token: opaque_value", "opaque_value"),
            ("Bearer config.access_token: opaque_value", "opaque_value"),
            (
                "Bearer env.db_password=qualified_opaque",
                "qualified_opaque",
            ),
            ("Bearer auth/client_secret: path_opaque", "path_opaque"),
            ("Bearer x-api_key=prefixed_opaque", "prefixed_opaque"),
            ("Bearer client_secret: secret_opaque", "secret_opaque"),
            ("Bearer db_password=\"first second\"", "first"),
            ("Bearer db_password=\"first second\"", "second"),
            ("Bearer `access_token`=`backtick_opaque`", "backtick_opaque"),
            ("Bearer \"access_token\":\"json_opaque\"", "json_opaque"),
            (
                "Authorization: Bearer access_token: nested_opaque",
                "nested_opaque",
            ),
            (
                "Authorization: Bearer config.access_token = spaced_eq_opaque",
                "spaced_eq_opaque",
            ),
            (
                "Authorization: Bearer config.access_token=tight_eq_opaque",
                "tight_eq_opaque",
            ),
            ("Bearer token= opaque_value", "opaque_value"),
            ("Bearer password= \"opaque value\"", "opaque"),
            ("Bearer password= \"opaque value\"", "value"),
            ("Bearer access_token= opaque_value", "opaque_value"),
            ("Bearer db_password= \"secret value\"", "secret"),
            (
                "Bearer config.access_token= qualified_opaque",
                "qualified_opaque",
            ),
            (
                "Bearer auth/client_secret= slash_client_opaque",
                "slash_client_opaque",
            ),
            ("Bearer x-api_key= header_api_opaque", "header_api_opaque"),
            (
                "Bearer svc/custom_token= mixed_sep_opaque",
                "mixed_sep_opaque",
            ),
            ("Bearer svc@custom_token= at_sep_opaque", "at_sep_opaque"),
            (
                "Bearer ns$custom_secret= dollar_sep_opaque",
                "dollar_sep_opaque",
            ),
            (
                "Bearer svc:custom_token= colon_sep_opaque",
                "colon_sep_opaque",
            ),
            (
                "Bearer ns:svc:access_token: multi_colon_opaque",
                "multi_colon_opaque",
            ),
            (
                "Bearer svc:custom_token=tight_colon_opaque",
                "tight_colon_opaque",
            ),
            (
                "Bearer \"svc:custom_token\": \"quoted_colon_opaque\"",
                "quoted_colon_opaque",
            ),
            (
                "Bearer \"secret:access_token\"= intermediate_key_opaque",
                "intermediate_key_opaque",
            ),
            (
                "Bearer secret:access_token= unquoted_intermediate_opaque",
                "unquoted_intermediate_opaque",
            ),
            (
                "Bearer `token:api_key`= backtick_intermediate_opaque",
                "backtick_intermediate_opaque",
            ),
            (
                "Bearer \"client_secret:access_token\"= client_secret_opaque",
                "client_secret_opaque",
            ),
            (
                "Bearer secret:custom_token= \"secret_custom_opaque\"",
                "secret_custom_opaque",
            ),
            (
                "Bearer secret:custom_token=secret_custom_tight_opaque",
                "secret_custom_tight_opaque",
            ),
            (
                "Bearer secret:ns:custom_token= deep_colon_opaque",
                "deep_colon_opaque",
            ),
            ("\"token=enclosed_double_opaque\"", "enclosed_double_opaque"),
            (
                "'password=enclosed_single_opaque'",
                "enclosed_single_opaque",
            ),
            (
                "\"client_secret:access_token\"= standalone_quoted_colon_opaque",
                "standalone_quoted_colon_opaque",
            ),
            (
                "secret:custom_token= \"standalone_colon_opaque\"",
                "standalone_colon_opaque",
            ),
            (
                "secret:custom_token=standalone_colon_tight_opaque",
                "standalone_colon_tight_opaque",
            ),
            (
                "Bearer custom_token= \"quoted_unlisted_opaque\"",
                "quoted_unlisted_opaque",
            ),
            (
                "Bearer token: Bearer nested_scheme_opaque",
                "nested_scheme_opaque",
            ),
            (
                "Authorization: Bearer token: Bearer deep_nested_scheme_opaque",
                "deep_nested_scheme_opaque",
            ),
            (
                "Bearer token: Bearer \"quoted_nested_scheme_opaque\"",
                "quoted_nested_scheme_opaque",
            ),
            (
                "Bearer token: Bearer token: Bearer token: Bearer token: chain4_opaque",
                "chain4_opaque",
            ),
            (
                "Bearer token: Bearer token: Bearer token: Bearer token: Bearer token: Bearer token: Bearer token: chain7_opaque",
                "chain7_opaque",
            ),
            ("token:ghp_example123:secret=value", "ghp_example123"),
            ("token:ghp_example123:secret=value", "value"),
            ("token:ghp_example123:secret=\"\"", "ghp_example123"),
            ("Bearer token:ghp_example123:secret=\"\"", "ghp_example123"),
            ("foo:ghp_example123:secret=\"\"", "ghp_example123"),
            ("\"ghp_example123:secret\"= real_val", "ghp_example123"),
            ("\"ghp_example123:secret\"= real_val", "real_val"),
            (
                "token:ghp_example123:secret=\"quoted_second_opaque\"",
                "ghp_example123",
            ),
            (
                "token:ghp_example123:secret=\"quoted_second_opaque\"",
                "quoted_second_opaque",
            ),
            (
                "token:ghp_example123:secret= \"spaced_second_opaque\"",
                "ghp_example123",
            ),
            (
                "token:ghp_example123:secret= \"spaced_second_opaque\"",
                "spaced_second_opaque",
            ),
            (
                "token:ghp_example123:secret= ws_second_opaque",
                "ghp_example123",
            ),
            (
                "token:ghp_example123:secret= ws_second_opaque",
                "ws_second_opaque",
            ),
            (
                "token:plain_first_val:secret=\"plain_quoted_second\"",
                "plain_first_val",
            ),
            (
                "token:plain_first_val:secret=\"plain_quoted_second\"",
                "plain_quoted_second",
            ),
            (
                "token:plain_first_val:secret= \"plain_spaced_second\"",
                "plain_first_val",
            ),
            (
                "token:plain_first_val:secret= \"plain_spaced_second\"",
                "plain_spaced_second",
            ),
            (
                "token:plain_first_val:secret= plain_unquoted_second",
                "plain_first_val",
            ),
            (
                "token:plain_first_val:secret= plain_unquoted_second",
                "plain_unquoted_second",
            ),
            (
                "ns:token:plain_first_val:secret=\"ns_quoted_second\"",
                "plain_first_val",
            ),
            (
                "ns:token:plain_first_val:secret=\"ns_quoted_second\"",
                "ns_quoted_second",
            ),
            (
                "Bearer ghp_example123:secret=\"bearer_quoted_second\"",
                "ghp_example123",
            ),
            (
                "Bearer ghp_example123:secret=\"bearer_quoted_second\"",
                "bearer_quoted_second",
            ),
            (
                "Bearer ghp_example123:secret= \"bearer_spaced_second\"",
                "ghp_example123",
            ),
            (
                "Bearer ghp_example123:secret= \"bearer_spaced_second\"",
                "bearer_spaced_second",
            ),
            (
                "Bearer ghp_example123:secret= bearer_ws_second",
                "ghp_example123",
            ),
            (
                "Bearer ghp_example123:secret= bearer_ws_second",
                "bearer_ws_second",
            ),
            (
                "Bearer plain_bearer_val:secret=\"bearer_plain_second\"",
                "plain_bearer_val",
            ),
            (
                "Bearer plain_bearer_val:secret=\"bearer_plain_second\"",
                "bearer_plain_second",
            ),
            (
                "Basic user_cred:password=\"basic_quoted_second\"",
                "user_cred",
            ),
            (
                "Basic user_cred:password=\"basic_quoted_second\"",
                "basic_quoted_second",
            ),
            (
                "Bearer plain_bearer_val:`secret`= \"backtick_quoted_second\"",
                "plain_bearer_val",
            ),
            (
                "Bearer plain_bearer_val:`secret`= \"backtick_quoted_second\"",
                "backtick_quoted_second",
            ),
            (
                "Bearer plain_bearer_val:\\\"secret\\\"=\\\"escaped_quoted_second\\\"",
                "plain_bearer_val",
            ),
            (
                "Bearer plain_bearer_val:\\\"secret\\\"=\\\"escaped_quoted_second\\\"",
                "escaped_quoted_second",
            ),
            (
                "Bearer plain_first_bearer:Bearer plain_second_bearer",
                "plain_first_bearer",
            ),
            (
                "Bearer plain_first_bearer:Bearer plain_second_bearer",
                "plain_second_bearer",
            ),
            (
                "token:plain_first_val:Bearer chained_bearer_second",
                "plain_first_val",
            ),
            (
                "token:plain_first_val:Bearer chained_bearer_second",
                "chained_bearer_second",
            ),
            (
                "token:plain_first_val:Basic chained_basic_second",
                "plain_first_val",
            ),
            (
                "token:plain_first_val:Basic chained_basic_second",
                "chained_basic_second",
            ),
            (
                "Bearer ghp_example123:plain_second_tail",
                "ghp_example123",
            ),
            (
                "Bearer ghp_example123:plain_second_tail",
                "plain_second_tail",
            ),
            (
                "Bearer ghp_example123:ghp_second456:secret=\"third_quoted\"",
                "ghp_example123",
            ),
            (
                "Bearer ghp_example123:ghp_second456:secret=\"third_quoted\"",
                "ghp_second456",
            ),
            (
                "Bearer ghp_example123:ghp_second456:secret=\"third_quoted\"",
                "third_quoted",
            ),
            ("token=:Bearer leading_colon_bearer", "leading_colon_bearer"),
            ("token=:Basic leading_colon_basic", "leading_colon_basic"),
            (
                "token=:secret=\"leading_colon_quoted\"",
                "leading_colon_quoted",
            ),
            (
                "token=:accessToken=\"leading_colon_camel\"",
                "leading_colon_camel",
            ),
            (
                "Bearer :Bearer bearer_leading_colon_bearer",
                "bearer_leading_colon_bearer",
            ),
            (
                "Bearer :secret=\"bearer_leading_colon_secret\"",
                "bearer_leading_colon_secret",
            ),
            (
                "Bearer :accessToken=\"bearer_leading_colon_camel\"",
                "bearer_leading_colon_camel",
            ),
            (
                "token: Bearer :secret=\"nested_bearer_leading_colon\"",
                "nested_bearer_leading_colon",
            ),
            ("token==Bearer leading_eq_bearer", "leading_eq_bearer"),
            (
                "token==secret=\"leading_eq_quoted\"",
                "leading_eq_quoted",
            ),
            (
                "token=plain:accessToken=\"camel_quoted_second\"",
                "plain",
            ),
            (
                "token=plain:accessToken=\"camel_quoted_second\"",
                "camel_quoted_second",
            ),
            (
                "token=plain:clientSecret= \"camel_spaced_second\"",
                "plain",
            ),
            (
                "token=plain:clientSecret= \"camel_spaced_second\"",
                "camel_spaced_second",
            ),
            (
                "Bearer plain_bearer:accessToken=\"bearer_camel_quoted\"",
                "plain_bearer",
            ),
            (
                "Bearer plain_bearer:accessToken=\"bearer_camel_quoted\"",
                "bearer_camel_quoted",
            ),
            (
                "Bearer plain_bearer:clientSecret= bearer_camel_unquoted",
                "plain_bearer",
            ),
            (
                "Bearer plain_bearer:clientSecret= bearer_camel_unquoted",
                "bearer_camel_unquoted",
            ),
            (
                "Bearer accessToken=\"direct_bearer_camel_quoted\"",
                "direct_bearer_camel_quoted",
            ),
            (
                "Bearer accessToken= direct_bearer_camel_unquoted",
                "direct_bearer_camel_unquoted",
            ),
            (
                "Bearer \"accessToken\"=\"direct_bearer_quoted_camel\"",
                "direct_bearer_quoted_camel",
            ),
            (
                "token:abc123token:secret=\"after_suffix_val\"",
                "abc123token",
            ),
            (
                "token:abc123token:secret=\"after_suffix_val\"",
                "after_suffix_val",
            ),
            (
                "token=plain=accessToken=\"eq_camel_second\"",
                "plain",
            ),
            (
                "token=plain=accessToken=\"eq_camel_second\"",
                "eq_camel_second",
            ),
            (
                "token=accessToken=\"direct_nested_quoted\"",
                "direct_nested_quoted",
            ),
            (
                "token=accessToken= \"direct_nested_spaced_quoted\"",
                "direct_nested_spaced_quoted",
            ),
            (
                "token=accessToken= direct_nested_unquoted",
                "direct_nested_unquoted",
            ),
            (
                "token=\"secret\"=\"direct_quoted_nested\"",
                "direct_quoted_nested",
            ),
            (
                "token=secret= \"direct_exact_spaced_quoted\"",
                "direct_exact_spaced_quoted",
            ),
            (
                "token=custom_token=\"direct_unlisted_quoted\"",
                "direct_unlisted_quoted",
            ),
            (
                "token=custom_token= \"direct_unlisted_spaced_quoted\"",
                "direct_unlisted_spaced_quoted",
            ),
            (
                "don't leak Bearer accessToken='contraction_single_quoted'",
                "contraction_single_quoted",
            ),
            (
                "users' token='possessive_direct_quoted'",
                "possessive_direct_quoted",
            ),
            (
                "users' token=accessToken='possessive_nested_quoted'",
                "possessive_nested_quoted",
            ),
            (
                "users' Bearer accessToken='possessive_bearer_nested_quoted'",
                "possessive_bearer_nested_quoted",
            ),
            (
                "users' Bearer 'possessive_bearer_quoted'",
                "possessive_bearer_quoted",
            ),
            (
                "'tis the season; token='leading_apostrophe_quoted'",
                "leading_apostrophe_quoted",
            ),
            (
                "unmatched \" quote before token=\"unmatched_dquote_val\"",
                "unmatched_dquote_val",
            ),
            (
                "unmatched \" quote before password=\"!punct_bang_val\"",
                "punct_bang_val",
            ),
            (
                "unmatched \" quote before password=\".punct_dot_val\"",
                "punct_dot_val",
            ),
            (
                "unmatched \" quote before password=\"?punct_qmark_val\"",
                "punct_qmark_val",
            ),
            (
                "unmatched \" quote before password=\",punct_comma_val\"",
                "punct_comma_val",
            ),
            (
                "unmatched \" quote before password=\"}punct_brace_val\"",
                "punct_brace_val",
            ),
            (
                "unmatched \" quote before password=\" spaced_after_unmatched\"",
                "spaced_after_unmatched",
            ),
            (
                "unmatched \" quote before password=\"'inner_single_val'\"",
                "inner_single_val",
            ),
            (
                "unmatched \" quote before password=\"\\\"inner_escaped_val\"",
                "inner_escaped_val",
            ),
            (
                "unmatched \" quote before token=accessToken=\"!nested_punct_val\"",
                "nested_punct_val",
            ),
            (
                "café's password='!unicode_contraction_val'",
                "unicode_contraction_val",
            ),
            (
                "café's token=accessToken='!unicode_nested_val'",
                "unicode_nested_val",
            ),
            (
                "élèves' password='!unicode_possessive_val'",
                "unicode_possessive_val",
            ),
            (
                "unmatched \" quote before password=\"! spaced_bang_val\"",
                "spaced_bang_val",
            ),
            (
                "unmatched \" quote before password=\", spaced_comma_val\"",
                "spaced_comma_val",
            ),
            (
                "unmatched \" quote before password=\"} spaced_brace_val\"",
                "spaced_brace_val",
            ),
            (
                "unmatched ' quote before password=' spaced_single_val'",
                "spaced_single_val",
            ),
            (
                "unmatched ' quote before token=accessToken=' nested_spaced_single'",
                "nested_spaced_single",
            ),
            (
                "unmatched \" quote before Bearer password=\"! bearer_spaced_bang\"",
                "bearer_spaced_bang",
            ),
            (
                "unmatched ' quote before Bearer password=' bearer_spaced_single'",
                "bearer_spaced_single",
            ),
            (
                "Bearer custom_token=\", quoted_comma_rhs\"",
                "quoted_comma_rhs",
            ),
            (
                "Bearer custom_token=\"} quoted_brace_rhs\"",
                "quoted_brace_rhs",
            ),
            (
                "{\"header\":\"Authorization: Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
            ),
            (
                "\"foo\":Bearer password=\"! quoted_key_colon_bearer\"",
                "quoted_key_colon_bearer",
            ),
            ("\"\"token=\"after_empty_dquote_val\"", "after_empty_dquote_val"),
            (
                "\"hello!\" Bearer password=\"! after_closed_dquote\"",
                "after_closed_dquote",
            ),
            (
                "unmatched \" Bearer password=\"! after_unmatched_space_dquote\"",
                "after_unmatched_space_dquote",
            ),
            (
                "unmatched \" password=\"! after_unmatched_space_direct\"",
                "after_unmatched_space_direct",
            ),
            ("token:abcdefghiapiKeY=", "abcdefghiapiKeY"),
            ("token:abcdefghiapiKeY==", "abcdefghiapiKeY"),
            ("token:abcdefghiapiKeY=}", "abcdefghiapiKeY"),
            (
                "\"hello,\" Bearer password=\"after_comma_prose_quote\"",
                "after_comma_prose_quote",
            ),
            (
                "\"hello:\" Bearer password=\"! after_colon_prose_quote\"",
                "after_colon_prose_quote",
            ),
            (
                "\"hello(\" Bearer password=\", after_paren_prose_quote\"",
                "after_paren_prose_quote",
            ),
            (
                "\"hello, world,\" Bearer password=\"after_multi_comma_prose\"",
                "after_multi_comma_prose",
            ),
            (
                "\"hello, world,\" Bearer password=\", after_multi_comma_punct_val\"",
                "after_multi_comma_punct_val",
            ),
            (
                "\"hello, world,\" Bearer password=\" after_multi_comma_spaced_val\"",
                "after_multi_comma_spaced_val",
            ),
            (
                "\"hello: world,\" Bearer password=\" after_colon_comma_spaced_val\"",
                "after_colon_comma_spaced_val",
            ),
            (
                "\"hello: world:\" Bearer password=\" after_colon_colon_spaced_val\"",
                "after_colon_colon_spaced_val",
            ),
            (
                "\"hello: true,\" Bearer password=\" after_colon_true_spaced_val\"",
                "after_colon_true_spaced_val",
            ),
            (
                "\"hello: true,\" Bearer password=\" unterminated_after_colon_true",
                "unterminated_after_colon_true",
            ),
            (
                "\"hello: 42,\" Bearer password=\" unterminated_after_colon_num",
                "unterminated_after_colon_num",
            ),
            (
                "\"true,\" Bearer password=\" unterminated_after_bare_true",
                "unterminated_after_bare_true",
            ),
            (
                "Bearer custom_token=\", 42\"",
                "42",
            ),
            (
                "Bearer custom_token=\", true\"",
                "true",
            ),
            (
                "Bearer custom_token=\", 42; private_value\"",
                "private_value",
            ),
            (
                "Bearer custom_token=\", 42) private_value\"",
                "private_value",
            ),
            (
                "Bearer custom_token=\", 42: private_value\"",
                "private_value",
            ),
            (
                "Bearer custom_token=\", 42, private_value\"",
                "private_value",
            ),
            (
                "Bearer custom_token=\", 42] private_value\"",
                "private_value",
            ),
            (
                "Bearer custom_token=\", 42]\"",
                "42",
            ),
            (
                "Bearer custom_token=\", 42,\"",
                "42",
            ),
            (
                "Bearer custom_token=\", 42,\" trailing_ok",
                "42",
            ),
            (
                "Bearer custom_token=\", 42,\" note=\"something\"",
                "42",
            ),
            (
                "Bearer custom_token=\", 42,\"trailing_ok followed by enough ordinary prose to exceed the scan window cleanly",
                "42",
            ),
            (
                "Bearer custom_token=\", 42,\"trailing_ok followed by prose to byte sixtythree\"x",
                "42",
            ),
            (
                "Bearer custom_token=\", true; private_value\"",
                "private_value",
            ),
            (
                "\"hello, true,\" Bearer password=\" spaced_secret",
                "spaced_secret",
            ),
            (
                "\"hello [ok], true,\" Bearer password=\" spaced_bracket_true_secret",
                "spaced_bracket_true_secret",
            ),
            (
                "\"hello [ok],\" Bearer password=\" spaced_bracket_comma_secret",
                "spaced_bracket_comma_secret",
            ),
            (
                "\"hello [ok],\"Bearer password=\" adjacent_bracket_comma_secret",
                "adjacent_bracket_comma_secret",
            ),
            (
                "\"hello [ok], true,\"Bearer password=\" adjacent_bracket_true_secret",
                "adjacent_bracket_true_secret",
            ),
            (
                "\"hello,\"Bearer password=\" adjacent_comma_secret",
                "adjacent_comma_secret",
            ),
            (
                "\"hello.\"Bearer password=\" adjacent_period_secret",
                "adjacent_period_secret",
            ),
            (
                "\"hello: [\"Bearer password=\" adjacent_colon_bracket_secret",
                "adjacent_colon_bracket_secret",
            ),
            (
                "\"hello {world:\"Bearer password=\" adjacent_brace_colon_secret",
                "adjacent_brace_colon_secret",
            ),
            (
                "\"hello: \"Bearer password=\" adjacent_spaced_colon_secret",
                "adjacent_spaced_colon_secret",
            ),
            (
                "\"hello, \"Bearer password=\" adjacent_spaced_comma_secret",
                "adjacent_spaced_comma_secret",
            ),
            (
                "\"hello;foo=\"Bearer password=\" adjacent_semicolon_eq_secret",
                "adjacent_semicolon_eq_secret",
            ),
            (
                "\"hello;foo=\" Bearer password=\" spaced_semicolon_eq_secret",
                "spaced_semicolon_eq_secret",
            ),
            (
                "\"hello; foo=\"Bearer password=\" adjacent_ws_semicolon_eq_secret",
                "adjacent_ws_semicolon_eq_secret",
            ),
            (
                "\"hello; foo=\" Bearer password=\" spaced_ws_semicolon_eq_secret",
                "spaced_ws_semicolon_eq_secret",
            ),
            (
                "\"hello; \"Bearer password=\" ws_before_quote_semicolon_secret",
                "ws_before_quote_semicolon_secret",
            ),
            (
                "\"hello; \" Bearer password=\" ws_around_quote_semicolon_secret",
                "ws_around_quote_semicolon_secret",
            ),
            (
                "\"hello. \"Bearer password=\" ws_before_quote_period_secret",
                "ws_before_quote_period_secret",
            ),
            (
                "\"hello \"Bearer password=\" ws_before_quote_word_secret",
                "ws_before_quote_word_secret",
            ),
            (
                "\"multiline prose\n\"Bearer password=\" multiline_prose_secret",
                "multiline_prose_secret",
            ),
            (
                "\"multiline prose\n\" Bearer password=\" multiline_prose_spaced_secret",
                "multiline_prose_spaced_secret",
            ),
            (
                "\"hello {ok},\" Bearer password=\" spaced_brace_comma_secret",
                "spaced_brace_comma_secret",
            ),
            (
                "\"hello {world:\" Bearer password=\" spaced_brace_colon_secret",
                "spaced_brace_colon_secret",
            ),
            (
                "\"hello: [\" Bearer password=\" spaced_colon_open_bracket_secret",
                "spaced_colon_open_bracket_secret",
            ),
            (
                "\"hello ([true,\" Bearer password=\" spaced_paren_bracket_secret",
                "spaced_paren_bracket_secret",
            ),
            (
                "\"hello, 42,\" Bearer password=\" spaced_num_secret",
                "spaced_num_secret",
            ),
            (
                "\"hello, 1, true,\" Bearer password=\" spaced_chain_secret",
                "spaced_chain_secret",
            ),
            (
                "\"true, false,\" Bearer password=\" spaced_bools_secret",
                "spaced_bools_secret",
            ),
            (
                "\"[true,\" Bearer password=\" spaced_bracket_secret",
                "spaced_bracket_secret",
            ),
            (
                "\"hello: [true,\" Bearer password=\" spaced_colon_bracket_secret",
                "spaced_colon_bracket_secret",
            ),
            (
                "\"hello, world:\" Bearer password=\" spaced_comma_colon_secret",
                "spaced_comma_colon_secret",
            ),
            (
                "\"hello: world,\" Bearer password=\" unterminated_after_colon_comma",
                "unterminated_after_colon_comma",
            ),
            (
                "password=\" , spaced_comma_secret_val\"",
                "spaced_comma_secret_val",
            ),
            (
                "\"hello, \" Bearer password=\"! after_spaced_comma_prose\"",
                "after_spaced_comma_prose",
            ),
        ] {
            let scrubbed = scrub_secrets(input);
            assert!(
                !scrubbed.contains(leaked),
                "nested scheme assignment leaked `{leaked}` for `{input}` -> `{scrubbed}`"
            );
            assert_eq!(
                scrub_secrets(&scrubbed),
                scrubbed,
                "nested scheme scrubbing must be idempotent for `{input}`"
            );
        }
        // Long punctuation-only, colon-chain, and repeated-assignment inputs must
        // complete in linear time without stalling review processing.
        for pathological in [
            ".".repeat(50_000),
            ":".repeat(50_000),
            "=".repeat(50_000),
            "a:".repeat(25_000),
            format!("{} token=tail_secret_99", ".".repeat(50_000)),
            format!("{}token=\"\"", ".".repeat(50_000)),
            format!("{}token=\"\" secret=after_empty_99", ".".repeat(50_000)),
            format!("{}token=repeated_seg_secret_99", "secret:".repeat(10_000)),
            format!(
                "{}\"\" secret=after_nested_empty_99",
                "Bearer token: ".repeat(5_000)
            ),
            format!(
                "{}secret=after_prefix_chain_99",
                "token=ghp_example:".repeat(25_000)
            ),
            format!(
                "{}secret=after_bearer_prefix_chain_99",
                "Bearer ghp_example:".repeat(25_000)
            ),
            format!(
                "{}secret=after_plain_chain_99",
                "token=plain:".repeat(25_000)
            ),
            format!(
                "{}secret=after_leading_colon_chain_99",
                "token=:".repeat(25_000)
            ),
            format!(
                "{}secret=after_bearer_colon_chain_99",
                "Bearer :".repeat(25_000)
            ),
            format!(
                "{}secret=after_plain_eq_chain_99",
                "token=plain=".repeat(25_000)
            ),
            format!(
                "{}\"\" secret=after_direct_nested_chain_99",
                "token=accessToken=".repeat(10_000)
            ),
            "!!ghp_example".repeat(25_000),
            format!(
                "{}!!secret=after_punct_prefix_chain_99",
                "!!ghp_example".repeat(25_000)
            ),
            format!(
                "{}ghp_example{}token=after_split_bang_99",
                "!".repeat(25_000),
                "!".repeat(25_000)
            ),
        ] {
            let scrubbed = scrub_secrets(&pathological);
            assert!(!scrubbed.contains("tail_secret_99"));
            assert!(!scrubbed.contains("after_empty_99"));
            assert!(!scrubbed.contains("repeated_seg_secret_99"));
            assert!(!scrubbed.contains("after_nested_empty_99"));
            assert!(!scrubbed.contains("after_prefix_chain_99"));
            assert!(!scrubbed.contains("after_bearer_prefix_chain_99"));
            assert!(!scrubbed.contains("after_plain_chain_99"));
            assert!(!scrubbed.contains("after_leading_colon_chain_99"));
            assert!(!scrubbed.contains("after_bearer_colon_chain_99"));
            assert!(!scrubbed.contains("after_plain_eq_chain_99"));
            assert!(!scrubbed.contains("after_direct_nested_chain_99"));
            assert!(!scrubbed.contains("after_punct_prefix_chain_99"));
            assert!(!scrubbed.contains("after_split_bang_99"));
            assert!(!scrubbed.contains("ghp_example"));
            assert_eq!(scrub_secrets(&scrubbed), scrubbed);
        }
        // Base64-padded Bearer credentials ending in a key suffix (`token=` / `_token==`),
        // including separator-prefixed suffixes with single padding, JSON/quote-wrapped
        // authorization headers, and trailing prose, must still be redacted as scheme
        // credentials without corrupting enclosing punctuation.
        for (input, leaked, preserved) in [
            (
                "{\"authorization\":\"Bearer abcdefghiapiKeY=\"}",
                "abcdefghiapiKeY",
                Some("{\"authorization\":\"Bearer [REDACTED]\"}"),
            ),
            (
                "{\"authorization\":\"Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"authorization\":\"Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"Authorization:Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"Authorization:Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"Authorization: Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"Authorization: Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "\"{\\\"header\\\":\\\"Authorization:Bearer abcdefghiapiKeY=\\\",\\\"user\\\":\\\"alice\\\"}\"",
                "abcdefghiapiKeY",
                Some("\"{\\\"header\\\":\\\"Authorization:Bearer [REDACTED]\\\",\\\"user\\\":\\\"alice\\\"}\""),
            ),
            (
                "{'header':'Authorization:Bearer abcdefghiapiKeY=','user':'alice'}",
                "abcdefghiapiKeY",
                Some("{'header':'Authorization:Bearer [REDACTED]','user':'alice'}"),
            ),
            (
                "`Authorization:Bearer abcdefghiapiKeY=`",
                "abcdefghiapiKeY",
                Some("`Authorization:Bearer [REDACTED]`"),
            ),
            (
                "{\"header\":\"Authorization=Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"Authorization=Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"X-Token=Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"X-Token=Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"X-Token: Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"X-Token: Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"X-Token:Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"X-Token:Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"X-Token=abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"X-Token=[REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "\"{\\\"header\\\":\\\"X-Token=Bearer abcdefghiapiKeY=\\\",\\\"user\\\":\\\"alice\\\"}\"",
                "abcdefghiapiKeY",
                Some("\"{\\\"header\\\":\\\"X-Token=Bearer [REDACTED]\\\",\\\"user\\\":\\\"alice\\\"}\""),
            ),
            (
                "{\"header\":\"X-Token=Bearer token: Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"X-Token=Bearer token: Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"X-Token=accessToken=\\\"nested_val\\\"\",\"user\":\"alice\"}",
                "nested_val",
                Some("{\"header\":\"X-Token=accessToken=\\\"[REDACTED]\\\"\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\" X-Token=Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\" X-Token=Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\": \" X-Token=Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\": \" X-Token=Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"  Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"  Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"token:abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"token:[REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\" token:abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\" token:[REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "\"{\\\"header\\\":\\\" X-Token=Bearer abcdefghiapiKeY=\\\",\\\"user\\\":\\\"alice\\\"}\"",
                "abcdefghiapiKeY",
                Some("\"{\\\"header\\\":\\\" X-Token=Bearer [REDACTED]\\\",\\\"user\\\":\\\"alice\\\"}\""),
            ),
            (
                "\"{\\\"header\\\":\\\"token:abcdefghiapiKeY=\\\",\\\"user\\\":\\\"alice\\\"}\"",
                "abcdefghiapiKeY",
                Some("\"{\\\"header\\\":\\\"token:[REDACTED]\\\",\\\"user\\\":\\\"alice\\\"}\""),
            ),
            (
                "token:abcdefghiapiKeY= trailing_ok",
                "abcdefghiapiKeY",
                Some("token:[REDACTED] trailing_ok"),
            ),
            (
                "{\"header\":\"token:abcdefghiapiKeY= trailing_ok\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"token:[REDACTED] trailing_ok\",\"user\":\"alice\"}"),
            ),
            (
                "token:abcdefghij_token= trailing_ok",
                "abcdefghij_token",
                Some("token:[REDACTED] trailing_ok"),
            ),
            (
                "{\"header\":\"token:abcdefghij_token= trailing_ok\",\"user\":\"alice\"}",
                "abcdefghij_token",
                Some("{\"header\":\"token:[REDACTED] trailing_ok\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"prefix token:abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"prefix token:[REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"prefix token:abcdefghiapiKeY=\", \"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"prefix token:[REDACTED]\", \"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"prefix token:abcdefghiapiKeY=\" , \"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"prefix token:[REDACTED]\" , \"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"prefix token:abcdefghiapiKeY=\" }",
                "abcdefghiapiKeY",
                Some("{\"header\":\"prefix token:[REDACTED]\" }"),
            ),
            (
                "\"{\\\"header\\\":\\\"prefix token:abcdefghiapiKeY=\\\" , \\\"user\\\":\\\"alice\\\"}\"",
                "abcdefghiapiKeY",
                Some("\"{\\\"header\\\":\\\"prefix token:[REDACTED]\\\" , \\\"user\\\":\\\"alice\\\"}\""),
            ),
            (
                "[\"prefix token:abcdefghiapiKeY=\" , 42]",
                "abcdefghiapiKeY",
                Some("[\"prefix token:[REDACTED]\" , 42]"),
            ),
            (
                "[\"prefix token:abcdefghiapiKeY=\", -3.14, \"ok\"]",
                "abcdefghiapiKeY",
                Some("[\"prefix token:[REDACTED]\", -3.14, \"ok\"]"),
            ),
            (
                "[\"prefix token:abcdefghiapiKeY=\", true]",
                "abcdefghiapiKeY",
                Some("[\"prefix token:[REDACTED]\", true]"),
            ),
            (
                "[\"prefix token:abcdefghiapiKeY=\", false]",
                "abcdefghiapiKeY",
                Some("[\"prefix token:[REDACTED]\", false]"),
            ),
            (
                "[1, true, \" X-Token=Bearer abcdefghiapiKeY=\"]",
                "abcdefghiapiKeY",
                Some("[1, true, \" X-Token=Bearer [REDACTED]\"]"),
            ),
            (
                "[\"a\", true, \" X-Token=Bearer abcdefghiapiKeY=\"]",
                "abcdefghiapiKeY",
                Some("[\"a\", true, \" X-Token=Bearer [REDACTED]\"]"),
            ),
            (
                "{\"a\": [1, 2], \" X-Token=Bearer abcdefghiapiKeY=\"}",
                "abcdefghiapiKeY",
                Some("{\"a\": [1, 2], \" X-Token=Bearer [REDACTED]\"}"),
            ),
            (
                "{\"a\": {\"b\": 1}, \" X-Token=Bearer abcdefghiapiKeY=\"}",
                "abcdefghiapiKeY",
                Some("{\"a\": {\"b\": 1}, \" X-Token=Bearer [REDACTED]\"}"),
            ),
            (
                "[\"prefix token:abcdefghiapiKeY=\", null]",
                "abcdefghiapiKeY",
                Some("[\"prefix token:[REDACTED]\", null]"),
            ),
            (
                "\"[\\\"prefix token:abcdefghiapiKeY=\\\" , 42]\"",
                "abcdefghiapiKeY",
                Some("\"[\\\"prefix token:[REDACTED]\\\" , 42]\""),
            ),
            (
                "{\"ok\": true, \" X-Token=Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"ok\": true, \" X-Token=Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "\"{\\\"header\\\":\\\"prefix token:abcdefghiapiKeY=\\\",\\\"user\\\":\\\"alice\\\"}\"",
                "abcdefghiapiKeY",
                Some("\"{\\\"header\\\":\\\"prefix token:[REDACTED]\\\",\\\"user\\\":\\\"alice\\\"}\""),
            ),
            (
                "{\"header\":\"prefix Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"prefix Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"prefix X-Token=Bearer abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"prefix X-Token=Bearer [REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "{\"header\":\"prefix X-Token=abcdefghiapiKeY=\",\"user\":\"alice\"}",
                "abcdefghiapiKeY",
                Some("{\"header\":\"prefix X-Token=[REDACTED]\",\"user\":\"alice\"}"),
            ),
            (
                "\"Bearer abcdefghiapiKeY=\" trailing_ok",
                "abcdefghiapiKeY",
                Some("\"Bearer [REDACTED]\" trailing_ok"),
            ),
            (
                "{\"authorization\":\"Bearer abcdefghiapiKeY=\",\"truncated\":\"still_open",
                "abcdefghiapiKeY",
                Some("{\"authorization\":\"Bearer [REDACTED]\",\"truncated\":\"still_open"),
            ),
            (
                "\"{\\\"authorization\\\":\\\"Bearer abcdefghiapiKeY=\\\",\\\"user\\\":\\\"alice\\\"}\"",
                "abcdefghiapiKeY",
                Some("\"{\\\"authorization\\\":\\\"Bearer [REDACTED]\\\",\\\"user\\\":\\\"alice\\\"}\""),
            ),
            (
                "{'authorization':'Bearer abcdefghiapiKeY='}",
                "abcdefghiapiKeY",
                Some("{'authorization':'Bearer [REDACTED]'}"),
            ),
            (
                "`Bearer abcdefghiapiKeY=`",
                "abcdefghiapiKeY",
                Some("`Bearer [REDACTED]`"),
            ),
            (
                "{\"authorization\":\"Bearer plain:abcdefghiapiKeY=\"}",
                "abcdefghiapiKeY",
                Some("{\"authorization\":\"Bearer [REDACTED]\"}"),
            ),
            (
                "Bearer abcdefghiapiKeY=\"}",
                "abcdefghiapiKeY",
                Some("Bearer [REDACTED]\"}"),
            ),
            (
                "token=abcdefghij_token= trailing_ok",
                "abcdefghij_token",
                Some("trailing_ok"),
            ),
            (
                "Authorization: Bearer abcdefghijtoken=",
                "abcdefghijtoken",
                None,
            ),
            (
                "Authorization: Bearer abcdefghijtoken==",
                "abcdefghijtoken",
                None,
            ),
            (
                "Authorization: Bearer abcdefghij_token=",
                "abcdefghij_token",
                None,
            ),
            (
                "Authorization: Bearer abcdefghij_token==",
                "abcdefghij_token",
                None,
            ),
            (
                "Authorization: Bearer abcdefghijtoken= trailing_ok",
                "abcdefghijtoken",
                Some("trailing_ok"),
            ),
            (
                "Authorization: Bearer abcdefghij_token= trailing_ok",
                "abcdefghij_token",
                Some("trailing_ok"),
            ),
            (
                "Authorization: Bearer abcdefghij_access_token= trailing_ok",
                "abcdefghij_access_token",
                Some("trailing_ok"),
            ),
            (
                "Bearer token: Bearer abcdefghij_access_token= trailing_ok",
                "abcdefghij_access_token",
                Some("trailing_ok"),
            ),
            (
                "Authorization: Bearer abcdefghij_token== trailing_ok",
                "abcdefghij_token",
                Some("trailing_ok"),
            ),
            (
                "Authorization: Bearer \"abcdefghij_token=\" trailing_ok",
                "abcdefghij_token",
                Some("trailing_ok"),
            ),
        ] {
            let scrubbed = scrub_secrets(input);
            assert!(
                !scrubbed.contains(leaked),
                "padded Bearer credential leaked `{leaked}` for `{input}` -> `{scrubbed}`"
            );
            if let Some(keep) = preserved {
                assert!(
                    scrubbed.contains(keep),
                    "expected trailing prose `{keep}` to be preserved for `{input}` -> `{scrubbed}`"
                );
            }
            assert_eq!(scrub_secrets(&scrubbed), scrubbed);
        }
        // Adjacent 64-byte lookahead window boundary lengths: a valid JSON string
        // whose closing quote or tail lands right at byte 64 (both pure identifiers
        // and spaced prose strings, plain and escaped JSON) must never expose a
        // padded Bearer or prefixed token credential.
        for len in 55..=66 {
            let ident = "a".repeat(len);
            let spaced = format!("hello {}", "b".repeat(len - 6));
            let digits = "9".repeat(len);
            for (input, expected) in [
                (
                    format!("[\"Bearer abcdefghiapiKeY=\", \"{ident}\"]"),
                    format!("[\"Bearer [REDACTED]\", \"{ident}\"]"),
                ),
                (
                    format!("[\"Bearer abcdefghiapiKeY=\", \"{ident}\" ]"),
                    format!("[\"Bearer [REDACTED]\", \"{ident}\" ]"),
                ),
                (
                    format!("[\"Bearer abcdefghiapiKeY=\", \"{spaced}\"]"),
                    format!("[\"Bearer [REDACTED]\", \"{spaced}\"]"),
                ),
                (
                    format!("[\"Bearer abcdefghiapiKeY=\", {digits}]"),
                    format!("[\"Bearer [REDACTED]\", {digits}]"),
                ),
                (
                    format!("[\"Bearer abcdefghiapiKeY=\", {digits}   ]"),
                    format!("[\"Bearer [REDACTED]\", {digits}   ]"),
                ),
                (
                    format!("[\"prefix token:abcdefghiapiKeY=\", \"{ident}\"]"),
                    format!("[\"prefix token:[REDACTED]\", \"{ident}\"]"),
                ),
                (
                    format!("[\"prefix token:abcdefghiapiKeY=\", \"{spaced}\"]"),
                    format!("[\"prefix token:[REDACTED]\", \"{spaced}\"]"),
                ),
                (
                    format!("[\"prefix token:abcdefghiapiKeY=\", {digits}]"),
                    format!("[\"prefix token:[REDACTED]\", {digits}]"),
                ),
                (
                    format!("[\n  \"prefix token:abcdefghiapiKeY=\", {digits}]"),
                    format!("[\n  \"prefix token:[REDACTED]\", {digits}]"),
                ),
                (
                    format!("[\n  \"prefix Bearer abcdefghiapiKeY=\", {digits}]"),
                    format!("[\n  \"prefix Bearer [REDACTED]\", {digits}]"),
                ),
                (
                    format!(
                        "[\n  \"first\",\n  \"prefix token:abcdefghiapiKeY=\", \"{spaced}\"\n]"
                    ),
                    format!("[\n  \"first\",\n  \"prefix token:[REDACTED]\", \"{spaced}\"\n]"),
                ),
                (
                    format!(
                        "{{\n  \"header\":\n    \"prefix Bearer abcdefghiapiKeY=\",\n  \"msg\": \"{spaced}\"\n}}"
                    ),
                    format!(
                        "{{\n  \"header\":\n    \"prefix Bearer [REDACTED]\",\n  \"msg\": \"{spaced}\"\n}}"
                    ),
                ),
                (
                    format!(
                        "{{\"header\"\n: \"prefix Bearer abcdefghiapiKeY=\", \"msg\": \"{spaced}\"}}"
                    ),
                    format!("{{\"header\"\n: \"prefix Bearer [REDACTED]\", \"msg\": \"{spaced}\"}}"),
                ),
                (
                    format!(
                        "{{\"header\"\n: \"prefix token:abcdefghiapiKeY=\", \"msg\": \"{spaced}\"}}"
                    ),
                    format!("{{\"header\"\n: \"prefix token:[REDACTED]\", \"msg\": \"{spaced}\"}}"),
                ),
                (
                    format!("{{\"items\"\n: [\n  \"prefix Bearer abcdefghiapiKeY=\", {digits}]}}"),
                    format!("{{\"items\"\n: [\n  \"prefix Bearer [REDACTED]\", {digits}]}}"),
                ),
                (
                    format!("{{\"items\"\n: [\n  \"prefix token:abcdefghiapiKeY=\", {digits}]}}"),
                    format!("{{\"items\"\n: [\n  \"prefix token:[REDACTED]\", {digits}]}}"),
                ),
                (
                    format!(
                        "{{\"ok\"\n: true,\n  \"prefix token:abcdefghiapiKeY=\": \"{spaced}\"}}"
                    ),
                    format!("{{\"ok\"\n: true,\n  \"prefix token:[REDACTED]\": \"{spaced}\"}}"),
                ),
                (
                    format!(
                        "{{\"header\":\"prefix Bearer abcdefghiapiKeY=\", \"msg\": \"{spaced}\"}}"
                    ),
                    format!("{{\"header\":\"prefix Bearer [REDACTED]\", \"msg\": \"{spaced}\"}}"),
                ),
                (
                    format!("\"[\"Bearer abcdefghiapiKeY=\", \"{ident}\"]\"")
                        .replace("[\"Bearer", "[\\\"Bearer")
                        .replace("KeY=\", \"", "KeY=\\\", \\\"")
                        .replace("\"]\"", "\\\"]\""),
                    format!("\"[\"Bearer [REDACTED]\", \"{ident}\"]\"")
                        .replace("[\"Bearer", "[\\\"Bearer")
                        .replace("]\", \"", "]\\\", \\\"")
                        .replace("\"]\"", "\\\"]\""),
                ),
            ] {
                let scrubbed = scrub_secrets(&input);
                assert!(
                    !scrubbed.contains("abcdefghiapiKeY"),
                    "window-boundary len={len} leaked credential for `{input}` -> `{scrubbed}`"
                );
                assert_eq!(
                    scrubbed, expected,
                    "window-boundary len={len} corrupted JSON structure for `{input}`"
                );
                assert_eq!(scrub_secrets(&scrubbed), scrubbed);
            }
        }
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
