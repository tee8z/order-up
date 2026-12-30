use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::{OffsetDateTime, UtcOffset};

use crate::command::{run_checked, run_tail_checked, CommandRunner, CommandSpec};
use crate::error::{AdapterError, AdapterResult};
use order_up_core::config::RequiredActionsChecks;
use order_up_core::forge::PrRef;

/// GitHub's official Actions App ID. Checks from other apps are excluded from
/// required GitHub Actions diagnostics and rerun flake detection.
pub const ACTIONS_APP_ID: u64 = 15368;

/// Bounded tail window fetched from GitHub Actions job/step logs (64 KiB).
pub const LOG_TAIL_BYTES: usize = 65_536;

/// Branch prefixes owned by order up (`order-up/`, `orderup/`, `kitchen/`).
pub const BRANCH_PREFIXES: [&str; 3] = ["order-up/", "orderup/", "kitchen/"];

const BILLING_PREFIX: &str = "The job was not started because recent account payments have failed or your spending limit needs to be increased.";

pub(crate) const REQUIRED_CHECKS_GRAPHQL: &str = r#"query($owner:String!, $repo:String!, $number:Int!, $endCursor:String) {
  repository(owner:$owner,name:$repo) { pullRequest(number:$number) {
    state headRefOid commits(last:1) { nodes { commit { oid statusCheckRollup {
      contexts(first:50,after:$endCursor) { pageInfo { hasNextPage endCursor }
        nodes { ... on CheckRun {
          databaseId name status conclusion completedAt detailsUrl isRequired(pullRequestNumber:$number)
          checkSuite { app { databaseId } workflowRun { databaseId runAttempt } }
        } }
      }
    } } } }
  } }
}"#;

pub(crate) const LANDING_PR_GRAPHQL: &str = r#"query($owner:String!, $name:String!, $number:Int!) {
  repository(owner:$owner, name:$name) {
    pullRequest(number:$number) {
      url number state isDraft isCrossRepository headRefName baseRefName headRefOid
      mergeable mergeStateStatus reviewDecision
      changedFiles additions deletions
      files(first:100) {
        nodes { path }
        pageInfo { hasNextPage }
      }
      allCommits: commits(first:100) {
        totalCount
        nodes {
          commit {
            messageHeadline
            messageBody
            signature { isValid }
          }
        }
      }
      reviewThreads(first:100) {
        totalCount
        nodes { isResolved }
      }
      commits(last:1) {
        nodes {
          commit {
            statusCheckRollup {
              contexts(first:100) {
                nodes {
                  __typename
                  ... on CheckRun { name status conclusion }
                  ... on StatusContext { context state }
                }
              }
            }
          }
        }
      }
    }
  }
}"#;

pub(crate) const PR_READY_STATE_GRAPHQL: &str = r#"query($owner:String!, $name:String!, $number:Int!) {
  repository(owner:$owner, name:$name) {
    pullRequest(number:$number) {
      id
      state
      isDraft
      headRefOid
    }
  }
}"#;

pub(crate) const BRANCH_UPDATE_PR_GRAPHQL: &str = r#"query($owner:String!, $name:String!, $number:Int!) {
  repository(owner:$owner, name:$name) {
    defaultBranchRef {
      name
    }
    pullRequest(number:$number) {
      url number state isDraft isCrossRepository
      headRefName headRefOid baseRefName baseRefOid
      mergeable mergeStateStatus
      autoMergeRequest { enabledAt }
      mergeQueueEntry { id }
      headCommit: commits(last:1) {
        nodes {
          commit {
            oid
            parents(first:5) {
              totalCount
              pageInfo { hasNextPage }
              nodes { oid }
            }
          }
        }
      }
      allCommits: commits(first:100) {
        totalCount
        nodes {
          commit {
            signature { isValid }
          }
        }
      }
    }
  }
}"#;

pub(crate) const MARK_PR_READY_GRAPHQL: &str = r#"mutation($id:ID!) {
  markPullRequestReadyForReview(input:{ pullRequestId:$id }) {
    pullRequest {
      id
      isDraft
    }
  }
}"#;

/// Terminal or active state of a GitHub pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum PullRequestState {
    Open,
    Closed,
    Merged,
}

impl PullRequestState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Open => "OPEN",
            Self::Closed => "CLOSED",
            Self::Merged => "MERGED",
        }
    }
}

/// Summary returned by `gh pr view`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequestView {
    pub url: String,
    pub state: PullRequestState,
    pub created_at: Option<OffsetDateTime>,
    pub merged_at: Option<OffsetDateTime>,
    pub closed_at: Option<OffsetDateTime>,
    pub head_ref_oid: String,
}

/// Validated pull request lifecycle receipt matching `delivery_history.py::read_receipt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrLifecycleReceipt {
    pub repository: String,
    pub number: u64,
    pub opened_at: OffsetDateTime,
    pub merged_at: Option<OffsetDateTime>,
    pub closed_at: Option<OffsetDateTime>,
    pub url: String,
    pub observed_at: OffsetDateTime,
}

/// Existing PR discovered on a run's publication branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchPrMatch {
    pub url: String,
    pub number: u64,
    pub state: PullRequestState,
}

/// Open order up PR counted against the open-draft publication cap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenOrderUpPr {
    pub repository: String,
    pub head_ref: String,
    pub head_sha: String,
    pub base_ref: String,
    pub number: u64,
}

/// Request to create a draft pull request.
#[derive(Debug, Clone)]
pub struct CreateDraftPrRequest {
    pub repository: String,
    pub base_branch: String,
    pub head_branch: String,
    pub title: String,
    pub body_file: std::path::PathBuf,
    pub cwd: Option<std::path::PathBuf>,
}

/// Check run node extracted from GitHub's GraphQL `statusCheckRollup`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckRunSummary {
    pub database_id: u64,
    pub name: String,
    pub status: String,
    pub conclusion: Option<String>,
    pub completed_at: Option<String>,
    pub details_url: String,
    pub workflow_run_id: Option<u64>,
    pub run_attempt: Option<u64>,
}

/// Required GitHub Actions checks on a PR commit.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RequiredCiReport {
    /// Single-job required checks that completed with `FAILURE`.
    pub single_job_failures: Vec<CheckRunSummary>,
    /// All required GitHub Actions check runs grouped by job name (for rerun flake checks).
    pub groups: BTreeMap<String, Vec<CheckRunSummary>>,
}

/// Diagnosed hosted CI infrastructure reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CiFailureReason {
    Billing,
    RunnerImage,
}

impl CiFailureReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Billing => "billing",
            Self::RunnerImage => "runner-image",
        }
    }

    pub fn message(&self) -> &'static str {
        match self {
            Self::Billing => {
                "GitHub Actions could not start the job because of account billing or its spending limit."
            }
            Self::RunnerImage => {
                "The installed Playwright version cannot run Chromium on this Ubuntu runner image."
            }
        }
    }
}

/// Inline review comment attached to an owner review.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerInlineComment {
    pub id: u64,
    pub body: String,
    pub path: Option<String>,
    pub line: Option<i64>,
    pub side: Option<String>,
    pub original_line: Option<i64>,
}

/// Actionable owner review on the published commit (not superseded by a later approval).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerReview {
    pub id: u64,
    pub body: String,
    pub submitted_at: String,
    pub state: String,
    pub comments: Vec<OwnerInlineComment>,
}

/// Summary of owner feedback + audit counters for non-owner entries.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OwnerReviewSummary {
    pub reviews: Vec<OwnerReview>,
    pub approved_at: Option<String>,
    pub ignored_non_owner: usize,
}

/// Rust test that failed on attempt `N-1` and passed on attempt `N` for the same commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlakyTestMatch {
    pub test: String,
    pub workflow_run_id: u64,
    pub failed_job_url: String,
    pub passed_job_url: String,
    pub attempt: u64,
}

/// Summary of check runs and commit statuses observed on a PR head commit for landing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LandingChecksSummary {
    pub passed: usize,
    pub pending: usize,
    pub failed: Vec<String>,
}

/// Live PR metadata fetched by the controller Land Queue before rebasing or merging.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LandingPrInfo {
    pub url: String,
    pub number: u64,
    pub state: PullRequestState,
    pub is_draft: bool,
    /// Only an explicit false permits writing the PR branch in the base repository.
    pub is_cross_repository: Option<bool>,
    pub head_ref_name: String,
    pub base_ref_name: String,
    pub head_ref_oid: String,
    pub mergeable: String,
    pub merge_state_status: String,
    pub review_decision: Option<String>,
    pub checks: LandingChecksSummary,
    #[serde(default)]
    pub changed_files: Option<usize>,
    #[serde(default)]
    pub additions: Option<usize>,
    #[serde(default)]
    pub deletions: Option<usize>,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub files_truncated: bool,
    /// `Some(true)` only when every commit in the PR reports `signature.isValid == true`
    /// and the commit list is complete. `None` when not reported by the forge.
    #[serde(default)]
    pub all_commits_signed: Option<bool>,
    /// Unresolved PR review thread count (`Some(0)` means zero unresolved threads).
    #[serde(default)]
    pub unresolved_review_threads: Option<usize>,
    /// Reconstructed default squash commit body from PR commits (preserving commit list and
    /// `Co-authored-by:` / `Signed-off-by:` trailers when appending `Verified-by:`).
    #[serde(default)]
    pub squash_commit_body: Option<String>,
}

/// Complete commit identity and parent list for the PR head commit reported by GitHub.
///
/// Only populated when GitHub returns an unambiguous single `headCommit` node whose
/// `commit.oid` is a valid lowercase 40-hex SHA matching `headRefOid`, with complete
/// parent pagination metadata (`totalCount == nodes.len()`, `pageInfo.hasNextPage == false`),
/// and every parent entry is a valid lowercase 40-hex SHA without filtering out malformed entries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadCommitLineage {
    pub oid: String,
    pub parents: Vec<String>,
    pub total_parent_count: u64,
    pub parents_has_next_page: bool,
}

/// Live PR metadata fetched before executing GitHub's Update Pull Request Branch API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrBranchUpdateInfo {
    pub url: String,
    pub number: u64,
    pub state: PullRequestState,
    pub is_draft: bool,
    /// Only an explicit `Some(false)` permits updating the PR branch in the base repository.
    pub is_cross_repository: Option<bool>,
    /// Repository default branch name reported by GitHub (`defaultBranchRef.name`).
    pub default_branch_name: Option<String>,
    pub head_ref_name: String,
    pub head_ref_oid: String,
    pub base_ref_name: String,
    pub base_ref_oid: Option<String>,
    pub mergeable: String,
    pub merge_state_status: String,
    /// Commits `base_ref_oid` is ahead of `head_ref_oid` (`0` means already up to date).
    /// `None` means unknown and must fail closed.
    pub behind_by: Option<u64>,
    /// `Some(true)` when GitHub auto-merge is enabled, `Some(false)` when disabled, `None` when unknown.
    pub auto_merge_enabled: Option<bool>,
    /// `Some(true)` when PR is in GitHub's merge queue, `Some(false)` when not, `None` when unknown.
    pub in_merge_queue: Option<bool>,
    /// `Some(true)` only when every commit in the PR reports `signature.isValid == true`
    /// and the commit list is complete. `None` when not reported by the forge.
    pub all_commits_signed: Option<bool>,
    /// Complete head commit identity and parent list reported by GitHub
    /// (`headCommit.nodes[0].commit`). `None` when missing, truncated, malformed,
    /// ambiguous, or inconsistent with `head_ref_oid`.
    #[serde(default)]
    pub head_commit: Option<HeadCommitLineage>,
}

/// Result of `PUT /repos/{owner}/{repo}/pulls/{pull_number}/update-branch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrBranchUpdateAccepted {
    /// True when GitHub accepted the asynchronous branch update (`202 Accepted`).
    pub accepted: bool,
    pub message: Option<String>,
}

/// Outcome matched inside Rust cargo test step logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestOutcome {
    Ok,
    Failed,
}

/// Raw review record prior to superseding-approval reduction.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RawOwnerReview {
    pub id: u64,
    #[serde(default)]
    pub body: Option<String>,
    pub submitted_at: String,
    pub state: String,
}

/// Raw inline comment record prior to grouping onto reviews.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RawInlineComment {
    pub id: u64,
    pub review: Option<u64>,
    #[serde(default)]
    pub body: Option<String>,
    pub path: Option<String>,
    pub line: Option<i64>,
    pub side: Option<String>,
    pub original_line: Option<i64>,
}

/// Detailed failure entry returned by [`GitHub::commit_checks`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedCheckDetail {
    pub name: String,
    pub conclusion: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

/// Latest GitHub Actions check run (app [`ACTIONS_APP_ID`]) recorded for one check name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionsCheckRun {
    pub head_sha: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conclusion: Option<String>,
    /// GitHub check run id; for Actions this is the job id, unique per attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_run_id: Option<u64>,
    /// Workflow run parsed from `details_url` (`.../actions/runs/{id}/job/{id}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_run_id: Option<u64>,
    /// Run attempt when `details_url` names one (`.../attempts/{n}/...`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_attempt: Option<u64>,
    /// RFC 3339 `started_at` as GitHub reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    /// RFC 3339 `completed_at` as GitHub reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<String>,
}

/// Number following `marker` in `url` (`/actions/runs/` -> `123`).
fn url_number_after(url: &str, marker: &str) -> Option<u64> {
    let rest = &url[url.find(marker)? + marker.len()..];
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

/// Aggregated GitHub check runs and legacy commit statuses for a commit SHA.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitChecksReport {
    /// Latest GitHub Actions run per check name. Runs from other apps and legacy
    /// statuses never appear here, so they cannot satisfy or mask a named gate.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub actions_runs: BTreeMap<String, ActionsCheckRun>,
    pub passed: Vec<String>,
    pub pending: Vec<String>,
    pub failed: Vec<FailedCheckDetail>,
}

/// How a report measures up against [`RequiredActionsChecks`] on one exact revision.
///
/// Every required check lands in exactly one bucket, or in none when it is satisfied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActionsGateReport {
    /// Required checks with a rejecting conclusion, as `(name, reason)`.
    pub failed: Vec<(String, String)>,
    /// Required checks still queued or running (or allowed skips awaiting siblings).
    pub pending: Vec<String>,
    /// Required checks with no GitHub Actions run on this revision.
    pub missing: Vec<String>,
}

impl ActionsGateReport {
    pub fn is_satisfied(&self) -> bool {
        self.failed.is_empty() && self.pending.is_empty() && self.missing.is_empty()
    }

    /// Human-readable `name (reason)` list of rejected checks.
    pub fn describe_failed(&self) -> String {
        self.failed
            .iter()
            .map(|(name, reason)| format!("{name:?} ({reason})"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl CommitChecksReport {
    pub fn total(&self) -> usize {
        self.passed.len() + self.pending.len() + self.failed.len()
    }

    /// Evaluate required GitHub Actions checks against the exact candidate `head`.
    ///
    /// Only `success` satisfies a check. A run on another revision, `neutral`,
    /// `stale`, `failure`, `cancelled`, `timed_out`, `action_required`, and
    /// `startup_failure` all reject. `skipped` rejects unless the policy allows it
    /// for that check and no other check on the revision failed.
    pub fn required_actions_gate(
        &self,
        head: &str,
        policy: &RequiredActionsChecks,
    ) -> ActionsGateReport {
        let mut gate = ActionsGateReport::default();
        let sibling_failed = !self.failed.is_empty()
            || self.actions_runs.values().any(|run| {
                run.status == "completed"
                    && !matches!(
                        run.conclusion.as_deref(),
                        None | Some("success" | "skipped" | "neutral")
                    )
            });
        for name in &policy.checks {
            let Some(run) = self.actions_runs.get(name) else {
                gate.missing.push(name.clone());
                continue;
            };
            if run.head_sha != head {
                gate.failed
                    .push((name.clone(), format!("ran on {}", run.head_sha)));
                continue;
            }
            match (run.status.as_str(), run.conclusion.as_deref()) {
                ("completed", Some("success")) => {}
                ("completed", Some("skipped")) if policy.allows_skipped(name) => {
                    if sibling_failed {
                        gate.failed
                            .push((name.clone(), "skipped after another check failed".into()));
                    } else if !self.pending.is_empty() {
                        gate.pending.push(name.clone());
                    }
                }
                ("completed", Some(conclusion)) => {
                    gate.failed.push((name.clone(), conclusion.to_owned()));
                }
                _ => gate.pending.push(name.clone()),
            }
        }
        gate
    }
}

/// GitHub pull request merge strategy passed to `gh pr merge` or REST merge API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrMergeMethod {
    Squash,
    Merge,
    Rebase,
}

impl PrMergeMethod {
    pub const fn as_gh_flag(self) -> &'static str {
        match self {
            Self::Squash => "--squash",
            Self::Merge => "--merge",
            Self::Rebase => "--rebase",
        }
    }

    pub const fn as_api_str(self) -> &'static str {
        match self {
            Self::Squash => "squash",
            Self::Merge => "merge",
            Self::Rebase => "rebase",
        }
    }
}

/// GitHub operations required by order up's publication, CI, feedback, and
/// delivery-history loops.
#[async_trait]
pub trait GitHub: Send + Sync {
    /// Whether this client refuses writes to `repository` without a request.
    fn is_read_only_for(&self, _repository: &str) -> bool {
        false
    }

    async fn view_pr(&self, url: &str) -> AdapterResult<PullRequestView>;

    async fn fetch_pr_lifecycle(
        &self,
        repository: &str,
        number: u64,
        observed_at: OffsetDateTime,
    ) -> AdapterResult<PrLifecycleReceipt>;

    async fn find_branch_pr(
        &self,
        repository: &str,
        base_ref: &str,
        branch: &str,
        head: &str,
    ) -> AdapterResult<Option<BranchPrMatch>>;

    async fn list_open_order_up_prs(&self, repository: &str) -> AdapterResult<Vec<OpenOrderUpPr>>;

    async fn create_draft_pr(&self, req: &CreateDraftPrRequest) -> AdapterResult<String>;

    async fn set_commit_status(
        &self,
        repository: &str,
        head: &str,
        state: &str,
        context: &str,
        description: &str,
    ) -> AdapterResult<()>;

    async fn required_ci_checks(
        &self,
        repository: &str,
        number: u64,
        head: &str,
    ) -> AdapterResult<RequiredCiReport>;

    async fn diagnose_ci_failure(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Option<CiFailureReason>>;

    async fn owner_reviews(
        &self,
        repository: &str,
        number: u64,
        head: &str,
        owner: &str,
    ) -> AdapterResult<OwnerReviewSummary>;

    async fn investigate_flaky_rerun(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Vec<FlakyTestMatch>>;

    /// Inspect live PR state, draft flag, head/base refs, mergeability, and check rollup
    /// for the per-repo Land Queue.
    async fn inspect_pr_for_landing(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<LandingPrInfo>;

    /// Merge a PR via GitHub's normal branch-protected merge path (`--squash|--merge|--rebase --match-head-commit`).
    /// Never uses `--admin` or bypasses branch protection.
    /// Optional `commit_body` is attached to squash/merge commits (omitted for rebase).
    async fn merge_pr(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
        method: PrMergeMethod,
        commit_body: Option<&str>,
    ) -> AdapterResult<()>;

    /// Number of the open same-repository PR whose head branch is `branch`, if any.
    /// Used to detect stacked PRs (child base == parent head branch).
    async fn open_pr_for_head_branch(
        &self,
        _repository: &str,
        _branch: &str,
    ) -> AdapterResult<Option<u64>> {
        Ok(None)
    }

    /// Retarget a PR to a new base branch (stack child after its parent merged).
    async fn update_pr_base(
        &self,
        _repository: &str,
        _number: u64,
        _base: &str,
    ) -> AdapterResult<()> {
        Err(AdapterError::refused(
            None,
            "updating a PR base branch is not supported by this GitHub client",
        ))
    }

    /// Promote a draft pull request to ready for review after confirming it is OPEN
    /// and still points at `expected_head_sha`. No-op if the PR is already non-draft.
    async fn mark_pr_ready(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> AdapterResult<()>;

    /// Inspect live PR state, default branch, mergeability, behind-by count, auto-merge,
    /// merge queue, and commit signing status before executing GitHub Update Pull Request Branch.
    async fn inspect_pr_for_branch_update(
        &self,
        _repository: &str,
        _number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        Err(AdapterError::refused(
            None,
            "PR branch update inspection is not supported by this GitHub client",
        ))
    }

    /// Invoke GitHub's `PUT /repos/{owner}/{repo}/pulls/{pull_number}/update-branch`
    /// guarded by `expected_head_sha`.
    async fn update_pr_branch(
        &self,
        _repository: &str,
        _number: u64,
        _expected_head_sha: &str,
    ) -> AdapterResult<PrBranchUpdateAccepted> {
        Err(AdapterError::refused(
            None,
            "PR branch update is not supported by this GitHub client",
        ))
    }

    /// Read the current draft description only if the assigned PR still matches.
    async fn draft_body(
        &self,
        _repo: &str,
        _number: u64,
        _branch: &str,
        _base: &str,
        _head: &str,
    ) -> AdapterResult<String> {
        Err(AdapterError::refused(
            None,
            "Draft descriptions are unavailable",
        ))
    }

    /// Replace a pull request's description body.
    async fn update_pr_body(&self, repository: &str, number: u64, body: &str) -> AdapterResult<()>;

    /// Post a concise status/dequeue notice comment on a PR.
    async fn comment_pr(&self, repository: &str, number: u64, body: &str) -> AdapterResult<()>;

    /// Inspect GitHub check runs and combined commit statuses for a commit SHA.
    ///
    /// Used by `RemoteCiVerifier` in rootless/Buzz remote mode to wait for real
    /// repository CI checks rather than running local `order-up-expo` stages.
    async fn commit_checks(
        &self,
        _repository: &str,
        _head: &str,
    ) -> AdapterResult<CommitChecksReport> {
        Ok(CommitChecksReport::default())
    }
}

pub(crate) fn checked_draft_body(
    pr: &Value,
    repo: &str,
    number: u64,
    branch: &str,
    base: &str,
    head: &str,
) -> AdapterResult<String> {
    if pr["number"] != number
        || pr["state"] != "open"
        || pr["draft"] != true
        || ["head", "base"].iter().any(|&side| {
            pr[side]["repo"]["full_name"]
                .as_str()
                .is_none_or(|name| !name.eq_ignore_ascii_case(repo))
        })
        || pr["head"]["ref"] != branch
        || pr["base"]["ref"] != base
        || pr["head"]["sha"] != head
    {
        return Err(AdapterError::refused(
            None,
            "Draft, branch or commit changed. Refresh the run.",
        ));
    }
    match pr.get("body") {
        Some(Value::String(body)) => Ok(body.clone()),
        Some(Value::Null) => Ok(String::new()),
        _ => Err(AdapterError::malformed("Missing PR description")),
    }
}

/// Parse a GitHub pull request URL with the adapter's malformed-input diagnostics.
pub fn parse_pr_ref(url: &str) -> AdapterResult<PrRef> {
    PrRef::try_parse_github_pr(url).map_err(|err| AdapterError::malformed(err.to_string()))
}

/// Return the normalized repository and number for callers that need the tuple.
pub fn parse_pr_url(url: &str) -> AdapterResult<(String, u64)> {
    let pr = parse_pr_ref(url)?;
    Ok((pr.repo().path().as_str().to_owned(), pr.number()))
}

/// Parse an RFC 3339 timestamp with mandatory UTC offset and convert to UTC.
pub fn parse_rfc3339_utc(raw: &str) -> AdapterResult<OffsetDateTime> {
    let parsed = OffsetDateTime::parse(raw, &Rfc3339).map_err(|err| {
        AdapterError::malformed(format!("Invalid GitHub timestamp `{raw}`: {err}"))
    })?;
    Ok(parsed.to_offset(UtcOffset::UTC))
}

/// Validate a GitHub REST PR payload against expected identity and monotonic timestamps.
pub fn validate_pr_lifecycle(
    repository: &str,
    number: u64,
    pull: &Value,
    observed_at: OffsetDateTime,
) -> AdapterResult<PrLifecycleReceipt> {
    let repo_lower = repository.to_ascii_lowercase();
    let obj = pull
        .as_object()
        .ok_or_else(|| AdapterError::malformed("GitHub returned a non-object pull request"))?;
    let wrong_pr = || AdapterError::malformed("GitHub returned another pull request");
    let remote_number = obj
        .get("number")
        .and_then(Value::as_u64)
        .ok_or_else(wrong_pr)?;
    let html_url = obj
        .get("html_url")
        .and_then(Value::as_str)
        .ok_or_else(wrong_pr)?;
    let base_repo = obj
        .get("base")
        .and_then(|b| b.get("repo"))
        .and_then(|r| r.get("full_name"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();

    if remote_number != number {
        return Err(wrong_pr());
    }
    let pr = parse_pr_ref(html_url)?;
    if pr.repo().path().as_str() != repo_lower || pr.number() != number || base_repo != repo_lower {
        return Err(wrong_pr());
    }

    let opened_raw = obj
        .get("created_at")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("GitHub lifecycle record is missing created_at"))?;
    let opened_at = parse_rfc3339_utc(opened_raw)?;

    let merged_at = match obj.get("merged_at") {
        Some(Value::String(raw)) => Some(parse_rfc3339_utc(raw)?),
        Some(Value::Null) | None => None,
        _ => {
            return Err(AdapterError::malformed(
                "GitHub lifecycle record has invalid merged_at",
            ));
        }
    };
    let closed_at = match obj.get("closed_at") {
        Some(Value::String(raw)) => Some(parse_rfc3339_utc(raw)?),
        Some(Value::Null) | None => None,
        _ => {
            return Err(AdapterError::malformed(
                "GitHub lifecycle record has invalid closed_at",
            ));
        }
    };

    let expected_state = if closed_at.is_some() {
        "closed"
    } else {
        "open"
    };
    let actual_state = obj.get("state").and_then(Value::as_str).unwrap_or_default();
    if actual_state != expected_state
        || (merged_at.is_some() && closed_at.is_none())
        || matches!((merged_at, closed_at), (Some(m), Some(c)) if m > c)
        || matches!(merged_at, Some(m) if m < opened_at)
        || matches!(closed_at, Some(c) if c < opened_at)
    {
        return Err(AdapterError::malformed(
            "Inconsistent GitHub lifecycle timestamps",
        ));
    }

    Ok(PrLifecycleReceipt {
        repository: repo_lower,
        number,
        opened_at,
        merged_at,
        closed_at,
        url: html_url.trim_end_matches('/').to_string(),
        observed_at: observed_at.to_offset(UtcOffset::UTC),
    })
}

/// Detect GitHub Actions billing/spending-limit failure from JSON-line annotations.
pub fn classify_ci_billing(annotation_messages_jsonl: &str) -> AdapterResult<bool> {
    for line in annotation_messages_jsonl.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let message: String = serde_json::from_str(trimmed).map_err(|err| {
            AdapterError::malformed(format!("invalid annotation JSON line: {err}"))
        })?;
        if message.starts_with(BILLING_PREFIX) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Detect an incompatible Ubuntu runner image for Playwright Chromium inside a
/// bounded job log tail within the failing install step's time window.
pub fn classify_ci_runner_image(
    log_tail: &[u8],
    step_started: OffsetDateTime,
    step_completed: OffsetDateTime,
) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(
            r"(?m)^([0-9T:.Z-]+Z) (?:Error: )?ERROR: Playwright does not support chromium on ubuntu[\d.]+-(?:x64|arm64)\r?\n[0-9T:.Z-]+Z ##\[error\]Process completed with exit code [1-9]\d*\.\r?$",
        )
        .expect("valid runner image regex")
    });
    let text = String::from_utf8_lossy(log_tail);
    let start = truncate_subsec(step_started);
    let end = truncate_subsec(step_completed);
    for caps in re.captures_iter(&text) {
        if let Ok(ts) = parse_rfc3339_utc(&caps[1]) {
            let logged = truncate_subsec(ts);
            if logged >= start && logged <= end {
                return true;
            }
        }
    }
    false
}

/// Identify a completed successful rerun (attempt >= 2) of a single workflow run.
pub fn detect_successful_rerun(jobs: &[CheckRunSummary]) -> Option<&CheckRunSummary> {
    if jobs.is_empty() {
        return None;
    }
    if jobs.iter().any(|job| {
        job.status != "COMPLETED" || job.completed_at.as_deref().is_none_or(str::is_empty)
    }) {
        return None;
    }
    let mut workflow_ids = BTreeSet::new();
    let mut max_attempt = 0u64;
    for job in jobs {
        let wf = job.workflow_run_id?;
        let attempt = job.run_attempt?;
        workflow_ids.insert(wf);
        max_attempt = max_attempt.max(attempt);
    }
    if workflow_ids.len() != 1 || max_attempt < 2 {
        return None;
    }
    let latest = jobs
        .iter()
        .filter_map(|j| j.completed_at.as_deref())
        .max()?;
    let candidates: Vec<&CheckRunSummary> = jobs
        .iter()
        .filter(|j| j.completed_at.as_deref() == Some(latest))
        .collect();
    if candidates.len() == 1
        && candidates[0].conclusion.as_deref() == Some("SUCCESS")
        && candidates[0].run_attempt.unwrap_or(0) >= 2
    {
        Some(candidates[0])
    } else {
        None
    }
}

/// Extract Rust test names whose sole outcome in the step window matches `want`.
pub fn extract_step_test_names(
    log_tail: &[u8],
    step_started: OffsetDateTime,
    step_completed: OffsetDateTime,
    want: TestOutcome,
) -> BTreeSet<String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(
            r"(?m)^([\dT:Z.+-]{20,40}) test ([A-Za-z_]\w*(?:::[A-Za-z_]\w*)*) \.\.\. (ok|FAILED)\r?$",
        )
        .expect("valid cargo test line regex")
    });
    let text = String::from_utf8_lossy(log_tail);
    let start = truncate_subsec(step_started);
    let end = truncate_subsec(step_completed);
    let mut seen: BTreeMap<String, Vec<TestOutcome>> = BTreeMap::new();
    for caps in re.captures_iter(&text) {
        let name = &caps[2];
        if name.len() > 200 {
            continue;
        }
        let Ok(ts) = parse_rfc3339_utc(&caps[1]) else {
            continue;
        };
        let logged = truncate_subsec(ts);
        if logged < start || logged > end {
            continue;
        }
        let outcome = match &caps[3] {
            "ok" => TestOutcome::Ok,
            "FAILED" => TestOutcome::Failed,
            _ => continue,
        };
        seen.entry(name.to_string()).or_default().push(outcome);
    }
    seen.into_iter()
        .filter_map(|(name, outcomes)| {
            if outcomes.len() == 1 && outcomes[0] == want {
                Some(name)
            } else {
                None
            }
        })
        .collect()
}

/// Reduce raw owner reviews + inline comments, letting a later `APPROVED`
/// review on the same commit supersede older `CHANGES_REQUESTED`/`COMMENTED`.
pub fn reduce_owner_reviews(
    reviews: Vec<RawOwnerReview>,
    comments: Vec<RawInlineComment>,
    ignored_non_owner: usize,
) -> OwnerReviewSummary {
    let approved: Option<(String, u64)> = reviews
        .iter()
        .filter(|r| r.state == "APPROVED")
        .map(|r| (r.submitted_at.clone(), r.id))
        .max();
    let (approved_ts, approved_id) = match &approved {
        Some((ts, id)) => (ts.as_str(), *id),
        None => ("", 0),
    };
    let approved_at = approved.as_ref().map(|(ts, _)| ts.clone());

    let mut indexed: BTreeMap<u64, (OwnerReview, BTreeMap<u64, OwnerInlineComment>)> =
        BTreeMap::new();
    for review in reviews {
        if !matches!(review.state.as_str(), "COMMENTED" | "CHANGES_REQUESTED") {
            continue;
        }
        if (review.submitted_at.as_str(), review.id) <= (approved_ts, approved_id) {
            continue;
        }
        indexed.insert(
            review.id,
            (
                OwnerReview {
                    id: review.id,
                    body: review.body.unwrap_or_default(),
                    submitted_at: review.submitted_at,
                    state: review.state,
                    comments: Vec::new(),
                },
                BTreeMap::new(),
            ),
        );
    }

    for item in comments {
        let Some(review_id) = item.review else {
            continue;
        };
        let body = item.body.unwrap_or_default();
        if body.trim().is_empty() {
            continue;
        }
        if let Some((_, comment_map)) = indexed.get_mut(&review_id) {
            comment_map.insert(
                item.id,
                OwnerInlineComment {
                    id: item.id,
                    body,
                    path: item.path,
                    line: item.line,
                    side: item.side,
                    original_line: item.original_line,
                },
            );
        }
    }

    let result_reviews = indexed
        .into_values()
        .filter_map(|(mut review, comment_map)| {
            review.comments = comment_map.into_values().collect();
            if !review.body.trim().is_empty() || !review.comments.is_empty() {
                Some(review)
            } else {
                None
            }
        })
        .collect();

    OwnerReviewSummary {
        reviews: result_reviews,
        approved_at,
        ignored_non_owner,
    }
}

fn truncate_subsec(ts: OffsetDateTime) -> OffsetDateTime {
    let utc = ts.to_offset(UtcOffset::UTC);
    utc.replace_nanosecond(0).unwrap_or(utc)
}

pub(crate) fn install_step_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)^install playwright(?: browsers)?$").expect("valid install step regex")
    })
}

pub(crate) fn test_step_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)\btests?\b").expect("valid test step regex"))
}

fn iso_field(run: &Value, key: &str) -> Option<String> {
    run.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

/// Parse GitHub REST `/commits/{head}/check-runs` and `/commits/{head}/status`
/// payloads into a deduplicated [`CommitChecksReport`].
///
/// When a check run or status context appears multiple times (e.g. reruns), the
/// highest `id` (or latest array entry when ids are equal/absent) wins so reruns
/// supersede earlier failed attempts. Check runs are keyed by `(name, app id)`, so
/// another app's run with the same name never supersedes a GitHub Actions run.
pub fn parse_commit_checks(
    check_runs_payload: &Value,
    combined_status_payload: Option<&Value>,
) -> CommitChecksReport {
    let mut latest_runs: BTreeMap<(String, Option<u64>), (u64, &Value)> = BTreeMap::new();
    if let Some(runs) = check_runs_payload
        .get("check_runs")
        .and_then(Value::as_array)
    {
        for run in runs {
            let Some(name) = run
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let id = run.get("id").and_then(Value::as_u64).unwrap_or(0);
            let key = (
                name.to_owned(),
                run.pointer("/app/id").and_then(Value::as_u64),
            );
            match latest_runs.get(&key) {
                Some((prev_id, _)) if *prev_id > id => {}
                _ => {
                    latest_runs.insert(key, (id, run));
                }
            }
        }
    }

    let mut report = CommitChecksReport::default();
    let mut seen_names: BTreeSet<String> = BTreeSet::new();

    for ((name, app_id), (_, run)) in latest_runs {
        seen_names.insert(name.clone());
        let status = run
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("queued")
            .to_ascii_lowercase();
        let conclusion = run
            .get("conclusion")
            .and_then(Value::as_str)
            .map(str::to_ascii_lowercase);
        let details_url = run.get("details_url").and_then(Value::as_str);
        if app_id == Some(ACTIONS_APP_ID) && run["name"] == name {
            report.actions_runs.insert(
                name.clone(),
                ActionsCheckRun {
                    head_sha: run["head_sha"].as_str().unwrap_or_default().to_owned(),
                    status: status.clone(),
                    conclusion: conclusion.clone(),
                    check_run_id: run.get("id").and_then(Value::as_u64),
                    workflow_run_id: details_url
                        .and_then(|u| url_number_after(u, "/actions/runs/")),
                    run_attempt: details_url.and_then(|u| url_number_after(u, "/attempts/")),
                    started_at: iso_field(run, "started_at"),
                    completed_at: iso_field(run, "completed_at"),
                },
            );
        }
        if status != "completed" {
            report.pending.push(name);
            continue;
        }
        match conclusion.as_deref() {
            Some("success" | "neutral" | "skipped") => report.passed.push(name),
            Some(bad) => {
                let details_url = run
                    .get("details_url")
                    .or_else(|| run.get("html_url"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                let output_title = run
                    .pointer("/output/title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let output_summary = run
                    .pointer("/output/summary")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let summary = match (output_title, output_summary) {
                    (Some(t), Some(s)) if s.starts_with(t) => Some(s.to_owned()),
                    (Some(t), Some(s)) => Some(format!("{t}: {s}")),
                    (Some(t), None) => Some(t.to_owned()),
                    (None, Some(s)) => Some(s.to_owned()),
                    (None, None) => None,
                };
                report.failed.push(FailedCheckDetail {
                    name,
                    conclusion: bad.to_owned(),
                    details_url,
                    summary,
                });
            }
            None => report.pending.push(name),
        }
    }

    if let Some(statuses) = combined_status_payload
        .and_then(|v| v.get("statuses"))
        .and_then(Value::as_array)
    {
        for st in statuses {
            let Some(context) = st
                .get("context")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            if seen_names.contains(context) {
                continue;
            }
            seen_names.insert(context.to_owned());
            let state = st
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("pending")
                .to_ascii_lowercase();
            match state.as_str() {
                "success" => report.passed.push(context.to_owned()),
                "pending" => report.pending.push(context.to_owned()),
                bad => {
                    let details_url = st
                        .get("target_url")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    let summary = st
                        .get("description")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    report.failed.push(FailedCheckDetail {
                        name: context.to_owned(),
                        conclusion: bad.to_owned(),
                        details_url,
                        summary,
                    });
                }
            }
        }
    }

    report
}

pub(crate) fn parse_landing_pr_graphql(
    parsed: &Value,
    number: u64,
) -> AdapterResult<LandingPrInfo> {
    let pr = parsed
        .pointer("/data/repository/pullRequest")
        .filter(|v| v.is_object())
        .ok_or_else(|| AdapterError::malformed("Pull request not found in GraphQL reply"))?;

    let state_str = pr.get("state").and_then(Value::as_str).unwrap_or("OPEN");
    let state = match state_str {
        "OPEN" => PullRequestState::Open,
        "MERGED" => PullRequestState::Merged,
        "CLOSED" => PullRequestState::Closed,
        other => {
            return Err(AdapterError::malformed(format!(
                "Unknown pull request state: {other}"
            )))
        }
    };
    let url = pr
        .get("url")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing PR url"))?
        .to_owned();
    let head_ref_name = pr
        .get("headRefName")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing PR headRefName"))?
        .to_owned();
    let base_ref_name = pr
        .get("baseRefName")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing PR baseRefName"))?
        .to_owned();
    let head_ref_oid = pr
        .get("headRefOid")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing PR headRefOid"))?
        .to_owned();

    let mut checks = LandingChecksSummary::default();
    if let Some(nodes) = pr
        .pointer("/commits/nodes/0/commit/statusCheckRollup/contexts/nodes")
        .and_then(Value::as_array)
    {
        for node in nodes {
            let kind = node.get("__typename").and_then(Value::as_str).unwrap_or("");
            let (cname, status) = if kind == "CheckRun" {
                let cname = node.get("name").and_then(Value::as_str).unwrap_or("check");
                let st = node
                    .get("conclusion")
                    .and_then(Value::as_str)
                    .or_else(|| node.get("status").and_then(Value::as_str))
                    .unwrap_or("PENDING");
                (cname, st)
            } else {
                let cname = node
                    .get("context")
                    .and_then(Value::as_str)
                    .unwrap_or("status");
                let st = node
                    .get("state")
                    .and_then(Value::as_str)
                    .unwrap_or("PENDING");
                (cname, st)
            };
            match status {
                "SUCCESS" | "NEUTRAL" | "SKIPPED" => checks.passed += 1,
                "FAILURE" | "ERROR" | "TIMED_OUT" | "CANCELLED" | "ACTION_REQUIRED"
                | "STARTUP_FAILURE" => {
                    checks.failed.push(format!("{cname} ({status})"));
                }
                _ => checks.pending += 1,
            }
        }
    }

    let changed_files = pr
        .get("changedFiles")
        .and_then(Value::as_u64)
        .map(|n| n as usize);
    let additions = pr
        .get("additions")
        .and_then(Value::as_u64)
        .map(|n| n as usize);
    let deletions = pr
        .get("deletions")
        .and_then(Value::as_u64)
        .map(|n| n as usize);
    let (files, files_truncated) = if let Some(files_obj) = pr.get("files") {
        let nodes = files_obj
            .get("nodes")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|n| n.get("path").and_then(Value::as_str).map(ToOwned::to_owned))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let has_next = files_obj
            .pointer("/pageInfo/hasNextPage")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        (nodes, has_next)
    } else {
        (Vec::new(), false)
    };
    let all_commits_signed = pr.get("allCommits").map(|ac| {
        let total = ac.get("totalCount").and_then(Value::as_u64).unwrap_or(0) as usize;
        let nodes = ac
            .get("nodes")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        total > 0
            && nodes.len() == total
            && nodes.iter().all(|node| {
                node.pointer("/commit/signature/isValid")
                    .and_then(Value::as_bool)
                    == Some(true)
            })
    });
    let squash_commit_body = pr.get("allCommits").and_then(|ac| {
        let nodes = ac.get("nodes").and_then(Value::as_array)?;
        let entries: Vec<(&str, &str)> = nodes
            .iter()
            .filter_map(|node| {
                let c = node.get("commit")?;
                let headline = c
                    .get("messageHeadline")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                let body = c
                    .get("messageBody")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if headline.is_empty() && body.is_empty() {
                    None
                } else {
                    Some((headline, body))
                }
            })
            .collect();
        if entries.is_empty() {
            return None;
        }
        let raw = if entries.len() == 1 {
            entries[0].1.to_owned()
        } else {
            let mut parts = Vec::with_capacity(entries.len());
            for (headline, body) in entries {
                if body.is_empty() {
                    parts.push(format!("* {headline}"));
                } else if headline.is_empty() {
                    parts.push(body.to_owned());
                } else {
                    parts.push(format!("* {headline}\n\n{body}"));
                }
            }
            parts.join("\n\n")
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            // Cap reconstructed body so GitHub merge payloads stay bounded.
            Some(trimmed.chars().take(4096).collect())
        }
    });
    let unresolved_review_threads = pr.get("reviewThreads").map(|rt| {
        let total = rt.get("totalCount").and_then(Value::as_u64).unwrap_or(0) as usize;
        let nodes = rt
            .get("nodes")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let unresolved_visible = nodes
            .iter()
            .filter(|node| node.get("isResolved").and_then(Value::as_bool) != Some(true))
            .count();
        unresolved_visible + total.saturating_sub(nodes.len())
    });

    Ok(LandingPrInfo {
        url,
        number,
        state,
        is_draft: pr.get("isDraft").and_then(Value::as_bool).unwrap_or(false),
        is_cross_repository: pr.get("isCrossRepository").and_then(Value::as_bool),
        head_ref_name,
        base_ref_name,
        head_ref_oid,
        mergeable: pr
            .get("mergeable")
            .and_then(Value::as_str)
            .unwrap_or("UNKNOWN")
            .to_owned(),
        merge_state_status: pr
            .get("mergeStateStatus")
            .and_then(Value::as_str)
            .unwrap_or("UNKNOWN")
            .to_owned(),
        review_decision: pr
            .get("reviewDecision")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        checks,
        changed_files,
        additions,
        deletions,
        files,
        files_truncated,
        all_commits_signed,
        unresolved_review_threads,
        squash_commit_body,
    })
}

pub(crate) fn validate_expected_head_sha(
    expected_head_sha: &str,
    context: &str,
) -> AdapterResult<()> {
    if expected_head_sha.len() != 40
        || !expected_head_sha
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(AdapterError::malformed(format!(
            "Invalid expected_head_sha for {context}"
        )));
    }
    Ok(())
}

/// Parse [`BRANCH_UPDATE_PR_GRAPHQL`] into [`PrBranchUpdateInfo`] (with `behind_by: None`
/// until populated by the compare endpoint).
pub(crate) fn parse_branch_update_pr_graphql(
    parsed: &Value,
    expected_number: u64,
) -> AdapterResult<PrBranchUpdateInfo> {
    let repo = parsed
        .pointer("/data/repository")
        .filter(|v| v.is_object())
        .ok_or_else(|| AdapterError::malformed("Missing repository in GraphQL response"))?;
    let default_branch_name = repo
        .pointer("/defaultBranchRef/name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let pr = repo
        .get("pullRequest")
        .filter(|v| v.is_object())
        .ok_or_else(|| AdapterError::malformed("Missing pullRequest in GraphQL response"))?;
    let url = pr
        .get("url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::malformed("Missing pull request url"))?
        .to_owned();
    let number = pr
        .get("number")
        .and_then(Value::as_u64)
        .unwrap_or(expected_number);
    let state = match pr
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_uppercase()
        .as_str()
    {
        "OPEN" => PullRequestState::Open,
        "CLOSED" => PullRequestState::Closed,
        "MERGED" => PullRequestState::Merged,
        other => {
            return Err(AdapterError::malformed(format!(
                "Unexpected pull request state: {other}"
            )));
        }
    };
    let head_ref_name = pr
        .get("headRefName")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::malformed("Missing pull request headRefName"))?
        .to_owned();
    let base_ref_name = pr
        .get("baseRefName")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::malformed("Missing pull request baseRefName"))?
        .to_owned();
    let head_ref_oid = pr
        .get("headRefOid")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::malformed("Missing pull request headRefOid"))?
        .to_owned();
    let base_ref_oid = pr
        .get("baseRefOid")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .map(ToOwned::to_owned);
    let auto_merge_enabled = pr.get("autoMergeRequest").map(|v| !v.is_null());
    let in_merge_queue = pr.get("mergeQueueEntry").map(|v| !v.is_null());
    let all_commits_signed = pr.get("allCommits").and_then(|ac| {
        let total = ac.get("totalCount").and_then(Value::as_u64)? as usize;
        let nodes = ac.get("nodes").and_then(Value::as_array)?;
        if total == 0 || nodes.len() < total {
            return Some(false);
        }
        let all_valid = nodes.iter().all(|node| {
            node.pointer("/commit/signature/isValid")
                .and_then(Value::as_bool)
                == Some(true)
        });
        Some(all_valid)
    });
    let head_commit = parse_head_commit_lineage(pr, &head_ref_oid);
    Ok(PrBranchUpdateInfo {
        url,
        number,
        state,
        is_draft: pr.get("isDraft").and_then(Value::as_bool).unwrap_or(false),
        is_cross_repository: pr.get("isCrossRepository").and_then(Value::as_bool),
        default_branch_name,
        head_ref_name,
        head_ref_oid,
        base_ref_name,
        base_ref_oid,
        mergeable: pr
            .get("mergeable")
            .and_then(Value::as_str)
            .unwrap_or("UNKNOWN")
            .to_owned(),
        merge_state_status: pr
            .get("mergeStateStatus")
            .and_then(Value::as_str)
            .unwrap_or("UNKNOWN")
            .to_owned(),
        behind_by: None,
        auto_merge_enabled,
        in_merge_queue,
        all_commits_signed,
        head_commit,
    })
}

fn is_lowercase_40_hex(raw: &str) -> bool {
    raw.len() == 40 && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Strictly parse `pullRequest.headCommit` from [`BRANCH_UPDATE_PR_GRAPHQL`].
///
/// Fails closed (`None`) unless:
/// - `head_ref_oid` is a valid lowercase 40-hex SHA;
/// - `headCommit.nodes` has length 1 (no missing or ambiguous extra commit nodes);
/// - `commit.oid` is present, valid lowercase 40-hex, and equals `head_ref_oid`;
/// - `parents.totalCount` is present, `parents.pageInfo.hasNextPage` is explicitly `false`,
///   and `parents.nodes.len() == totalCount`;
/// - every element of `parents.nodes` is an object with a valid lowercase 40-hex `oid`
///   (malformed entries are never filtered out into a valid parent list).
fn parse_head_commit_lineage(pr: &Value, head_ref_oid: &str) -> Option<HeadCommitLineage> {
    if !is_lowercase_40_hex(head_ref_oid) {
        return None;
    }
    let nodes = pr
        .get("headCommit")?
        .as_object()?
        .get("nodes")?
        .as_array()?;
    if nodes.len() != 1 {
        return None;
    }
    let commit = nodes[0].as_object()?.get("commit")?.as_object()?;
    let oid = commit.get("oid")?.as_str()?;
    if !is_lowercase_40_hex(oid) || oid != head_ref_oid {
        return None;
    }
    let parents_conn = commit.get("parents")?.as_object()?;
    let total_parent_count = parents_conn.get("totalCount")?.as_u64()?;
    let parents_has_next_page = parents_conn
        .get("pageInfo")?
        .as_object()?
        .get("hasNextPage")?
        .as_bool()?;
    if parents_has_next_page {
        return None;
    }
    let parent_nodes = parents_conn.get("nodes")?.as_array()?;
    if usize::try_from(total_parent_count).ok() != Some(parent_nodes.len()) {
        return None;
    }
    let mut parents = Vec::with_capacity(parent_nodes.len());
    for node in parent_nodes {
        let parent_oid = node.as_object()?.get("oid")?.as_str()?;
        if !is_lowercase_40_hex(parent_oid) {
            return None;
        }
        parents.push(parent_oid.to_owned());
    }
    Some(HeadCommitLineage {
        oid: oid.to_owned(),
        parents,
        total_parent_count,
        parents_has_next_page,
    })
}

pub(crate) fn parse_compare_behind_by(parsed: &Value) -> Option<u64> {
    parsed.get("behind_by").and_then(Value::as_u64)
}

/// Validate PR state and head SHA from [`PR_READY_STATE_GRAPHQL`] before marking ready.
/// Returns `(node_id, is_draft)`.
pub(crate) fn parse_pr_ready_state(
    parsed: &Value,
    expected_head_sha: &str,
) -> AdapterResult<(String, bool)> {
    validate_expected_head_sha(expected_head_sha, "mark PR ready")?;
    let pr = parsed
        .pointer("/data/repository/pullRequest")
        .filter(|v| v.is_object())
        .ok_or_else(|| AdapterError::malformed("Missing pullRequest in GraphQL response"))?;
    let id = pr
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::malformed("Missing pull request node id"))?;
    let state = pr
        .get("state")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing pull request state"))?;
    let is_draft = pr
        .get("isDraft")
        .and_then(Value::as_bool)
        .ok_or_else(|| AdapterError::malformed("Missing pull request isDraft"))?;
    let head_ref_oid = pr
        .get("headRefOid")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::malformed("Missing pull request headRefOid"))?;
    if !state.eq_ignore_ascii_case("OPEN") {
        return Err(AdapterError::conflict(
            None,
            format!("Cannot mark pull request ready: state is {state}"),
        ));
    }
    if !head_ref_oid.eq_ignore_ascii_case(expected_head_sha) {
        return Err(AdapterError::conflict(
            None,
            format!(
                "Cannot mark pull request ready: head SHA changed ({head_ref_oid} != {expected_head_sha})"
            ),
        ));
    }
    Ok((id.to_owned(), is_draft))
}

pub(crate) fn verify_mark_pr_ready_response(parsed: &Value) -> AdapterResult<()> {
    let is_draft = parsed
        .pointer("/data/markPullRequestReadyForReview/pullRequest/isDraft")
        .and_then(Value::as_bool);
    match is_draft {
        Some(false) => Ok(()),
        Some(true) => Err(AdapterError::conflict(
            None,
            "GitHub reported pull request is still a draft after markPullRequestReadyForReview",
        )),
        None => Err(AdapterError::malformed(
            "Missing markPullRequestReadyForReview pullRequest payload",
        )),
    }
}

/// GitHub adapter backed by the authenticated `gh` CLI subprocess.
#[derive(Clone)]
pub struct GhCliClient {
    runner: Arc<dyn CommandRunner>,
    gh_bin: String,
    default_timeout: Duration,
}

impl GhCliClient {
    pub fn new(runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            runner,
            gh_bin: "gh".to_string(),
            default_timeout: Duration::from_secs(20),
        }
    }

    pub fn with_binary(mut self, gh_bin: impl Into<String>) -> Self {
        self.gh_bin = gh_bin.into();
        self
    }

    fn gh_spec(&self, args: Vec<String>, timeout: Duration) -> CommandSpec {
        let mut spec = CommandSpec::new(&self.gh_bin, args).with_timeout(timeout);
        if std::env::var_os("GH_TOKEN").is_none() && std::env::var_os("GITHUB_TOKEN").is_none() {
            if let Ok(token) = std::env::var("GITHUB_READ_TOKEN") {
                if !token.trim().is_empty() {
                    spec = spec.with_env("GH_TOKEN", token);
                }
            }
        }
        spec
    }

    async fn run_gh_json(
        &self,
        args: Vec<String>,
        timeout: Duration,
        cwd: Option<&Path>,
    ) -> AdapterResult<Value> {
        let mut spec = self.gh_spec(args, timeout);
        if let Some(dir) = cwd {
            spec = spec.with_cwd(dir);
        }
        let out = run_checked(self.runner.as_ref(), spec).await?;
        serde_json::from_slice(&out.stdout)
            .map_err(|err| AdapterError::malformed(format!("invalid JSON from gh: {err}")))
    }

    async fn run_gh_lines(&self, args: Vec<String>, timeout: Duration) -> AdapterResult<String> {
        let spec = self.gh_spec(args, timeout);
        let out = run_checked(self.runner.as_ref(), spec).await?;
        out.stdout_utf8()
    }

    async fn log_tail(&self, endpoint: &str) -> AdapterResult<Vec<u8>> {
        let args = vec![
            "api".to_string(),
            "--allow-escape-sequences".to_string(),
            "-H".to_string(),
            format!("Range: bytes=-{LOG_TAIL_BYTES}"),
            endpoint.to_string(),
        ];
        let spec = self.gh_spec(args, self.default_timeout);
        let out = run_tail_checked(self.runner.as_ref(), spec, LOG_TAIL_BYTES).await?;
        Ok(out.stdout)
    }

    async fn attempt_job(
        &self,
        repository: &str,
        workflow: u64,
        attempt: u64,
        name: &str,
        head: &str,
        conclusion: &str,
    ) -> AdapterResult<Option<Value>> {
        let endpoint = format!(
            "repos/{repository}/actions/runs/{workflow}/attempts/{attempt}/jobs?per_page=100"
        );
        let name_json = serde_json::to_string(name)
            .map_err(|err| AdapterError::malformed(format!("cannot encode job name: {err}")))?;
        let jq = format!(".jobs[] | select(.name == {name_json}) | @json");
        let output = self
            .run_gh_lines(
                vec![
                    "api".into(),
                    "--paginate".into(),
                    endpoint,
                    "--jq".into(),
                    jq,
                ],
                Duration::from_secs(30),
            )
            .await?;
        let mut jobs = Vec::new();
        for line in output.lines() {
            if !line.trim().is_empty() {
                let job: Value = serde_json::from_str(line).map_err(|err| {
                    AdapterError::malformed(format!("invalid attempt job JSON: {err}"))
                })?;
                jobs.push(job);
            }
        }
        if jobs.len() != 1 {
            return Ok(None);
        }
        let job = jobs.into_iter().next().expect("one job");
        let matches = job.get("name").and_then(Value::as_str) == Some(name)
            && job.get("head_sha").and_then(Value::as_str) == Some(head)
            && job.get("run_id").and_then(Value::as_u64) == Some(workflow)
            && job.get("run_attempt").and_then(Value::as_u64) == Some(attempt)
            && job.get("status").and_then(Value::as_str) == Some("completed")
            && job.get("conclusion").and_then(Value::as_str) == Some(conclusion);
        if matches {
            Ok(Some(job))
        } else {
            Ok(None)
        }
    }

    async fn owner_records_jsonl(
        &self,
        endpoint: &str,
        owner: &str,
        projection: &str,
    ) -> AdapterResult<(Vec<Value>, usize)> {
        let owner_json = serde_json::to_string(&owner.to_ascii_lowercase())
            .map_err(|err| AdapterError::malformed(format!("invalid owner login: {err}")))?;
        let condition = format!(r#"((.user.login // "") | ascii_downcase) == {owner_json}"#);
        let jq = format!(
            ".[] | if {condition} then ({projection}) else {{\"ignored\":true}} end | @json"
        );
        let output = self
            .run_gh_lines(
                vec![
                    "api".into(),
                    "--paginate".into(),
                    format!("{endpoint}?per_page=100"),
                    "--jq".into(),
                    jq,
                ],
                Duration::from_secs(30),
            )
            .await?;
        let mut kept = Vec::new();
        let mut ignored = 0usize;
        for line in output.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let row: Value = serde_json::from_str(line).map_err(|err| {
                AdapterError::malformed(format!("invalid review JSON line: {err}"))
            })?;
            if row.get("ignored").and_then(Value::as_bool) == Some(true) {
                ignored += 1;
            } else {
                kept.push(row);
            }
        }
        Ok((kept, ignored))
    }
}

#[async_trait]
impl GitHub for GhCliClient {
    async fn view_pr(&self, url: &str) -> AdapterResult<PullRequestView> {
        parse_pr_ref(url)?;
        let raw = self
            .run_gh_json(
                vec![
                    "pr".into(),
                    "view".into(),
                    url.into(),
                    "--json".into(),
                    "url,state,createdAt,mergedAt,closedAt,headRefOid".into(),
                ],
                self.default_timeout,
                None,
            )
            .await?;

        let remote_url = raw
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("Unexpected pull request identity or state"))?;
        if !remote_url.eq_ignore_ascii_case(url.trim_end_matches('/')) {
            return Err(AdapterError::malformed(
                "Unexpected pull request identity or state",
            ));
        }
        let state = match raw.get("state").and_then(Value::as_str) {
            Some("OPEN") => PullRequestState::Open,
            Some("CLOSED") => PullRequestState::Closed,
            Some("MERGED") => PullRequestState::Merged,
            _ => {
                return Err(AdapterError::malformed(
                    "Unexpected pull request identity or state",
                ));
            }
        };
        let head_ref_oid = raw
            .get("headRefOid")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("Missing pull request headRefOid"))?
            .to_string();
        let parse_opt = |key: &str| -> AdapterResult<Option<OffsetDateTime>> {
            match raw.get(key) {
                Some(Value::String(s)) if !s.is_empty() => Ok(Some(parse_rfc3339_utc(s)?)),
                Some(Value::Null) | Some(Value::String(_)) | None => Ok(None),
                _ => Err(AdapterError::malformed(format!(
                    "Invalid timestamp field `{key}`"
                ))),
            }
        };
        let created_at = parse_opt("createdAt")?;
        let merged_at = parse_opt("mergedAt")?;
        let closed_at = parse_opt("closedAt")?;

        if state != PullRequestState::Open {
            let opened = created_at
                .ok_or_else(|| AdapterError::malformed("Invalid GitHub lifecycle timestamps"))?;
            let finished = match state {
                PullRequestState::Merged => merged_at,
                PullRequestState::Closed => closed_at,
                PullRequestState::Open => unreachable!(),
            }
            .ok_or_else(|| AdapterError::malformed("Invalid GitHub lifecycle timestamps"))?;
            if finished < opened {
                return Err(AdapterError::malformed(
                    "Invalid GitHub lifecycle timestamps",
                ));
            }
        }

        Ok(PullRequestView {
            url: remote_url.to_string(),
            state,
            created_at,
            merged_at,
            closed_at,
            head_ref_oid,
        })
    }

    async fn fetch_pr_lifecycle(
        &self,
        repository: &str,
        number: u64,
        observed_at: OffsetDateTime,
    ) -> AdapterResult<PrLifecycleReceipt> {
        let raw = self
            .run_gh_json(
                vec![
                    "api".into(),
                    "--hostname".into(),
                    "github.com".into(),
                    format!("repos/{repository}/pulls/{number}"),
                ],
                Duration::from_secs(10),
                None,
            )
            .await?;
        validate_pr_lifecycle(repository, number, &raw, observed_at)
    }

    async fn find_branch_pr(
        &self,
        repository: &str,
        base_ref: &str,
        branch: &str,
        head: &str,
    ) -> AdapterResult<Option<BranchPrMatch>> {
        let raw = self
            .run_gh_json(
                vec![
                    "pr".into(),
                    "list".into(),
                    "--repo".into(),
                    repository.into(),
                    "--state".into(),
                    "all".into(),
                    "--head".into(),
                    branch.into(),
                    "--json".into(),
                    "isCrossRepository,headRefName,headRefOid,baseRefName,number,state".into(),
                ],
                self.default_timeout,
                None,
            )
            .await?;
        let arr = raw
            .as_array()
            .ok_or_else(|| AdapterError::malformed("gh pr list returned non-array"))?;
        let matches: Vec<&Value> = arr
            .iter()
            .filter(|pr| {
                pr.get("isCrossRepository").and_then(Value::as_bool) == Some(false)
                    && pr.get("headRefName").and_then(Value::as_str) == Some(branch)
            })
            .collect();
        if matches.is_empty() {
            return Ok(None);
        }
        if matches.len() != 1 {
            return Err(AdapterError::conflict(
                None,
                "Inspect the existing order up branch and pull request before publishing.",
            ));
        }
        let pr = matches[0];
        let number = pr.get("number").and_then(Value::as_u64).unwrap_or(0);
        let state = match pr.get("state").and_then(Value::as_str) {
            Some("OPEN") => PullRequestState::Open,
            Some("CLOSED") => PullRequestState::Closed,
            Some("MERGED") => PullRequestState::Merged,
            _ => {
                return Err(AdapterError::conflict(
                    None,
                    "Inspect the existing order up branch and pull request before publishing.",
                ));
            }
        };
        if pr.get("headRefOid").and_then(Value::as_str) != Some(head)
            || pr.get("baseRefName").and_then(Value::as_str) != Some(base_ref)
            || number < 1
        {
            return Err(AdapterError::conflict(
                None,
                "Inspect the existing order up branch and pull request before publishing.",
            ));
        }
        Ok(Some(BranchPrMatch {
            url: format!("https://github.com/{repository}/pull/{number}"),
            number,
            state,
        }))
    }

    async fn list_open_order_up_prs(&self, repository: &str) -> AdapterResult<Vec<OpenOrderUpPr>> {
        let quota_refs = BRANCH_PREFIXES
            .iter()
            .map(|p| format!(r#"($ref | startswith("{p}"))"#))
            .collect::<Vec<_>>()
            .join(" or ");
        let jq = format!(
            ".[] | select(.head.ref as $ref | ({quota_refs})) | [.head.repo.full_name,.head.ref,.head.sha,.base.ref,.number] | @json"
        );
        let output = self
            .run_gh_lines(
                vec![
                    "api".into(),
                    "--paginate".into(),
                    format!("repos/{repository}/pulls?state=open&per_page=100"),
                    "--jq".into(),
                    jq,
                ],
                Duration::from_secs(30),
            )
            .await?;

        let mut results = Vec::new();
        for line in output.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let row: Vec<Value> = serde_json::from_str(line).map_err(|err| {
                AdapterError::malformed(format!("invalid open PR JSON row: {err}"))
            })?;
            if row.len() != 5 {
                return Err(AdapterError::malformed(
                    "Incomplete GitHub pull request identity",
                ));
            }
            if row[0].is_null() {
                continue; // Deleted fork cannot be the enrolled head repository.
            }
            let origin = row[0].as_str().ok_or_else(|| {
                AdapterError::malformed("Incomplete GitHub pull request identity")
            })?;
            let head_ref = row[1].as_str().ok_or_else(|| {
                AdapterError::malformed("Incomplete GitHub pull request identity")
            })?;
            let head_sha = row[2].as_str().ok_or_else(|| {
                AdapterError::malformed("Incomplete GitHub pull request identity")
            })?;
            let base_ref = row[3].as_str().ok_or_else(|| {
                AdapterError::malformed("Incomplete GitHub pull request identity")
            })?;
            let number = row[4].as_u64().filter(|n| *n >= 1).ok_or_else(|| {
                AdapterError::malformed("Incomplete GitHub pull request identity")
            })?;
            if !origin.eq_ignore_ascii_case(repository) {
                continue;
            }
            results.push(OpenOrderUpPr {
                repository: repository.to_string(),
                head_ref: head_ref.to_string(),
                head_sha: head_sha.to_string(),
                base_ref: base_ref.to_string(),
                number,
            });
        }
        Ok(results)
    }

    async fn create_draft_pr(&self, req: &CreateDraftPrRequest) -> AdapterResult<String> {
        let mut spec = CommandSpec::new(
            &self.gh_bin,
            vec![
                "pr".into(),
                "create".into(),
                "--repo".into(),
                req.repository.clone(),
                "--base".into(),
                req.base_branch.clone(),
                "--head".into(),
                req.head_branch.clone(),
                "--draft".into(),
                "--title".into(),
                req.title.clone(),
                "--body-file".into(),
                req.body_file.to_string_lossy().into_owned(),
            ],
        )
        .with_timeout(Duration::from_secs(120));
        if let Some(ref cwd) = req.cwd {
            spec = spec.with_cwd(cwd);
        }
        let out = run_checked(self.runner.as_ref(), spec).await?;
        let url = out.stdout_utf8()?.trim().to_string();
        parse_pr_ref(&url)?;
        Ok(url)
    }

    async fn set_commit_status(
        &self,
        repository: &str,
        head: &str,
        state: &str,
        context: &str,
        description: &str,
    ) -> AdapterResult<()> {
        let spec = CommandSpec::new(
            &self.gh_bin,
            vec![
                "api".into(),
                format!("repos/{repository}/statuses/{head}"),
                "-f".into(),
                format!("state={state}"),
                "-f".into(),
                format!("context={context}"),
                "-f".into(),
                format!("description={description}"),
            ],
        )
        .with_timeout(self.default_timeout);
        run_checked(self.runner.as_ref(), spec).await?;
        Ok(())
    }

    async fn required_ci_checks(
        &self,
        repository: &str,
        number: u64,
        head: &str,
    ) -> AdapterResult<RequiredCiReport> {
        let (owner, repo) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::refused(None, "Invalid repository slug"))?;

        let mut cursor: Option<String> = None;
        let mut by_name: BTreeMap<String, BTreeMap<u64, CheckRunSummary>> = BTreeMap::new();

        loop {
            let mut args = vec![
                "api".into(),
                "graphql".into(),
                "-f".into(),
                format!("query={REQUIRED_CHECKS_GRAPHQL}"),
                "-f".into(),
                format!("owner={owner}"),
                "-f".into(),
                format!("repo={repo}"),
                "-F".into(),
                format!("number={number}"),
            ];
            if let Some(ref c) = cursor {
                args.push("-f".into());
                args.push(format!("endCursor={c}"));
            }
            let page = self.run_gh_json(args, self.default_timeout, None).await?;
            let pr = page
                .pointer("/data/repository/pullRequest")
                .ok_or_else(|| {
                    AdapterError::malformed("Missing pullRequest in GraphQL response")
                })?;
            if pr.get("state").and_then(Value::as_str) != Some("OPEN")
                || pr.get("headRefOid").and_then(Value::as_str) != Some(head)
            {
                return Ok(RequiredCiReport::default());
            }
            let commit_nodes = pr
                .pointer("/commits/nodes")
                .and_then(Value::as_array)
                .ok_or_else(|| AdapterError::malformed("PR commit unavailable"))?;
            if commit_nodes.len() != 1 {
                return Err(AdapterError::malformed("PR commit unavailable"));
            }
            let commit = commit_nodes[0]
                .get("commit")
                .ok_or_else(|| AdapterError::malformed("PR commit unavailable"))?;
            if commit.get("oid").and_then(Value::as_str) != Some(head) {
                return Err(AdapterError::conflict(
                    None,
                    "PR check results are still changing",
                ));
            }
            let Some(rollup) = commit.get("statusCheckRollup").filter(|v| !v.is_null()) else {
                return Ok(RequiredCiReport::default());
            };
            let contexts = rollup
                .get("contexts")
                .ok_or_else(|| AdapterError::malformed("Missing statusCheckRollup contexts"))?;
            let nodes = contexts
                .get("nodes")
                .and_then(Value::as_array)
                .ok_or_else(|| AdapterError::malformed("Missing statusCheckRollup nodes"))?;

            for node in nodes {
                let is_required = node
                    .get("isRequired")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let app_id = node
                    .pointer("/checkSuite/app/databaseId")
                    .and_then(Value::as_u64);
                if !is_required || app_id != Some(ACTIONS_APP_ID) {
                    continue;
                }
                let Some(database_id) = node.get("databaseId").and_then(Value::as_u64) else {
                    continue;
                };
                let Some(name) = node.get("name").and_then(Value::as_str) else {
                    continue;
                };
                let status = node
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let conclusion = node
                    .get("conclusion")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                let completed_at = node
                    .get("completedAt")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                let details_url = node
                    .get("detailsUrl")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let workflow_run_id = node
                    .pointer("/checkSuite/workflowRun/databaseId")
                    .and_then(Value::as_u64);
                let run_attempt = node
                    .pointer("/checkSuite/workflowRun/runAttempt")
                    .and_then(Value::as_u64);

                by_name.entry(name.to_string()).or_default().insert(
                    database_id,
                    CheckRunSummary {
                        database_id,
                        name: name.to_string(),
                        status,
                        conclusion,
                        completed_at,
                        details_url,
                        workflow_run_id,
                        run_attempt,
                    },
                );
            }

            let has_next = contexts
                .pointer("/pageInfo/hasNextPage")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !has_next {
                break;
            }
            let following = contexts
                .pointer("/pageInfo/endCursor")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
            match following {
                Some(next) if cursor.as_deref() != Some(next.as_str()) => cursor = Some(next),
                _ => {
                    return Err(AdapterError::malformed(
                        "Incomplete GitHub check pagination",
                    ));
                }
            }
        }

        let mut single_job_failures = Vec::new();
        let mut groups = BTreeMap::new();
        for (name, job_map) in by_name {
            let jobs: Vec<CheckRunSummary> = job_map.into_values().collect();
            if jobs.len() == 1
                && jobs[0].status == "COMPLETED"
                && jobs[0].conclusion.as_deref() == Some("FAILURE")
            {
                single_job_failures.push(jobs[0].clone());
            }
            groups.insert(name, jobs);
        }

        Ok(RequiredCiReport {
            single_job_failures,
            groups,
        })
    }

    async fn diagnose_ci_failure(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Option<CiFailureReason>> {
        let prefix = format!("https://github.com/{repository}/actions/runs/");
        if !check
            .details_url
            .to_ascii_lowercase()
            .starts_with(&prefix.to_ascii_lowercase())
        {
            return Ok(None);
        }
        let rest = &check.details_url[prefix.len()..];
        let Some((run_id_str, job_id_str)) = rest.split_once("/job/") else {
            return Ok(None);
        };
        let (Ok(run_id), Ok(job_id)) = (run_id_str.parse::<u64>(), job_id_str.parse::<u64>())
        else {
            return Ok(None);
        };

        let endpoint = format!("repos/{repository}/actions/jobs/{job_id}");
        let job = self
            .run_gh_json(
                vec!["api".into(), endpoint.clone()],
                self.default_timeout,
                None,
            )
            .await?;

        let expected_check_run_url = format!(
            "https://api.github.com/repos/{repository}/check-runs/{}",
            check.database_id
        );
        let check_run_url = job
            .get("check_run_url")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if job.get("head_sha").and_then(Value::as_str) != Some(head)
            || job.get("status").and_then(Value::as_str) != Some("completed")
            || job.get("conclusion").and_then(Value::as_str) != Some("failure")
            || job.get("run_id").and_then(Value::as_u64) != Some(run_id)
            || job.get("id").and_then(Value::as_u64) != Some(job_id)
            || !check_run_url.eq_ignore_ascii_case(&expected_check_run_url)
        {
            return Err(AdapterError::conflict(
                None,
                "GitHub job identity changed during CI observation",
            ));
        }

        let steps = job
            .get("steps")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::malformed("GitHub job steps unavailable"))?;

        if steps.is_empty() {
            let annotations = format!(
                "repos/{repository}/check-runs/{}/annotations?per_page=100",
                check.database_id
            );
            let messages = self
                .run_gh_lines(
                    vec![
                        "api".into(),
                        "--paginate".into(),
                        annotations,
                        "--jq".into(),
                        r#".[] | select(.path == ".github" and .annotation_level == "failure") | .message | @json"#.into(),
                    ],
                    self.default_timeout,
                )
                .await?;
            if classify_ci_billing(&messages)? {
                return Ok(Some(CiFailureReason::Billing));
            }
            return Ok(None);
        }

        let failed_steps: Vec<&Value> = steps
            .iter()
            .filter(|s| s.get("conclusion").and_then(Value::as_str) == Some("failure"))
            .collect();
        if failed_steps.len() == 1 {
            let step = failed_steps[0];
            let step_name = step.get("name").and_then(Value::as_str).unwrap_or_default();
            if install_step_regex().is_match(step_name) {
                let start_raw = step
                    .get("started_at")
                    .and_then(Value::as_str)
                    .ok_or_else(|| AdapterError::malformed("Missing step started_at"))?;
                let end_raw = step
                    .get("completed_at")
                    .and_then(Value::as_str)
                    .ok_or_else(|| AdapterError::malformed("Missing step completed_at"))?;
                let start = parse_rfc3339_utc(start_raw)?;
                let end = parse_rfc3339_utc(end_raw)?;
                let tail = self.log_tail(&format!("{endpoint}/logs")).await?;
                if classify_ci_runner_image(&tail, start, end) {
                    return Ok(Some(CiFailureReason::RunnerImage));
                }
            }
        }
        Ok(None)
    }

    async fn owner_reviews(
        &self,
        repository: &str,
        number: u64,
        head: &str,
        owner: &str,
    ) -> AdapterResult<OwnerReviewSummary> {
        let base_endpoint = format!("repos/{repository}/pulls/{number}");
        let head_json = serde_json::to_string(head)
            .map_err(|err| AdapterError::malformed(format!("invalid head SHA: {err}")))?;
        let review_projection = format!(
            "select(.commit_id == {head_json} and .submitted_at != null) | {{id,body,submitted_at,state}}"
        );
        let (raw_review_values, mut ignored) = self
            .owner_records_jsonl(
                &format!("{base_endpoint}/reviews"),
                owner,
                &review_projection,
            )
            .await?;

        let mut raw_reviews = Vec::with_capacity(raw_review_values.len());
        for value in raw_review_values {
            let review: RawOwnerReview = serde_json::from_value(value).map_err(|err| {
                AdapterError::malformed(format!("invalid owner review record: {err}"))
            })?;
            raw_reviews.push(review);
        }

        let has_candidate = {
            let approved = raw_reviews
                .iter()
                .filter(|r| r.state == "APPROVED")
                .map(|r| (r.submitted_at.as_str(), r.id))
                .max()
                .unwrap_or(("", 0));
            raw_reviews.iter().any(|r| {
                matches!(r.state.as_str(), "COMMENTED" | "CHANGES_REQUESTED")
                    && (r.submitted_at.as_str(), r.id) > approved
            })
        };

        let mut raw_comments = Vec::new();
        if has_candidate {
            let (comment_values, ignored_comments) = self
                .owner_records_jsonl(
                    &format!("{base_endpoint}/comments"),
                    owner,
                    "{id,review:.pull_request_review_id,body,path,line,side,original_line}",
                )
                .await?;
            ignored += ignored_comments;
            for value in comment_values {
                let comment: RawInlineComment = serde_json::from_value(value).map_err(|err| {
                    AdapterError::malformed(format!("invalid owner inline comment: {err}"))
                })?;
                raw_comments.push(comment);
            }
        }

        Ok(reduce_owner_reviews(raw_reviews, raw_comments, ignored))
    }

    async fn investigate_flaky_rerun(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Vec<FlakyTestMatch>> {
        let (Some(workflow), Some(attempt)) = (check.workflow_run_id, check.run_attempt) else {
            return Ok(Vec::new());
        };
        if attempt < 2 {
            return Ok(Vec::new());
        }
        let Some(passed) = self
            .attempt_job(repository, workflow, attempt, &check.name, head, "success")
            .await?
        else {
            return Ok(Vec::new());
        };
        let passed_id = passed
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| AdapterError::malformed("Missing passed job id"))?;
        let prefix = format!("https://github.com/{repository}/actions/runs/{workflow}/job/");
        let expected_details = format!("{prefix}{passed_id}");
        let expected_check_run = format!(
            "https://api.github.com/repos/{repository}/check-runs/{}",
            check.database_id
        );
        let passed_check_run = passed
            .get("check_run_url")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !check.details_url.eq_ignore_ascii_case(&expected_details)
            || !passed_check_run.eq_ignore_ascii_case(&expected_check_run)
        {
            return Ok(Vec::new());
        }

        let Some(failed) = self
            .attempt_job(
                repository,
                workflow,
                attempt - 1,
                &check.name,
                head,
                "failure",
            )
            .await?
        else {
            return Ok(Vec::new());
        };
        let failed_id = failed
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| AdapterError::malformed("Missing failed job id"))?;
        if failed_id == passed_id {
            return Ok(Vec::new());
        }

        let failed_steps = failed
            .get("steps")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::malformed("Missing failed job steps"))?;
        let failing: Vec<&Value> = failed_steps
            .iter()
            .filter(|s| s.get("conclusion").and_then(Value::as_str) == Some("failure"))
            .collect();
        if failing.len() != 1 {
            return Ok(Vec::new());
        }
        let failed_step = failing[0];
        let step_name = failed_step
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !test_step_regex().is_match(step_name) {
            return Ok(Vec::new());
        }
        let step_num = failed_step
            .get("number")
            .and_then(Value::as_u64)
            .ok_or_else(|| AdapterError::malformed("Missing step number"))?;

        let passed_steps = passed
            .get("steps")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::malformed("Missing passed job steps"))?;
        let matching: Vec<&Value> = passed_steps
            .iter()
            .filter(|s| {
                s.get("number").and_then(Value::as_u64) == Some(step_num)
                    && s.get("name").and_then(Value::as_str) == Some(step_name)
                    && s.get("conclusion").and_then(Value::as_str) == Some("success")
            })
            .collect();
        if matching.len() != 1 {
            return Ok(Vec::new());
        }
        let passed_step = matching[0];

        let f_start = parse_rfc3339_utc(
            failed_step
                .get("started_at")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::malformed("Missing failed step started_at"))?,
        )?;
        let f_end = parse_rfc3339_utc(
            failed_step
                .get("completed_at")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::malformed("Missing failed step completed_at"))?,
        )?;
        let failed_log = self
            .log_tail(&format!(
                "repos/{repository}/actions/jobs/{failed_id}/steps/{step_num}/logs"
            ))
            .await?;
        let failed_tests =
            extract_step_test_names(&failed_log, f_start, f_end, TestOutcome::Failed);
        if failed_tests.is_empty() {
            return Ok(Vec::new());
        }

        let p_start = parse_rfc3339_utc(
            passed_step
                .get("started_at")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::malformed("Missing passed step started_at"))?,
        )?;
        let p_end = parse_rfc3339_utc(
            passed_step
                .get("completed_at")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::malformed("Missing passed step completed_at"))?,
        )?;
        let passed_log = self
            .log_tail(&format!(
                "repos/{repository}/actions/jobs/{passed_id}/steps/{step_num}/logs"
            ))
            .await?;
        let passed_tests = extract_step_test_names(&passed_log, p_start, p_end, TestOutcome::Ok);

        let matches = failed_tests
            .intersection(&passed_tests)
            .map(|test| FlakyTestMatch {
                test: test.clone(),
                workflow_run_id: workflow,
                failed_job_url: format!("{prefix}{failed_id}"),
                passed_job_url: format!("{prefix}{passed_id}"),
                attempt,
            })
            .collect();
        Ok(matches)
    }

    async fn inspect_pr_for_landing(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<LandingPrInfo> {
        let (owner, name) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::malformed(format!("Invalid repository: {repository}")))?;
        let parsed = self
            .run_gh_json(
                vec![
                    "api".into(),
                    "graphql".into(),
                    "-f".into(),
                    format!("query={LANDING_PR_GRAPHQL}"),
                    "-f".into(),
                    format!("owner={owner}"),
                    "-f".into(),
                    format!("name={name}"),
                    "-F".into(),
                    format!("number={number}"),
                ],
                Duration::from_secs(30),
                None,
            )
            .await?;
        parse_landing_pr_graphql(&parsed, number)
    }

    async fn merge_pr(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
        method: PrMergeMethod,
        commit_body: Option<&str>,
    ) -> AdapterResult<()> {
        if expected_head_sha.len() != 40
            || !expected_head_sha
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(AdapterError::malformed(
                "Invalid expected_head_sha for PR merge",
            ));
        }
        let mut args = vec![
            "pr".into(),
            "merge".into(),
            number.to_string(),
            "--repo".into(),
            repository.to_owned(),
            method.as_gh_flag().into(),
            "--delete-branch".into(),
            "--match-head-commit".into(),
            expected_head_sha.to_owned(),
        ];
        if method != PrMergeMethod::Rebase {
            if let Some(body) = commit_body.map(str::trim).filter(|b| !b.is_empty()) {
                args.push("--body".into());
                args.push(body.to_owned());
            }
        }
        self.run_gh_lines(args, Duration::from_secs(60)).await?;
        Ok(())
    }

    async fn open_pr_for_head_branch(
        &self,
        repository: &str,
        branch: &str,
    ) -> AdapterResult<Option<u64>> {
        let raw = self
            .run_gh_json(
                vec![
                    "pr".into(),
                    "list".into(),
                    "--repo".into(),
                    repository.into(),
                    "--state".into(),
                    "open".into(),
                    "--head".into(),
                    branch.into(),
                    "--json".into(),
                    "isCrossRepository,headRefName,number".into(),
                ],
                self.default_timeout,
                None,
            )
            .await?;
        let arr = raw
            .as_array()
            .ok_or_else(|| AdapterError::malformed("gh pr list returned non-array"))?;
        Ok(arr
            .iter()
            .find(|pr| {
                pr.get("isCrossRepository").and_then(Value::as_bool) == Some(false)
                    && pr.get("headRefName").and_then(Value::as_str) == Some(branch)
            })
            .and_then(|pr| pr.get("number").and_then(Value::as_u64)))
    }

    async fn update_pr_base(&self, repository: &str, number: u64, base: &str) -> AdapterResult<()> {
        self.run_gh_lines(
            vec![
                "pr".into(),
                "edit".into(),
                number.to_string(),
                "--repo".into(),
                repository.to_owned(),
                "--base".into(),
                base.to_owned(),
            ],
            Duration::from_secs(60),
        )
        .await?;
        Ok(())
    }

    async fn mark_pr_ready(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> AdapterResult<()> {
        validate_expected_head_sha(expected_head_sha, "mark PR ready")?;
        let (owner, name) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::malformed(format!("Invalid repository: {repository}")))?;
        let state = self
            .run_gh_json(
                vec![
                    "api".into(),
                    "graphql".into(),
                    "-f".into(),
                    format!("query={PR_READY_STATE_GRAPHQL}"),
                    "-f".into(),
                    format!("owner={owner}"),
                    "-f".into(),
                    format!("name={name}"),
                    "-F".into(),
                    format!("number={number}"),
                ],
                Duration::from_secs(30),
                None,
            )
            .await?;
        let (pr_id, is_draft) = parse_pr_ready_state(&state, expected_head_sha)?;
        if !is_draft {
            return Ok(());
        }
        let mutated = self
            .run_gh_json(
                vec![
                    "api".into(),
                    "graphql".into(),
                    "-f".into(),
                    format!("query={MARK_PR_READY_GRAPHQL}"),
                    "-f".into(),
                    format!("id={pr_id}"),
                ],
                Duration::from_secs(30),
                None,
            )
            .await?;
        verify_mark_pr_ready_response(&mutated)
    }

    async fn inspect_pr_for_branch_update(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        let (owner, name) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::malformed(format!("Invalid repository: {repository}")))?;
        let parsed = self
            .run_gh_json(
                vec![
                    "api".into(),
                    "graphql".into(),
                    "-f".into(),
                    format!("query={BRANCH_UPDATE_PR_GRAPHQL}"),
                    "-f".into(),
                    format!("owner={owner}"),
                    "-f".into(),
                    format!("name={name}"),
                    "-F".into(),
                    format!("number={number}"),
                ],
                Duration::from_secs(30),
                None,
            )
            .await?;
        let mut info = parse_branch_update_pr_graphql(&parsed, number)?;
        if let Some(base_oid) = info.base_ref_oid.as_deref() {
            if validate_expected_head_sha(&info.head_ref_oid, "compare PR head").is_ok() {
                let compare_path = format!(
                    "repos/{repository}/compare/{base_oid}...{}",
                    info.head_ref_oid
                );
                if let Ok(cmp) = self
                    .run_gh_json(
                        vec!["api".into(), compare_path],
                        Duration::from_secs(30),
                        None,
                    )
                    .await
                {
                    info.behind_by = parse_compare_behind_by(&cmp);
                }
            }
        }
        Ok(info)
    }

    async fn update_pr_branch(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> AdapterResult<PrBranchUpdateAccepted> {
        validate_expected_head_sha(expected_head_sha, "update PR branch")?;
        let path = format!("repos/{repository}/pulls/{number}/update-branch");
        let resp = self
            .run_gh_json(
                vec![
                    "api".into(),
                    "--method".into(),
                    "PUT".into(),
                    path,
                    "-f".into(),
                    format!("expected_head_sha={expected_head_sha}"),
                ],
                Duration::from_secs(60),
                None,
            )
            .await?;
        let message = resp
            .get("message")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        Ok(PrBranchUpdateAccepted {
            accepted: true,
            message,
        })
    }

    async fn draft_body(
        &self,
        repo: &str,
        number: u64,
        branch: &str,
        base: &str,
        head: &str,
    ) -> AdapterResult<String> {
        let path = format!("repos/{repo}/pulls/{number}");
        let pr = self
            .run_gh_json(vec!["api".into(), path], self.default_timeout, None)
            .await?;
        crate::github::checked_draft_body(&pr, repo, number, branch, base, head)
    }

    async fn update_pr_body(&self, repository: &str, number: u64, body: &str) -> AdapterResult<()> {
        self.run_gh_lines(
            vec![
                "pr".into(),
                "edit".into(),
                number.to_string(),
                "--repo".into(),
                repository.to_owned(),
                "--body".into(),
                body.to_owned(),
            ],
            Duration::from_secs(60),
        )
        .await?;
        Ok(())
    }

    async fn comment_pr(&self, repository: &str, number: u64, body: &str) -> AdapterResult<()> {
        self.run_gh_lines(
            vec![
                "pr".into(),
                "comment".into(),
                number.to_string(),
                "--repo".into(),
                repository.to_owned(),
                "--body".into(),
                body.to_owned(),
            ],
            Duration::from_secs(30),
        )
        .await?;
        Ok(())
    }

    async fn commit_checks(
        &self,
        repository: &str,
        head: &str,
    ) -> AdapterResult<CommitChecksReport> {
        let check_runs_lines = self
            .run_gh_lines(
                vec![
                    "api".into(),
                    "--paginate".into(),
                    format!("repos/{repository}/commits/{head}/check-runs?per_page=100"),
                    "--jq".into(),
                    ".check_runs[] | @json".into(),
                ],
                Duration::from_secs(30),
            )
            .await?;
        let mut runs = Vec::new();
        for line in check_runs_lines.lines() {
            if !line.trim().is_empty() {
                let row: Value = serde_json::from_str(line).map_err(|err| {
                    AdapterError::malformed(format!("invalid check run JSON line: {err}"))
                })?;
                runs.push(row);
            }
        }
        let check_runs = serde_json::json!({ "check_runs": runs });
        let combined_status = self
            .run_gh_json(
                vec![
                    "api".into(),
                    format!("repos/{repository}/commits/{head}/status"),
                ],
                self.default_timeout,
                None,
            )
            .await?;
        Ok(parse_commit_checks(&check_runs, Some(&combined_status)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::CommandOutput;
    use serde_json::json;

    #[test]
    fn lifecycle_preserves_pr_identity_and_error_order() {
        let validate = |number: u64, url: &str, base: &str| {
            let pull = json!({
                "number": number, "html_url": url, "base": {"repo": {"full_name": base}},
                "state": "open", "created_at": "2026-01-01T00:00:00Z"
            });
            validate_pr_lifecycle("Acme/App", 42, &pull, OffsetDateTime::UNIX_EPOCH)
        };
        let url = "https://github.com/ACME/App/pull/42/";
        let receipt = validate(42, url, "acme/APP").unwrap();
        assert_eq!(receipt.repository, "acme/app");
        assert_eq!(receipt.number, 42);
        assert_eq!(receipt.url, "https://github.com/ACME/App/pull/42");

        let wrong = "GitHub returned another pull request";
        let overflow = "https://github.com/acme/app/pull/18446744073709551616";
        for (number, html, base, expected) in [
            (43, overflow, "acme/app", wrong),
            (42, overflow, "other/app", "Invalid pull request number"),
            (42, "bad", "other/app", "Expected a GitHub pull request URL"),
            (42, "https://github.com/acme/app/pull/43", "acme/app", wrong),
            (
                42,
                "https://github.com/other/app/pull/42",
                "acme/app",
                wrong,
            ),
            (42, url, "other/app", wrong),
        ] {
            match validate(number, html, base) {
                Err(AdapterError::Malformed { message }) => assert_eq!(message, expected, "{html}"),
                other => panic!("expected malformed for {html}, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn cli_validates_pr_urls_without_rewriting_them() {
        const URL: &str = "https://github.com/Acme/App/pull/42/";
        struct Gh(&'static str);
        #[async_trait]
        impl CommandRunner for Gh {
            async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
                let stdout = match spec.args[1].as_str() {
                    "create" => format!("  {}\n", self.0),
                    "view" => {
                        assert_eq!(spec.args[2], URL);
                        json!({
                            "url": "https://github.com/ACME/app/pull/42",
                            "state": "OPEN", "headRefOid": "abc"
                        })
                        .to_string()
                    }
                    other => panic!("unexpected gh subcommand {other}"),
                };
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: stdout.into_bytes(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
                panic!("unexpected tail request")
            }
        }

        let client = GhCliClient::new(Arc::new(Gh(URL)));
        let request = CreateDraftPrRequest {
            repository: "acme/app".into(),
            base_branch: "main".into(),
            head_branch: "topic".into(),
            title: "Draft".into(),
            body_file: "body.md".into(),
            cwd: None,
        };
        let url = client.create_draft_pr(&request).await.unwrap();
        assert_eq!(url, URL);
        let view = client.view_pr(&url).await.unwrap();
        assert_eq!(view.url, "https://github.com/ACME/app/pull/42");
        let invalid = "https://github.com/acme/app/pull/042";
        let bad_reply = GhCliClient::new(Arc::new(Gh(invalid)));
        for error in [
            client.view_pr(invalid).await.unwrap_err(),
            bad_reply.create_draft_pr(&request).await.unwrap_err(),
        ] {
            assert!(matches!(
                error,
                AdapterError::Malformed { message } if message == "Expected a GitHub pull request URL"
            ));
        }
    }

    #[test]
    fn parse_branch_update_pr_graphql_requires_complete_unambiguous_head_commit_lineage() {
        let head = "2".repeat(40);
        let prev = "1".repeat(40);
        let base = "0".repeat(40);
        let other = "3".repeat(40);

        let payload_with = |head_commit: Value| {
            json!({
                "data": {
                    "repository": {
                        "defaultBranchRef": { "name": "main" },
                        "pullRequest": {
                            "url": "https://github.com/acme/demo/pull/42",
                            "number": 42,
                            "state": "OPEN",
                            "isDraft": true,
                            "isCrossRepository": false,
                            "headRefName": "order-up/feat",
                            "headRefOid": head,
                            "baseRefName": "main",
                            "baseRefOid": base,
                            "mergeable": "MERGEABLE",
                            "mergeStateStatus": "CLEAN",
                            "autoMergeRequest": null,
                            "mergeQueueEntry": null,
                            "headCommit": head_commit,
                            "allCommits": {
                                "totalCount": 1,
                                "nodes": [{ "commit": { "signature": { "isValid": true } } }]
                            }
                        }
                    }
                }
            })
        };

        // Valid complete two-parent merge commit matching headRefOid.
        let valid = parse_branch_update_pr_graphql(
            &payload_with(json!({
                "nodes": [{
                    "commit": {
                        "oid": head,
                        "parents": {
                            "totalCount": 2,
                            "pageInfo": { "hasNextPage": false },
                            "nodes": [{ "oid": prev }, { "oid": base }]
                        }
                    }
                }]
            })),
            42,
        )
        .unwrap();
        assert_eq!(
            valid.head_commit,
            Some(HeadCommitLineage {
                oid: head.clone(),
                parents: vec![prev.clone(), base.clone()],
                total_parent_count: 2,
                parents_has_next_page: false,
            })
        );

        let invalid_cases = [
            (
                "missing commit.oid",
                json!({
                    "nodes": [{
                        "commit": {
                            "parents": {
                                "totalCount": 2,
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [{ "oid": prev }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "mismatched commit.oid",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": other,
                            "parents": {
                                "totalCount": 2,
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [{ "oid": prev }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "missing totalCount",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [{ "oid": prev }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "missing pageInfo.hasNextPage",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "totalCount": 2,
                                "nodes": [{ "oid": prev }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "truncated hasNextPage=true",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "totalCount": 2,
                                "pageInfo": { "hasNextPage": true },
                                "nodes": [{ "oid": prev }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "truncated totalCount > nodes.len()",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "totalCount": 3,
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [{ "oid": prev }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "inconsistent totalCount < nodes.len()",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "totalCount": 1,
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [{ "oid": prev }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "malformed parent entry must not be filtered into a valid pair",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "totalCount": 3,
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [
                                    { "oid": prev },
                                    { "oid": "not-a-valid-sha" },
                                    { "oid": base }
                                ]
                            }
                        }
                    }]
                }),
            ),
            (
                "null parent entry must not be filtered out",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "totalCount": 3,
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [{ "oid": prev }, null, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "whitespace-padded parent oid rejected",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "totalCount": 2,
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [{ "oid": format!(" {prev} ") }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "uppercase parent oid rejected",
                json!({
                    "nodes": [{
                        "commit": {
                            "oid": head,
                            "parents": {
                                "totalCount": 2,
                                "pageInfo": { "hasNextPage": false },
                                "nodes": [{ "oid": "A".repeat(40) }, { "oid": base }]
                            }
                        }
                    }]
                }),
            ),
            (
                "ambiguous multiple headCommit nodes",
                json!({
                    "nodes": [
                        {
                            "commit": {
                                "oid": head,
                                "parents": {
                                    "totalCount": 2,
                                    "pageInfo": { "hasNextPage": false },
                                    "nodes": [{ "oid": prev }, { "oid": base }]
                                }
                            }
                        },
                        {
                            "commit": {
                                "oid": other,
                                "parents": {
                                    "totalCount": 1,
                                    "pageInfo": { "hasNextPage": false },
                                    "nodes": [{ "oid": prev }]
                                }
                            }
                        }
                    ]
                }),
            ),
            ("empty headCommit nodes", json!({ "nodes": [] })),
            ("null headCommit", Value::Null),
        ];

        for (label, head_commit) in invalid_cases {
            let parsed = parse_branch_update_pr_graphql(&payload_with(head_commit), 42).unwrap();
            assert_eq!(
                parsed.head_commit, None,
                "expected None head_commit for case: {label}"
            );
        }
    }
}
