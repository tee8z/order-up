use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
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
    url number state headRefOid commits(last:1) { nodes { commit { oid statusCheckRollup {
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
            oid
            statusCheckRollup {
              state
              contexts(first:100) {
                pageInfo { hasNextPage endCursor }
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

pub(crate) const LANDING_PR_CONTEXTS_PAGE_GRAPHQL: &str = r#"query($owner:String!, $name:String!, $number:Int!, $endCursor:String!) {
  repository(owner:$owner, name:$name) {
    pullRequest(number:$number) {
      url number headRefOid
      commits(last:1) {
        nodes {
          commit {
            oid
            statusCheckRollup {
              state
              contexts(first:100, after:$endCursor) {
                pageInfo { hasNextPage endCursor }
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
    /// True when one or more submitted owner reviews carried an unrecognized or
    /// non-canonical `state` (anything other than exact verbatim `APPROVED`,
    /// `CHANGES_REQUESTED`, `COMMENTED`, or `DISMISSED`). Preserved so callers
    /// never treat malformed owner review evidence as a clean empty list.
    pub invalid_review_states: bool,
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
    /// True when GraphQL check evidence is missing, truncated (`hasNextPage`),
    /// mismatched against `head_ref_oid`, or reports a non-success rollup state
    /// without complete failing/pending context nodes.
    #[serde(default)]
    pub incomplete: bool,
    /// True when `commit.oid` matched `head_ref_oid` and GitHub explicitly
    /// returned `"statusCheckRollup": null` (no checks or commit statuses
    /// configured/reported on that commit).
    #[serde(default)]
    pub rollup_absent: bool,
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
    /// True when the GraphQL `reviewDecision` field was omitted, empty, wrong-type,
    /// unrecognized, or accompanied by partial GraphQL `errors`, so callers can
    /// distinguish an explicit error-free JSON `null` from unavailable/malformed evidence.
    #[serde(default)]
    pub review_decision_invalid: bool,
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
    /// True when the commit check-runs or combined-status payload was truncated,
    /// malformed, or internally contradictory (for example `total_count` larger
    /// than returned items, or aggregate status `failure`/`error` without any
    /// failing status entry).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub incomplete_or_contradictory: bool,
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
    order_up_core::parse_strict_rfc3339_utc(raw)
        .ok_or_else(|| AdapterError::malformed("Invalid GitHub RFC3339 timestamp"))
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

/// Exact verbatim GitHub submitted pull-request review states accepted before
/// reducing owner feedback.
pub fn is_valid_submitted_owner_review_state(state: &str) -> bool {
    matches!(
        state,
        "APPROVED" | "CHANGES_REQUESTED" | "COMMENTED" | "DISMISSED"
    )
}

/// Strictly filter and validate raw GitHub pull-request review objects after
/// duplicate-key-rejecting JSON decoding, shared by both CLI and HTTP adapters.
///
/// Legitimate unsubmitted draft reviews (`state == "PENDING"` with missing/null
/// `submitted_at`) are skipped; every other exact-head owner review MUST carry
/// a valid RFC3339 `submitted_at` timestamp or fail closed with `Malformed`.
pub(crate) fn parse_owner_review_rows(
    rows: Vec<Value>,
    head: &str,
    owner: &str,
) -> AdapterResult<(Vec<RawOwnerReview>, usize)> {
    let mut raw_reviews = Vec::new();
    let mut seen_by_id: BTreeMap<u64, (String, String, OffsetDateTime, String)> = BTreeMap::new();
    let mut ignored = 0usize;
    for row in rows {
        let Some(obj) = row.as_object() else {
            return Err(AdapterError::malformed("invalid owner review record"));
        };
        // Strictly validate reviewer identity BEFORE non-owner filtering so a
        // malformed exact-head review with missing/null/non-string, padded, or
        // control-character-containing `user.login` cannot be silently discarded
        // as a non-owner review. Valid GitHub logins (including `[bot]`) consist
        // solely of printable non-whitespace ASCII characters.
        let login = obj
            .get("user")
            .and_then(Value::as_object)
            .and_then(|u| u.get("login"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic()))
            .ok_or_else(|| AdapterError::malformed("invalid owner review user login"))?;
        if !login.eq_ignore_ascii_case(owner) {
            ignored += 1;
            continue;
        }
        let state = obj
            .get("state")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("invalid owner review state"))?
            .to_owned();
        let is_pending_draft =
            state == "PENDING" && matches!(obj.get("submitted_at"), None | Some(Value::Null));
        let commit_id = match obj.get("commit_id") {
            Some(Value::String(s)) if s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit()) => {
                Some(s.as_str())
            }
            None | Some(Value::Null) if is_pending_draft => None,
            _ => {
                return Err(AdapterError::malformed("invalid owner review commit_id"));
            }
        };
        if is_pending_draft {
            continue;
        }
        let Some(commit_id) = commit_id else {
            return Err(AdapterError::malformed("invalid owner review commit_id"));
        };
        let submitted_at = obj
            .get("submitted_at")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::malformed("invalid owner review submitted_at"))?;
        let submitted_ts = parse_rfc3339_utc(submitted_at)
            .map_err(|_| AdapterError::malformed("invalid owner review submitted_at"))?;
        let id = obj
            .get("id")
            .and_then(Value::as_u64)
            .filter(|&id| id > 0)
            .ok_or_else(|| AdapterError::malformed("invalid owner review id"))?;
        let body = match obj.get("body") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(_) => {
                return Err(AdapterError::malformed("invalid owner review body"));
            }
        };
        let commit_id_lower = commit_id.to_ascii_lowercase();
        let normalized_body = body.as_deref().unwrap_or("").to_owned();
        // Check duplicate submitted owner review IDs across ALL commits and pages
        // BEFORE filtering by `head` so a conflicting duplicate ID (e.g. an owner
        // `CHANGES_REQUESTED` on another commit and an `APPROVED` with the same ID
        // on the tracked head) can never pass as clean evidence.
        if let Some((prev_commit, prev_state, prev_ts, prev_body)) = seen_by_id.get(&id) {
            if prev_commit != &commit_id_lower
                || prev_state != &state
                || *prev_ts != submitted_ts
                || prev_body != &normalized_body
            {
                return Err(AdapterError::malformed(
                    "conflicting duplicate owner review id",
                ));
            }
            continue;
        }
        seen_by_id.insert(
            id,
            (
                commit_id_lower,
                state.clone(),
                submitted_ts,
                normalized_body,
            ),
        );
        if !commit_id.eq_ignore_ascii_case(head) {
            continue;
        }
        raw_reviews.push(RawOwnerReview {
            id,
            body,
            submitted_at: submitted_at.to_owned(),
            state,
        });
    }
    Ok((raw_reviews, ignored))
}

/// Reduce raw owner reviews + inline comments, letting a later `APPROVED`
/// review on the same commit supersede older `CHANGES_REQUESTED`/`COMMENTED`.
/// Any unrecognized or non-canonical review state (such as `"changes_requested"`
/// or `" approved "`), invalid review ID (`0`), unparseable RFC3339 `submitted_at`
/// timestamp, or conflicting duplicate review ID across rows/pages sets
/// `invalid_review_states = true` instead of collapsing to an apparently clean
/// empty review list or mis-ordering approvals lexically.
pub fn reduce_owner_reviews(
    reviews: Vec<RawOwnerReview>,
    comments: Vec<RawInlineComment>,
    ignored_non_owner: usize,
) -> OwnerReviewSummary {
    let mut deduped: Vec<(RawOwnerReview, OffsetDateTime)> = Vec::with_capacity(reviews.len());
    let mut seen_by_id: BTreeMap<u64, (String, OffsetDateTime, String)> = BTreeMap::new();
    for review in reviews {
        if review.id == 0 || !is_valid_submitted_owner_review_state(&review.state) {
            return OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: None,
                ignored_non_owner,
                invalid_review_states: true,
            };
        }
        let Ok(ts) = parse_rfc3339_utc(&review.submitted_at) else {
            return OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: None,
                ignored_non_owner,
                invalid_review_states: true,
            };
        };
        let normalized_body = review.body.as_deref().unwrap_or("");
        if let Some((prev_state, prev_ts, prev_body)) = seen_by_id.get(&review.id) {
            if prev_state != &review.state || *prev_ts != ts || prev_body != normalized_body {
                return OwnerReviewSummary {
                    reviews: Vec::new(),
                    approved_at: None,
                    ignored_non_owner,
                    invalid_review_states: true,
                };
            }
            continue;
        }
        seen_by_id.insert(
            review.id,
            (review.state.clone(), ts, normalized_body.to_owned()),
        );
        deduped.push((review, ts));
    }
    let approved: Option<(OffsetDateTime, u64, String)> = deduped
        .iter()
        .filter(|(r, _)| r.state == "APPROVED")
        .max_by_key(|(r, ts)| (*ts, r.id))
        .map(|(r, ts)| (*ts, r.id, r.submitted_at.clone()));
    let approved_at = approved.as_ref().map(|(_, _, raw)| raw.clone());

    let mut indexed: BTreeMap<u64, (OwnerReview, BTreeMap<u64, OwnerInlineComment>)> =
        BTreeMap::new();
    for (review, ts) in deduped {
        if !matches!(review.state.as_str(), "COMMENTED" | "CHANGES_REQUESTED") {
            continue;
        }
        if let Some((approved_ts, approved_id, _)) = &approved {
            if (ts, review.id) <= (*approved_ts, *approved_id) {
                continue;
            }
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
            // Always preserve unsuperseded `CHANGES_REQUESTED` reviews regardless of
            // display body or inline comment content so an empty-body blocking review
            // can never collapse to an apparently clean feedback list.
            if review.state == "CHANGES_REQUESTED"
                || !review.body.trim().is_empty()
                || !review.comments.is_empty()
            {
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
        invalid_review_states: false,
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
    let mut seen_run_ids: BTreeMap<u64, &Value> = BTreeMap::new();
    let mut report = CommitChecksReport::default();
    if let Some(runs) = check_runs_payload
        .get("check_runs")
        .and_then(Value::as_array)
    {
        for run in runs {
            let valid_id = run.get("id").and_then(Value::as_u64).filter(|&id| id > 0);
            if let Some(run_id) = valid_id {
                if let Some(&prev) = seen_run_ids.get(&run_id) {
                    if prev != run {
                        report.incomplete_or_contradictory = true;
                    }
                    // Duplicate check-run ID must never overwrite an earlier entry.
                    continue;
                }
                seen_run_ids.insert(run_id, run);
            } else {
                report.incomplete_or_contradictory = true;
            }
            let Some(name) = run
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            else {
                report.incomplete_or_contradictory = true;
                continue;
            };
            let id = valid_id.unwrap_or(0);
            let key = (
                name.to_owned(),
                run.pointer("/app/id").and_then(Value::as_u64),
            );
            match latest_runs.get(&key) {
                Some((prev_id, _)) if *prev_id > id || (id > 0 && *prev_id == id) => {}
                _ => {
                    latest_runs.insert(key, (id, run));
                }
            }
        }
        if let Some(tc_val) = check_runs_payload.get("total_count") {
            match tc_val.as_u64() {
                Some(tc) if tc == seen_run_ids.len() as u64 => {}
                _ => report.incomplete_or_contradictory = true,
            }
        }
    } else {
        report.incomplete_or_contradictory = true;
    }

    for ((name, app_id), (_, run)) in latest_runs {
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

    // Track commit statuses independently of CheckRun names so a failing commit
    // status is never shadowed by a passing CheckRun with the same name.
    if let Some(combined) = combined_status_payload {
        let mut seen_status_contexts: BTreeMap<String, String> = BTreeMap::new();
        let mut any_status_failed = false;
        let mut any_status_pending = false;
        if let Some(statuses) = combined.get("statuses").and_then(Value::as_array) {
            if let Some(tc_val) = combined.get("total_count") {
                match tc_val.as_u64() {
                    Some(tc) if tc <= statuses.len() as u64 => {}
                    _ => report.incomplete_or_contradictory = true,
                }
            }
            for st in statuses {
                let Some(context) = st
                    .get("context")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                else {
                    report.incomplete_or_contradictory = true;
                    continue;
                };
                let state = match st.get("state").and_then(Value::as_str) {
                    Some(raw) => raw.to_ascii_lowercase(),
                    None => {
                        report.incomplete_or_contradictory = true;
                        "unknown".to_owned()
                    }
                };
                if let Some(prev_state) = seen_status_contexts.get(context) {
                    if prev_state != &state {
                        report.incomplete_or_contradictory = true;
                    } else {
                        continue;
                    }
                } else {
                    seen_status_contexts.insert(context.to_owned(), state.clone());
                }
                match state.as_str() {
                    "success" => report.passed.push(context.to_owned()),
                    "pending" => {
                        any_status_pending = true;
                        report.pending.push(context.to_owned());
                    }
                    "failure" | "error" => {
                        any_status_failed = true;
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
                            conclusion: state,
                            details_url,
                            summary,
                        });
                    }
                    other => {
                        any_status_failed = true;
                        report.incomplete_or_contradictory = true;
                        report.failed.push(FailedCheckDetail {
                            name: context.to_owned(),
                            conclusion: other.to_owned(),
                            details_url: None,
                            summary: None,
                        });
                    }
                }
            }
        } else {
            report.incomplete_or_contradictory = true;
        }
        if let Some(raw_agg) = combined.get("state") {
            match raw_agg.as_str().map(str::to_ascii_lowercase).as_deref() {
                Some("failure" | "error") => {
                    let agg = raw_agg.as_str().unwrap_or("failure").to_ascii_lowercase();
                    if !any_status_failed {
                        report.incomplete_or_contradictory = true;
                        report.failed.push(FailedCheckDetail {
                            name: "combined commit status".to_owned(),
                            conclusion: agg,
                            details_url: None,
                            summary: None,
                        });
                    }
                }
                Some("success") => {
                    if any_status_failed || any_status_pending {
                        report.incomplete_or_contradictory = true;
                    }
                }
                Some("pending") => {
                    if any_status_failed {
                        report.incomplete_or_contradictory = true;
                    }
                }
                _ => {
                    report.incomplete_or_contradictory = true;
                }
            }
        }
    }

    report
}

pub(crate) fn is_commit_sha_40_hex(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Returns `true` only when `check_run_pages` is non-empty and every page has a
/// valid empty `"check_runs": []` array (so no check-run carried a `head_sha`
/// binding it to a commit).
pub(crate) fn check_run_pages_all_empty(check_run_pages: &[Value]) -> bool {
    !check_run_pages.is_empty()
        && check_run_pages.iter().all(|page| {
            page.get("check_runs")
                .and_then(Value::as_array)
                .is_some_and(Vec::is_empty)
        })
}

/// Extracts the single consistent 40-hex commit `sha` shared across all
/// combined-status pages, returning `None` if any page is missing a valid
/// 40-hex `sha` or pages disagree.
pub(crate) fn single_resolved_status_sha(status_pages: &[Value]) -> Option<String> {
    if status_pages.is_empty() {
        return None;
    }
    let mut resolved: Option<String> = None;
    for page in status_pages {
        let sha = page
            .get("sha")
            .and_then(Value::as_str)
            .filter(|s| is_commit_sha_40_hex(s))?
            .to_ascii_lowercase();
        if let Some(prev) = &resolved {
            if prev != &sha {
                return None;
            }
        } else {
            resolved = Some(sha);
        }
    }
    resolved
}

/// Merge paginated `/commits/{head}/check-runs` and `/commits/{head}/status`
/// responses onto a single resolved commit SHA, flagging any missing,
/// truncated, or contradictory `total_count`, aggregate `state`, or cross-page
/// / cross-endpoint commit SHA drift (`status.sha` vs `check_run.head_sha`) on
/// [`CommitChecksReport::incomplete_or_contradictory`].
pub(crate) fn assemble_commit_checks_from_pages(
    requested_head: &str,
    check_run_pages: Vec<Value>,
    status_pages: Vec<Value>,
    hit_page_cap: bool,
) -> CommitChecksReport {
    let mut incomplete = hit_page_cap;

    // 1. Validate and merge check-run pages (preserving `total_count`, checking
    // positive unique REST check-run `id` integrity across pages, and checking `head_sha`).
    let mut expected_runs_total: Option<u64> = None;
    let mut all_runs: Vec<Value> = Vec::new();
    let mut seen_run_ids: BTreeMap<u64, Value> = BTreeMap::new();
    let mut deduped_runs: Vec<Value> = Vec::new();
    if check_run_pages.is_empty() {
        incomplete = true;
    }
    for page in check_run_pages {
        let Some(obj) = page.as_object() else {
            incomplete = true;
            continue;
        };
        match obj.get("total_count").and_then(Value::as_u64) {
            Some(tc) => {
                if let Some(prev) = expected_runs_total {
                    if prev != tc {
                        incomplete = true;
                    }
                } else {
                    expected_runs_total = Some(tc);
                }
            }
            None => incomplete = true,
        }
        match obj.get("check_runs").and_then(Value::as_array) {
            Some(runs) => {
                for run in runs {
                    all_runs.push(run.clone());
                    let Some(run_id) = run.get("id").and_then(Value::as_u64).filter(|&id| id > 0)
                    else {
                        incomplete = true;
                        deduped_runs.push(run.clone());
                        continue;
                    };
                    if let Some(prev) = seen_run_ids.get(&run_id) {
                        if prev != run {
                            incomplete = true;
                        }
                    } else {
                        seen_run_ids.insert(run_id, run.clone());
                        deduped_runs.push(run.clone());
                    }
                }
            }
            None => incomplete = true,
        }
    }
    if expected_runs_total.is_some_and(|tc| (seen_run_ids.len() as u64) != tc) {
        incomplete = true;
    }

    // 2. Validate and merge combined-status pages (`sha`, `state`, `total_count`, `statuses`).
    let mut resolved_sha: Option<String> = None;
    let mut aggregate_state: Option<String> = None;
    let mut expected_status_total: Option<u64> = None;
    let mut all_statuses: Vec<Value> = Vec::new();
    if status_pages.is_empty() {
        incomplete = true;
    }
    for page in status_pages {
        let Some(obj) = page.as_object() else {
            incomplete = true;
            continue;
        };
        match obj
            .get("sha")
            .and_then(Value::as_str)
            .filter(|s| is_commit_sha_40_hex(s))
        {
            Some(sha) => {
                let sha_lower = sha.to_ascii_lowercase();
                if let Some(prev) = &resolved_sha {
                    if prev != &sha_lower {
                        incomplete = true;
                    }
                } else {
                    resolved_sha = Some(sha_lower);
                }
            }
            None => incomplete = true,
        }
        match obj
            .get("state")
            .and_then(Value::as_str)
            .map(str::to_ascii_lowercase)
            .filter(|s| matches!(s.as_str(), "success" | "pending" | "failure" | "error"))
        {
            Some(st) => {
                if let Some(prev) = &aggregate_state {
                    if prev != &st {
                        incomplete = true;
                    }
                } else {
                    aggregate_state = Some(st);
                }
            }
            None => incomplete = true,
        }
        match obj.get("total_count").and_then(Value::as_u64) {
            Some(tc) => {
                if let Some(prev) = expected_status_total {
                    if prev != tc {
                        incomplete = true;
                    }
                } else {
                    expected_status_total = Some(tc);
                }
            }
            None => incomplete = true,
        }
        match obj.get("statuses").and_then(Value::as_array) {
            Some(statuses) => all_statuses.extend(statuses.iter().cloned()),
            None => incomplete = true,
        }
    }
    if expected_status_total.is_some_and(|tc| (all_statuses.len() as u64) != tc) {
        incomplete = true;
    }

    // 3. Enforce single-commit consistency across requested SHA (when explicit),
    // status `sha`, and every check-run `head_sha` across all pages.
    if is_commit_sha_40_hex(requested_head)
        && !resolved_sha
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case(requested_head))
    {
        incomplete = true;
    }
    let mut check_runs_sha: Option<String> = None;
    for run in &all_runs {
        match run
            .get("head_sha")
            .and_then(Value::as_str)
            .filter(|s| is_commit_sha_40_hex(s))
        {
            Some(sha) => {
                let sha_lower = sha.to_ascii_lowercase();
                if let Some(prev) = &check_runs_sha {
                    if prev != &sha_lower {
                        incomplete = true;
                    }
                } else {
                    check_runs_sha = Some(sha_lower.clone());
                }
                if resolved_sha
                    .as_deref()
                    .is_some_and(|st_sha| st_sha != sha_lower)
                {
                    incomplete = true;
                }
            }
            None => incomplete = true,
        }
    }

    let merged_runs = serde_json::json!({
        "total_count": expected_runs_total.unwrap_or(seen_run_ids.len() as u64),
        "check_runs": deduped_runs,
    });
    let mut merged_status_obj = serde_json::Map::new();
    if let Some(st) = aggregate_state {
        merged_status_obj.insert("state".to_owned(), Value::String(st));
    }
    if let Some(tc) = expected_status_total {
        merged_status_obj.insert("total_count".to_owned(), Value::from(tc));
    }
    merged_status_obj.insert("statuses".to_owned(), Value::Array(all_statuses));
    let merged_status = Value::Object(merged_status_obj);

    let mut report = parse_commit_checks(&merged_runs, Some(&merged_status));
    if incomplete {
        report.incomplete_or_contradictory = true;
    }
    report
}

/// Strictly parse one node from `REQUIRED_CHECKS_GRAPHQL`'s `contexts.nodes`.
///
/// Empty `{}` union members (non-`CheckRun` contexts such as `StatusContext`)
/// and non-required or non-GitHub-Actions checks return `Ok(None)`. Any
/// malformed `CheckRun` or required GitHub Actions check row missing required
/// identity/status fields returns `Err(AdapterError::malformed(..))` so callers
/// never silently drop incomplete required-check evidence.
/// Full comparison payload for a non-required or non-Actions `CheckRun` node
/// observed during required-CI pagination so conflicting duplicates with the
/// same `databaseId` (including changed `status`, `conclusion`, `completedAt`,
/// `detailsUrl`, or `workflowRun` identity) are rejected before filtering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FilteredCheckRunNode {
    database_id: u64,
    is_required: bool,
    app_id: Option<u64>,
    name: Option<String>,
    status: Option<String>,
    conclusion: Option<String>,
    completed_at: Option<String>,
    details_url: Option<String>,
    workflow_run_id: Option<u64>,
    run_attempt: Option<u64>,
    raw: Value,
}

impl FilteredCheckRunNode {
    fn from_node(
        node: &Value,
        obj: &serde_json::Map<String, Value>,
        database_id: u64,
        is_required: bool,
        app_id: Option<u64>,
    ) -> Self {
        Self {
            database_id,
            is_required,
            app_id,
            name: obj
                .get("name")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            status: obj
                .get("status")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            conclusion: obj
                .get("conclusion")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            completed_at: obj
                .get("completedAt")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            details_url: obj
                .get("detailsUrl")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            workflow_run_id: node
                .pointer("/checkSuite/workflowRun/databaseId")
                .and_then(Value::as_u64),
            run_attempt: node
                .pointer("/checkSuite/workflowRun/runAttempt")
                .and_then(Value::as_u64),
            raw: node.clone(),
        }
    }
}

/// Parsed `CheckRun` node identity observed during required-CI pagination,
/// preserving non-required and non-Actions `CheckRun` `databaseId` attribution
/// and comparison evidence before filtering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ObservedCheckRunNode {
    RequiredActions(CheckRunSummary),
    Filtered(FilteredCheckRunNode),
}

impl ObservedCheckRunNode {
    fn database_id(&self) -> u64 {
        match self {
            Self::RequiredActions(summary) => summary.database_id,
            Self::Filtered(filtered) => filtered.database_id,
        }
    }
}

/// Record a parsed `CheckRun` node while rejecting conflicting duplicate
/// `database_id` entries across pages, name groups, completion evidence, or
/// required/app attribution. Exact identical pagination overlaps deduplicate
/// cleanly.
pub(crate) fn insert_required_check_node(
    seen_by_id: &mut BTreeMap<u64, ObservedCheckRunNode>,
    by_name: &mut BTreeMap<String, BTreeMap<u64, CheckRunSummary>>,
    observed: ObservedCheckRunNode,
) -> AdapterResult<()> {
    let database_id = observed.database_id();
    if let Some(existing) = seen_by_id.get(&database_id) {
        if existing != &observed {
            return Err(AdapterError::malformed(
                "Conflicting duplicate required check run databaseId",
            ));
        }
        return Ok(());
    }
    seen_by_id.insert(database_id, observed.clone());
    if let ObservedCheckRunNode::RequiredActions(summary) = observed {
        by_name
            .entry(summary.name.clone())
            .or_default()
            .insert(summary.database_id, summary);
    }
    Ok(())
}

pub(crate) fn parse_required_check_node(
    node: &Value,
) -> AdapterResult<Option<ObservedCheckRunNode>> {
    let obj = node
        .as_object()
        .ok_or_else(|| AdapterError::malformed("Malformed GitHub check context node"))?;
    if obj.is_empty() {
        return Ok(None);
    }
    let is_required = obj
        .get("isRequired")
        .and_then(Value::as_bool)
        .ok_or_else(|| AdapterError::malformed("Missing or invalid CheckRun isRequired"))?;
    if !is_required {
        return Ok(obj
            .get("databaseId")
            .and_then(Value::as_u64)
            .map(|database_id| {
                ObservedCheckRunNode::Filtered(FilteredCheckRunNode::from_node(
                    node,
                    obj,
                    database_id,
                    false,
                    node.pointer("/checkSuite/app/databaseId")
                        .and_then(Value::as_u64),
                ))
            }));
    }
    let app_id = node
        .pointer("/checkSuite/app/databaseId")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            AdapterError::malformed(
                "Missing or invalid checkSuite.app.databaseId on required CheckRun",
            )
        })?;
    if app_id != ACTIONS_APP_ID {
        return Ok(obj
            .get("databaseId")
            .and_then(Value::as_u64)
            .map(|database_id| {
                ObservedCheckRunNode::Filtered(FilteredCheckRunNode::from_node(
                    node,
                    obj,
                    database_id,
                    true,
                    Some(app_id),
                ))
            }));
    }
    let database_id = obj
        .get("databaseId")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            AdapterError::malformed("Missing or invalid required CheckRun databaseId")
        })?;
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| AdapterError::malformed("Missing or blank required CheckRun name"))?;
    let status = obj
        .get("status")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing or invalid required CheckRun status"))?;
    let conclusion_val = obj.get("conclusion");
    let completed_at_val = obj.get("completedAt");
    let (conclusion, completed_at) = match status {
        "COMPLETED" => {
            let c = conclusion_val
                .and_then(Value::as_str)
                .filter(|c| {
                    matches!(
                        *c,
                        "ACTION_REQUIRED"
                            | "CANCELLED"
                            | "FAILURE"
                            | "NEUTRAL"
                            | "SKIPPED"
                            | "STALE"
                            | "STARTUP_FAILURE"
                            | "SUCCESS"
                            | "TIMED_OUT"
                    )
                })
                .ok_or_else(|| {
                    AdapterError::malformed(
                        "Missing or invalid conclusion on completed required CheckRun",
                    )
                })?;
            let ts = completed_at_val
                .and_then(Value::as_str)
                .filter(|raw| order_up_core::parse_strict_rfc3339_utc(raw).is_some())
                .ok_or_else(|| {
                    AdapterError::malformed(
                        "Missing or invalid completedAt timestamp on completed required CheckRun",
                    )
                })?;
            (Some(c.to_owned()), Some(ts.to_owned()))
        }
        "QUEUED" | "IN_PROGRESS" | "WAITING" | "PENDING" | "REQUESTED" => {
            if conclusion_val != Some(&Value::Null) {
                return Err(AdapterError::malformed(
                    "Nonterminal required CheckRun must have explicit null conclusion",
                ));
            }
            if completed_at_val != Some(&Value::Null) {
                return Err(AdapterError::malformed(
                    "Nonterminal required CheckRun must have explicit null completedAt",
                ));
            }
            (None, None)
        }
        _ => {
            return Err(AdapterError::malformed(
                "Unrecognized required CheckRun status",
            ));
        }
    };
    let details_url = obj
        .get("detailsUrl")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let workflow_run_id = node
        .pointer("/checkSuite/workflowRun/databaseId")
        .and_then(Value::as_u64);
    let run_attempt = node
        .pointer("/checkSuite/workflowRun/runAttempt")
        .and_then(Value::as_u64);
    Ok(Some(ObservedCheckRunNode::RequiredActions(
        CheckRunSummary {
            database_id,
            name: name.to_owned(),
            status: status.to_owned(),
            conclusion,
            completed_at,
            details_url,
            workflow_run_id,
            run_attempt,
        },
    )))
}

/// Continuation state for paginating `statusCheckRollup.contexts` in
/// [`GitHub::inspect_pr_for_landing`].
pub(crate) struct LandingChecksPaginationState {
    pub(crate) repository: String,
    pub(crate) number: u64,
    pub(crate) head_ref_oid: String,
    pub(crate) rollup_state: Option<String>,
    pub(crate) next_cursor: Option<String>,
}

fn fold_landing_check_nodes(nodes: &[Value], checks: &mut LandingChecksSummary) {
    for node in nodes {
        let Some(obj) = node.as_object() else {
            checks.incomplete = true;
            checks.pending += 1;
            continue;
        };
        match obj.get("__typename").and_then(Value::as_str) {
            Some("CheckRun") => {
                let valid_name = obj
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty());
                let cname = match valid_name {
                    Some(name) => name,
                    None => {
                        checks.incomplete = true;
                        "check"
                    }
                };
                let status = obj.get("status").and_then(Value::as_str);
                let conclusion_val = obj.get("conclusion");
                let conclusion = conclusion_val.and_then(Value::as_str);
                match status {
                    Some("COMPLETED") => match conclusion {
                        Some("SUCCESS" | "NEUTRAL" | "SKIPPED") => {
                            if valid_name.is_some() {
                                checks.passed += 1;
                            } else {
                                checks.pending += 1;
                            }
                        }
                        Some(
                            c @ ("FAILURE" | "ERROR" | "TIMED_OUT" | "CANCELLED"
                            | "ACTION_REQUIRED" | "STARTUP_FAILURE"),
                        ) => {
                            let sanitized = order_up_core::expediter::sanitize_display_text(cname);
                            let safe_name = if sanitized.is_empty() {
                                "check"
                            } else {
                                sanitized.as_str()
                            };
                            checks.failed.push(format!("{safe_name} ({c})"));
                        }
                        _ => {
                            checks.incomplete = true;
                            checks.pending += 1;
                        }
                    },
                    Some("QUEUED" | "IN_PROGRESS" | "WAITING" | "PENDING" | "REQUESTED") => {
                        if conclusion_val != Some(&Value::Null) {
                            checks.incomplete = true;
                        }
                        checks.pending += 1;
                    }
                    _ => {
                        checks.incomplete = true;
                        checks.pending += 1;
                    }
                }
            }
            Some("StatusContext") => {
                let valid_name = obj
                    .get("context")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty());
                let cname = match valid_name {
                    Some(name) => name,
                    None => {
                        checks.incomplete = true;
                        "status"
                    }
                };
                match obj.get("state").and_then(Value::as_str) {
                    Some("SUCCESS") => {
                        if valid_name.is_some() {
                            checks.passed += 1;
                        } else {
                            checks.pending += 1;
                        }
                    }
                    Some(st @ ("FAILURE" | "ERROR")) => {
                        let sanitized = order_up_core::expediter::sanitize_display_text(cname);
                        let safe_name = if sanitized.is_empty() {
                            "status"
                        } else {
                            sanitized.as_str()
                        };
                        checks.failed.push(format!("{safe_name} ({st})"));
                    }
                    Some("PENDING" | "EXPECTED") => checks.pending += 1,
                    _ => {
                        checks.incomplete = true;
                        checks.pending += 1;
                    }
                }
            }
            _ => {
                checks.incomplete = true;
                checks.pending += 1;
            }
        }
    }
}

pub(crate) fn finalize_landing_rollup_state(
    rollup_state: Option<&str>,
    checks: &mut LandingChecksSummary,
) {
    match rollup_state {
        Some("SUCCESS") if checks.failed.is_empty() && checks.pending == 0 => {}
        Some("PENDING" | "EXPECTED") if checks.pending > 0 || !checks.failed.is_empty() => {}
        Some("FAILURE" | "ERROR") if !checks.failed.is_empty() => {}
        _ => {
            checks.incomplete = true;
        }
    }
}

/// Strictly parse page 1 of a raw GitHub GraphQL landing-PR response, rejecting
/// duplicate JSON keys with a fixed error message before parsing PR fields.
pub(crate) fn parse_landing_pr_graphql_page1_str(
    raw: &str,
    number: u64,
) -> AdapterResult<(LandingPrInfo, Option<LandingChecksPaginationState>)> {
    let parsed = order_up_core::expediter::parse_json_no_duplicate_keys(raw)
        .map_err(|_| AdapterError::malformed("Invalid GraphQL JSON from GitHub"))?;
    parse_landing_pr_graphql_page1(&parsed, number)
}

pub(crate) fn validate_required_checks_pr_identity(
    pr: &Value,
    repository: &str,
    number: u64,
) -> AdapterResult<()> {
    let returned_number = pr
        .get("number")
        .and_then(Value::as_u64)
        .ok_or_else(|| AdapterError::malformed("Missing PR number in GraphQL response"))?;
    if returned_number != number {
        return Err(AdapterError::malformed(
            "Mismatched PR number in GraphQL response",
        ));
    }
    let url = pr
        .get("url")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing PR url in GraphQL response"))?;
    let (returned_repo, returned_url_num) = parse_pr_url(url)
        .map_err(|_| AdapterError::malformed("Invalid PR url in GraphQL response"))?;
    if !returned_repo.eq_ignore_ascii_case(repository) || returned_url_num != number {
        return Err(AdapterError::malformed(
            "Mismatched PR identity in GraphQL response",
        ));
    }
    Ok(())
}

pub(crate) fn graphql_response_has_errors(parsed: &Value) -> bool {
    match parsed.get("errors") {
        None | Some(Value::Null) => false,
        Some(Value::Array(arr)) => !arr.is_empty(),
        Some(_) => true,
    }
}

/// Fold a subsequent `LANDING_PR_CONTEXTS_PAGE_GRAPHQL` page into `checks`.
/// Returns `true` when another page should be fetched.
pub(crate) fn fold_landing_checks_page(
    parsed: &Value,
    checks: &mut LandingChecksSummary,
    state: &mut LandingChecksPaginationState,
) -> bool {
    if graphql_response_has_errors(parsed) {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    }
    let Some(pr) = parsed
        .pointer("/data/repository/pullRequest")
        .and_then(Value::as_object)
    else {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    };
    let page_identity_ok = pr.get("number").and_then(Value::as_u64) == Some(state.number)
        && pr
            .get("url")
            .and_then(Value::as_str)
            .and_then(|u| parse_pr_url(u).ok())
            .is_some_and(|(repo, num)| {
                repo.eq_ignore_ascii_case(&state.repository) && num == state.number
            });
    if !page_identity_ok {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    }
    if pr.get("headRefOid").and_then(Value::as_str) != Some(state.head_ref_oid.as_str()) {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    }
    let Some(commit_obj) = parsed
        .pointer("/data/repository/pullRequest/commits/nodes/0/commit")
        .and_then(Value::as_object)
    else {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    };
    if commit_obj.get("oid").and_then(Value::as_str) != Some(state.head_ref_oid.as_str()) {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    }
    let Some(rollup) = commit_obj
        .get("statusCheckRollup")
        .and_then(Value::as_object)
    else {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    };
    if rollup.get("state").and_then(Value::as_str) != state.rollup_state.as_deref() {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    }
    let Some(contexts) = rollup.get("contexts").and_then(Value::as_object) else {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    };
    let Some(nodes) = contexts.get("nodes").and_then(Value::as_array) else {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    };
    fold_landing_check_nodes(nodes, checks);
    let Some(has_next) = contexts
        .get("pageInfo")
        .and_then(|pi| pi.get("hasNextPage"))
        .and_then(Value::as_bool)
    else {
        checks.incomplete = true;
        state.next_cursor = None;
        return false;
    };
    if !has_next {
        state.next_cursor = None;
        return false;
    }
    let following = contexts
        .get("pageInfo")
        .and_then(|pi| pi.get("endCursor"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    match following {
        Some(next) if state.next_cursor.as_deref() != Some(next.as_str()) => {
            state.next_cursor = Some(next);
            true
        }
        _ => {
            checks.incomplete = true;
            state.next_cursor = None;
            false
        }
    }
}

pub fn parse_landing_pr_graphql(parsed: &Value, number: u64) -> AdapterResult<LandingPrInfo> {
    let (mut info, pagination) = parse_landing_pr_graphql_page1(parsed, number)?;
    if let Some(pag) = pagination {
        info.checks.incomplete = true;
        finalize_landing_rollup_state(pag.rollup_state.as_deref(), &mut info.checks);
    }
    Ok(info)
}

pub(crate) fn parse_landing_pr_graphql_page1(
    parsed: &Value,
    number: u64,
) -> AdapterResult<(LandingPrInfo, Option<LandingChecksPaginationState>)> {
    let pr = parsed
        .pointer("/data/repository/pullRequest")
        .filter(|v| v.is_object())
        .ok_or_else(|| AdapterError::malformed("Pull request not found in GraphQL reply"))?;

    let state_str = pr
        .get("state")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing PR state"))?;
    let state = match state_str {
        "OPEN" => PullRequestState::Open,
        "MERGED" => PullRequestState::Merged,
        "CLOSED" => PullRequestState::Closed,
        _ => return Err(AdapterError::malformed("Unknown pull request state")),
    };
    let is_draft = pr
        .get("isDraft")
        .and_then(Value::as_bool)
        .ok_or_else(|| AdapterError::malformed("Missing PR isDraft"))?;
    let returned_number = pr
        .get("number")
        .and_then(Value::as_u64)
        .ok_or_else(|| AdapterError::malformed("Missing PR number"))?;
    if returned_number != number {
        return Err(AdapterError::malformed(
            "Mismatched PR number in GraphQL reply",
        ));
    }
    let url = pr
        .get("url")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing PR url"))?
        .to_owned();
    let (url_repo, url_number) = parse_pr_url(&url)
        .map_err(|_| AdapterError::malformed("Invalid PR url in GraphQL reply"))?;
    if url_number != number {
        return Err(AdapterError::malformed(
            "Mismatched PR url number in GraphQL reply",
        ));
    }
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
    let has_graphql_errors = graphql_response_has_errors(parsed);
    if has_graphql_errors {
        checks.incomplete = true;
    }
    let mut pagination: Option<LandingChecksPaginationState> = None;
    if let Some(commit_obj) = pr
        .pointer("/commits/nodes/0/commit")
        .and_then(Value::as_object)
    {
        let oid_matches =
            commit_obj.get("oid").and_then(Value::as_str) == Some(head_ref_oid.as_str());
        if !oid_matches {
            checks.incomplete = true;
        }
        match commit_obj.get("statusCheckRollup") {
            Some(Value::Object(rollup)) => {
                let rollup_state = rollup.get("state").and_then(Value::as_str);
                match rollup.get("contexts").and_then(Value::as_object) {
                    Some(contexts) => {
                        if let Some(nodes) = contexts.get("nodes").and_then(Value::as_array) {
                            fold_landing_check_nodes(nodes, &mut checks);
                        } else {
                            checks.incomplete = true;
                        }
                        let has_next = contexts
                            .get("pageInfo")
                            .and_then(|pi| pi.get("hasNextPage"))
                            .and_then(Value::as_bool);
                        match has_next {
                            Some(false) => {
                                finalize_landing_rollup_state(rollup_state, &mut checks);
                            }
                            Some(true) => {
                                let next_cursor = contexts
                                    .get("pageInfo")
                                    .and_then(|pi| pi.get("endCursor"))
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                    .map(ToOwned::to_owned);
                                if oid_matches && next_cursor.is_some() {
                                    pagination = Some(LandingChecksPaginationState {
                                        repository: url_repo.clone(),
                                        number,
                                        head_ref_oid: head_ref_oid.clone(),
                                        rollup_state: rollup_state.map(ToOwned::to_owned),
                                        next_cursor,
                                    });
                                } else {
                                    checks.incomplete = true;
                                    finalize_landing_rollup_state(rollup_state, &mut checks);
                                }
                            }
                            None => {
                                checks.incomplete = true;
                                finalize_landing_rollup_state(rollup_state, &mut checks);
                            }
                        }
                    }
                    None => {
                        checks.incomplete = true;
                        finalize_landing_rollup_state(rollup_state, &mut checks);
                    }
                }
            }
            // Explicit `"statusCheckRollup": null` with a matching commit OID
            // means GitHub reports zero checks/statuses on the commit (e.g.,
            // repositories with no CI configured). Keep that distinct from
            // malformed or omitted evidence so ordinary Land Queue admission
            // honors target check policy while Active auto-land fails closed.
            Some(Value::Null) if oid_matches && !has_graphql_errors => {
                checks.rollup_absent = true;
            }
            // Omitted or non-object/non-null `statusCheckRollup` is malformed
            // evidence -> fail closed as incomplete in every consumer.
            _ => {
                checks.incomplete = true;
            }
        }
    } else {
        checks.incomplete = true;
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
    let (files, files_truncated) =
        if let Some(files_obj) = pr.get("files").and_then(Value::as_object) {
            let mut malformed_node = false;
            let nodes = match files_obj.get("nodes").and_then(Value::as_array) {
                Some(arr) => {
                    let mut out = Vec::with_capacity(arr.len());
                    let mut seen = std::collections::BTreeSet::new();
                    for n in arr {
                        match n
                            .as_object()
                            .and_then(|obj| obj.get("path"))
                            .and_then(Value::as_str)
                            .filter(|p| !p.trim().is_empty())
                        {
                            Some(path) if seen.insert(path) => out.push(path.to_owned()),
                            _ => malformed_node = true,
                        }
                    }
                    out
                }
                None => {
                    malformed_node = true;
                    Vec::new()
                }
            };
            let has_next_explicit_false = files_obj
                .get("pageInfo")
                .and_then(|pi| pi.get("hasNextPage"))
                .and_then(Value::as_bool)
                == Some(false);
            (nodes, malformed_node || !has_next_explicit_false)
        } else {
            (Vec::new(), true)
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
    let unresolved_review_threads =
        pr.get("reviewThreads")
            .and_then(Value::as_object)
            .and_then(|rt| {
                let total = rt.get("totalCount").and_then(Value::as_u64)? as usize;
                let nodes = rt.get("nodes").and_then(Value::as_array)?;
                let unresolved_visible = nodes
                    .iter()
                    .filter(|node| node.get("isResolved").and_then(Value::as_bool) != Some(true))
                    .count();
                Some(unresolved_visible + total.saturating_sub(nodes.len()))
            });

    let (review_decision, review_decision_invalid) = match pr.get("reviewDecision") {
        Some(Value::Null) if !has_graphql_errors => (None, false),
        Some(Value::String(s))
            if !has_graphql_errors
                && matches!(
                    s.as_str(),
                    "APPROVED" | "CHANGES_REQUESTED" | "REVIEW_REQUIRED"
                ) =>
        {
            (Some(s.clone()), false)
        }
        Some(Value::String(s)) if !s.is_empty() => (Some(s.clone()), true),
        _ => (None, true),
    };

    Ok((
        LandingPrInfo {
            url,
            number,
            state,
            is_draft,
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
            review_decision,
            review_decision_invalid,
            checks,
            changed_files,
            additions,
            deletions,
            files,
            files_truncated,
            all_commits_signed,
            unresolved_review_threads,
            squash_commit_body,
        },
        pagination,
    ))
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
        let mut seen_by_id: BTreeMap<u64, ObservedCheckRunNode> = BTreeMap::new();
        let mut by_name: BTreeMap<String, BTreeMap<u64, CheckRunSummary>> = BTreeMap::new();
        let mut hit_page_cap = true;

        for _ in 0..20 {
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
            let raw_page = self
                .run_gh_lines(args, self.default_timeout)
                .await
                .map_err(|err| match err {
                    AdapterError::CommandFailed { .. } => AdapterError::malformed(
                        "Incomplete GraphQL required-check response from GitHub",
                    ),
                    other => other,
                })?;
            let page = order_up_core::expediter::parse_json_no_duplicate_keys(&raw_page)
                .map_err(|_| AdapterError::malformed("Invalid GraphQL JSON from gh"))?;
            if graphql_response_has_errors(&page) {
                return Err(AdapterError::malformed(
                    "Incomplete GraphQL required-check response from GitHub",
                ));
            }
            let pr = page
                .pointer("/data/repository/pullRequest")
                .filter(|v| v.is_object())
                .ok_or_else(|| {
                    AdapterError::malformed("Missing pullRequest in GraphQL response")
                })?;
            validate_required_checks_pr_identity(pr, repository, number)?;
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
                let Some(observed) = parse_required_check_node(node)? else {
                    continue;
                };
                insert_required_check_node(&mut seen_by_id, &mut by_name, observed)?;
            }

            let has_next = contexts
                .pointer("/pageInfo/hasNextPage")
                .and_then(Value::as_bool)
                .ok_or_else(|| {
                    AdapterError::malformed(
                        "Missing or invalid GitHub check pagination hasNextPage",
                    )
                })?;
            if !has_next {
                hit_page_cap = false;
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
        if hit_page_cap {
            return Err(AdapterError::malformed(
                "GitHub check pagination exceeded page cap",
            ));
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
        // Fetch raw paginated review pages WITHOUT `--jq` so duplicate JSON keys
        // (such as conflicting `"state":"CHANGES_REQUESTED"` + `"state":"APPROVED"`)
        // are rejected strictly before filtering or reduction.
        let mut all_reviews = Vec::new();
        let mut hit_page_cap = true;
        for page_num in 1..=20u32 {
            let raw = self
                .run_gh_lines(
                    vec![
                        "api".into(),
                        format!("{base_endpoint}/reviews?per_page=100&page={page_num}"),
                    ],
                    Duration::from_secs(30),
                )
                .await?;
            let parsed = order_up_core::expediter::parse_json_no_duplicate_keys(&raw)
                .map_err(|_| AdapterError::malformed("Invalid owner review JSON from gh"))?;
            let Value::Array(arr) = parsed else {
                return Err(AdapterError::malformed(
                    "GitHub reviews endpoint returned non-array",
                ));
            };
            let count = arr.len();
            all_reviews.extend(arr);
            if count < 100 {
                hit_page_cap = false;
                break;
            }
        }
        if hit_page_cap {
            return Err(AdapterError::malformed(
                "GitHub reviews pagination exceeded page cap",
            ));
        }

        let (raw_reviews, mut ignored) = parse_owner_review_rows(all_reviews, head, owner)?;

        if raw_reviews
            .iter()
            .any(|r| !is_valid_submitted_owner_review_state(&r.state))
        {
            return Ok(reduce_owner_reviews(raw_reviews, Vec::new(), ignored));
        }

        let has_candidate = {
            let approved = raw_reviews
                .iter()
                .filter(|r| r.state == "APPROVED")
                .filter_map(|r| Some((parse_rfc3339_utc(&r.submitted_at).ok()?, r.id)))
                .max();
            raw_reviews.iter().any(|r| {
                matches!(r.state.as_str(), "COMMENTED" | "CHANGES_REQUESTED")
                    && parse_rfc3339_utc(&r.submitted_at)
                        .ok()
                        .is_some_and(|ts| approved.is_none_or(|a| (ts, r.id) > a))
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
        let raw = self
            .run_gh_lines(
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
            )
            .await
            .map_err(|err| match err {
                AdapterError::CommandFailed { .. } => {
                    AdapterError::malformed("Incomplete GraphQL landing PR response from GitHub")
                }
                other => other,
            })?;
        let (mut info, pagination) = parse_landing_pr_graphql_page1_str(&raw, number)?;
        let (returned_repo, returned_num) = parse_pr_url(&info.url)
            .map_err(|_| AdapterError::malformed("Invalid PR url in GraphQL reply"))?;
        if !returned_repo.eq_ignore_ascii_case(repository) || returned_num != number {
            return Err(AdapterError::malformed(
                "Mismatched PR identity in GraphQL reply",
            ));
        }
        if let Some(mut pag) = pagination {
            // Bound total pagination to 20 pages (page 1 + up to 19 follow-up pages = 2,000 contexts).
            for _ in 0..19 {
                let Some(cursor) = pag.next_cursor.as_deref() else {
                    break;
                };
                let raw_page = self
                    .run_gh_lines(
                        vec![
                            "api".into(),
                            "graphql".into(),
                            "-f".into(),
                            format!("query={LANDING_PR_CONTEXTS_PAGE_GRAPHQL}"),
                            "-f".into(),
                            format!("owner={owner}"),
                            "-f".into(),
                            format!("name={name}"),
                            "-F".into(),
                            format!("number={number}"),
                            "-f".into(),
                            format!("endCursor={cursor}"),
                        ],
                        Duration::from_secs(30),
                    )
                    .await
                    .map_err(|err| match err {
                        AdapterError::CommandFailed { .. } => AdapterError::malformed(
                            "Incomplete GraphQL landing PR response from GitHub",
                        ),
                        other => other,
                    })?;
                let page = order_up_core::expediter::parse_json_no_duplicate_keys(&raw_page)
                    .map_err(|_| AdapterError::malformed("Invalid GraphQL JSON from GitHub"))?;
                if !fold_landing_checks_page(&page, &mut info.checks, &mut pag) {
                    break;
                }
            }
            if pag.next_cursor.is_some() {
                info.checks.incomplete = true;
            }
            finalize_landing_rollup_state(pag.rollup_state.as_deref(), &mut info.checks);
        }
        Ok(info)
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
        let mut check_run_pages = Vec::new();
        let mut check_runs_hit_cap = true;
        for page_num in 1..=20u32 {
            let page = self
                .run_gh_json(
                    vec![
                        "api".into(),
                        format!(
                            "repos/{repository}/commits/{head}/check-runs?per_page=100&page={page_num}"
                        ),
                    ],
                    Duration::from_secs(30),
                    None,
                )
                .await?;
            let count = page
                .get("check_runs")
                .and_then(Value::as_array)
                .map(Vec::len)
                .unwrap_or(0);
            check_run_pages.push(page);
            if count < 100 {
                check_runs_hit_cap = false;
                break;
            }
        }
        let mut status_pages = Vec::new();
        let mut status_hit_cap = true;
        for page_num in 1..=20u32 {
            let page = self
                .run_gh_json(
                    vec![
                        "api".into(),
                        format!(
                            "repos/{repository}/commits/{head}/status?per_page=100&page={page_num}"
                        ),
                    ],
                    self.default_timeout,
                    None,
                )
                .await?;
            let count = page
                .get("statuses")
                .and_then(Value::as_array)
                .map(Vec::len)
                .unwrap_or(0);
            status_pages.push(page);
            if count < 100 {
                status_hit_cap = false;
                break;
            }
        }
        // When `head` is a moving ref (not a 40-hex commit SHA) and check-runs came back
        // empty (carrying no `head_sha`), re-query check-runs pinned to the resolved
        // commit SHA from `/status` so a ref move between endpoints cannot hide check runs
        // on the resolved commit.
        let mut effective_head = head.to_owned();
        let pinned_sha =
            if !is_commit_sha_40_hex(head) && check_run_pages_all_empty(&check_run_pages) {
                single_resolved_status_sha(&status_pages)
            } else {
                None
            };
        if let Some(resolved_sha) = pinned_sha {
            check_run_pages.clear();
            check_runs_hit_cap = true;
            for page_num in 1..=20u32 {
                let page = self
                    .run_gh_json(
                        vec![
                            "api".into(),
                            format!(
                                "repos/{repository}/commits/{resolved_sha}/check-runs?per_page=100&page={page_num}"
                            ),
                        ],
                        Duration::from_secs(30),
                        None,
                    )
                    .await?;
                let count = page
                    .get("check_runs")
                    .and_then(Value::as_array)
                    .map(Vec::len)
                    .unwrap_or(0);
                check_run_pages.push(page);
                if count < 100 {
                    check_runs_hit_cap = false;
                    break;
                }
            }
            effective_head = resolved_sha;
        }
        Ok(assemble_commit_checks_from_pages(
            &effective_head,
            check_run_pages,
            status_pages,
            check_runs_hit_cap || status_hit_cap,
        ))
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
}
