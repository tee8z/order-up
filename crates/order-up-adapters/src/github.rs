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
use url::Url;

use crate::command::{run_checked, run_tail_checked, CommandRunner, CommandSpec};
use crate::error::{AdapterError, AdapterResult};
use order_up_core::config::RequiredActionsChecks;
use order_up_core::expediter::parse_json_no_duplicate_keys;
use order_up_core::external_feedback::{sha256_hex, ExternalFeedbackSourceKind};
use order_up_core::forge::{PrRef, RepoPath};
use order_up_core::land_queue::scrub_secrets;

/// Maximum number of REST/GraphQL pages followed for a single paginated GitHub read.
pub(crate) const MAX_PAGINATION_PAGES: usize = 20;

const CLI_GITHUB_API_BASE_URL: &str = "https://api.github.com";

/// GitHub's official Actions App ID. Checks from other apps are excluded from
/// required GitHub Actions diagnostics and rerun flake detection.
pub const ACTIONS_APP_ID: u64 = 15368;

/// Bounded tail window fetched from GitHub Actions job/step logs (64 KiB).
pub const LOG_TAIL_BYTES: usize = 65_536;

/// Branch prefixes owned by order up (`order-up/`, `orderup/`, `kitchen/`).
pub const BRANCH_PREFIXES: [&str; 3] = ["order-up/", "orderup/", "kitchen/"];

const BILLING_PREFIX: &str = "The job was not started because recent account payments have failed or your spending limit needs to be increased.";

pub(crate) const REQUIRED_CHECKS_GRAPHQL: &str = r#"query($owner:String!, $repo:String!, $number:Int!, $endCursor:String) {
  repository(owner:$owner,name:$repo) { nameWithOwner pullRequest(number:$number) {
    number state headRefOid commits(last:1) { nodes { commit { oid statusCheckRollup {
      contexts(first:50,after:$endCursor) { pageInfo { hasNextPage endCursor }
        nodes { __typename ... on CheckRun {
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

pub(crate) const CLOSE_PR_GRAPHQL: &str = r#"query($owner:String!, $name:String!, $number:Int!) {
 repository(owner:$owner,name:$name) {
  defaultBranchRef { name }
  pullRequest(number:$number) {
   url number state merged isDraft isCrossRepository headRefName headRefOid baseRefName
   autoMergeRequest { enabledAt }
   mergeQueueEntry { id }
  }
 }
}"#;

pub(crate) fn parse_close_pr(parsed: &Value, number: u64) -> AdapterResult<PrBranchUpdateInfo> {
    let pr = &parsed["data"]["repository"]["pullRequest"];
    if parsed.get("errors").is_some()
        || !pr["merged"].is_boolean()
        || !pr["isDraft"].is_boolean()
        || pr["number"].as_u64() != Some(number)
    {
        return Err(AdapterError::malformed("Missing or ambiguous pull request"));
    }
    let info = parse_branch_update_pr_graphql(parsed, number)?;
    if pr["merged"].as_bool() != Some(info.state == PullRequestState::Merged) {
        return Err(AdapterError::malformed("Inconsistent PR merge state"));
    }
    Ok(info)
}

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

/// Hard upper bound on active external feedback items collected per PR snapshot.
/// Exceeding this bound fails closed as incomplete evidence requiring trusted review.
pub const MAX_EXTERNAL_FEEDBACK_ITEMS: usize = 200;

/// Maximum UTF-8 bytes retained per external feedback item body after hashing its
/// full validated version digest.
pub const MAX_EXTERNAL_FEEDBACK_BODY_BYTES: usize = 16 * 1024;

/// Canonical active submitted review state for external PR reviews.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExternalReviewState {
    Approved,
    ChangesRequested,
    Commented,
}

impl ExternalReviewState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Approved => "APPROVED",
            Self::ChangesRequested => "CHANGES_REQUESTED",
            Self::Commented => "COMMENTED",
        }
    }
}

/// Exact commit binding reported by GitHub for an external feedback item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "binding", rename_all = "snake_case")]
pub enum FeedbackHeadBinding {
    ExactCommit { commit_id: String },
    Unpinned,
}

impl FeedbackHeadBinding {
    pub fn commit_id(&self) -> Option<&str> {
        match self {
            Self::ExactCommit { commit_id } => Some(commit_id.as_str()),
            Self::Unpinned => None,
        }
    }
}

/// One strictly validated, bounded untrusted external GitHub feedback item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalFeedbackItem {
    pub kind: ExternalFeedbackSourceKind,
    pub id: u64,
    pub review_id: Option<u64>,
    pub author: String,
    pub state: Option<ExternalReviewState>,
    pub head_binding: FeedbackHeadBinding,
    pub created_at: String,
    pub updated_at: String,
    pub body: String,
    pub body_truncated: bool,
    pub path: Option<String>,
    pub line: Option<i64>,
    pub original_line: Option<i64>,
    /// SHA-256 hex digest computed over the full validated item fields BEFORE body truncation.
    pub version_digest: String,
}

impl ExternalFeedbackItem {
    /// Compute the deterministic version digest binding exact identity, metadata,
    /// and the full untrusted body text so any edit invalidates prior decisions.
    #[allow(clippy::too_many_arguments)]
    pub fn compute_version_digest(
        kind: ExternalFeedbackSourceKind,
        id: u64,
        review_id: Option<u64>,
        author_lower: &str,
        state: Option<ExternalReviewState>,
        head_binding: &FeedbackHeadBinding,
        created_at: &str,
        updated_at: &str,
        path: Option<&str>,
        line: Option<i64>,
        original_line: Option<i64>,
        full_body: &str,
    ) -> String {
        let canonical = serde_json::json!({
            "kind": kind.as_str(),
            "id": id,
            "review_id": review_id,
            "author": author_lower,
            "state": state.map(ExternalReviewState::as_str),
            "commit_id": head_binding.commit_id(),
            "created_at": created_at,
            "updated_at": updated_at,
            "path": path,
            "line": line,
            "original_line": original_line,
            "body": full_body,
        });
        sha256_hex(canonical.to_string().as_bytes())
    }
}

/// Complete, bounded, strictly validated snapshot of non-trusted external feedback
/// across submitted PR reviews, inline review comments, and PR conversation comments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalPrFeedbackSnapshot {
    pub repository: String,
    pub pr_number: u64,
    pub head_sha: String,
    pub items: Vec<ExternalFeedbackItem>,
    pub ignored_trusted_count: usize,
    pub snapshot_digest: String,
}

impl ExternalPrFeedbackSnapshot {
    pub fn new(
        repository: &str,
        pr_number: u64,
        head_sha: &str,
        mut items: Vec<ExternalFeedbackItem>,
        ignored_trusted_count: usize,
    ) -> AdapterResult<Self> {
        let repo = validate_repo_slug(repository)?;
        if pr_number == 0 {
            return Err(AdapterError::malformed("invalid PR number"));
        }
        if !is_valid_commit_sha(head_sha) {
            return Err(AdapterError::malformed("invalid head commit SHA"));
        }
        if items.len() > MAX_EXTERNAL_FEEDBACK_ITEMS {
            return Err(AdapterError::malformed(
                "external PR feedback exceeded maximum item bound (incomplete evidence)",
            ));
        }
        let head_lower = head_sha.to_ascii_lowercase();
        items.sort_by_key(|item| (item.kind.sort_rank(), item.id));
        let item_refs: Vec<serde_json::Value> = items
            .iter()
            .map(|item| {
                serde_json::json!({
                    "kind": item.kind.as_str(),
                    "id": item.id,
                    "version_digest": item.version_digest,
                })
            })
            .collect();
        let digest_input = serde_json::json!({
            "repository": repo,
            "pr_number": pr_number,
            "head_sha": head_lower,
            "items": item_refs,
        });
        let snapshot_digest = sha256_hex(digest_input.to_string().as_bytes());
        Ok(Self {
            repository: repo,
            pr_number,
            head_sha: head_lower,
            items,
            ignored_trusted_count,
            snapshot_digest,
        })
    }

    pub fn is_clean(&self) -> bool {
        self.items.is_empty()
    }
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

/// Pull request review decision parsed strictly from GitHub's GraphQL `reviewDecision`.
///
/// Separates a legitimate `null` (no review requirement / no decision) from missing,
/// empty, non-string, non-canonical, or unknown values so landing gates fail closed
/// on ambiguity without changing legitimate no-review policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LandingReviewDecision {
    /// Explicit GraphQL `null`: no review requirement or decision applies.
    NoneRequired,
    /// Explicit verbatim `"APPROVED"`.
    Approved,
    /// Explicit verbatim `"CHANGES_REQUESTED"`.
    ChangesRequested,
    /// Explicit verbatim `"REVIEW_REQUIRED"`.
    ReviewRequired,
    /// Missing key, empty string, non-string, padded/non-canonical, or unrecognized value.
    Invalid,
}

impl LandingReviewDecision {
    /// Parse GitHub GraphQL `pullRequest.reviewDecision` strictly from a PR object.
    pub(crate) fn parse_graphql(pr: &serde_json::Map<String, Value>) -> Self {
        match pr.get("reviewDecision") {
            Some(Value::Null) => Self::NoneRequired,
            Some(Value::String(s)) => match s.as_str() {
                "APPROVED" => Self::Approved,
                "CHANGES_REQUESTED" => Self::ChangesRequested,
                "REVIEW_REQUIRED" => Self::ReviewRequired,
                _ => Self::Invalid,
            },
            _ => Self::Invalid,
        }
    }

    /// True only for an explicit verbatim `"APPROVED"` review decision.
    pub fn is_approved(self) -> bool {
        matches!(self, Self::Approved)
    }

    /// True when fast-forward landing is permitted by review policy: explicit
    /// `"APPROVED"` or a legitimate no-review-policy `null`.
    pub fn permits_fast_forward(self) -> bool {
        matches!(self, Self::NoneRequired | Self::Approved)
    }

    /// True when `reviewDecision` was missing, empty, non-string, non-canonical, or unknown.
    pub fn is_invalid(self) -> bool {
        matches!(self, Self::Invalid)
    }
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
    pub review_decision: LandingReviewDecision,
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

    /// Fetch bounded, strictly validated non-trusted PR feedback across submitted
    /// PR reviews (including `COMMENTED`), inline review comments, and PR
    /// conversation comments for the Land Queue merge gate.
    async fn external_pr_feedback(
        &self,
        _repository: &str,
        _number: u64,
        _head: &str,
        _trusted_logins: &[String],
    ) -> AdapterResult<ExternalPrFeedbackSnapshot> {
        Err(AdapterError::refused(
            None,
            "external PR feedback inspection is not supported by this GitHub client",
        ))
    }

    async fn investigate_flaky_rerun(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Vec<FlakyTestMatch>>;

    async fn inspect_pr_for_close(
        &self,
        _repository: &str,
        _number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        Err(AdapterError::refused(
            None,
            "PR close inspection unsupported",
        ))
    }

    /// Close only. The controller verifies ownership and observes the result separately.
    async fn close_pr(&self, _repository: &str, _number: u64) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "PR close unsupported"))
    }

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

    /// Read-only lookup of a remote branch ref's current commit OID via GitHub REST API.
    async fn branch_head_oid(&self, _repository: &str, _branch: &str) -> AdapterResult<String> {
        Err(AdapterError::unavailable(
            "read-only branch_head_oid is not supported by this GitHub client",
        ))
    }

    /// Read-only inspection of a managed branch's open draft PR and signed head
    /// commit metadata (parent OIDs, tree OID, signature verification, draft state).
    async fn inspect_draft_pr_evidence(
        &self,
        _repository: &str,
        _branch: &str,
        _expected_pr_url: Option<&str>,
    ) -> AdapterResult<Option<DraftPrForgeEvidence>> {
        Err(AdapterError::unavailable(
            "read-only inspect_draft_pr_evidence is not supported by this GitHub client",
        ))
    }
}

/// Independent read-only forge evidence for a candidate draft PR and its head commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DraftPrForgeEvidence {
    pub repository: String,
    pub branch: String,
    pub base_ref: String,
    pub head_commit: String,
    pub head_parents: Vec<String>,
    pub head_signed: bool,
    pub head_tree: String,
    pub is_draft: bool,
    pub is_open: bool,
    pub pr_url: String,
}

#[derive(Debug, Clone)]
pub(crate) struct MatchedDraftPr {
    pub repository: String,
    pub branch: String,
    pub base_ref: String,
    pub head_commit: String,
    pub is_draft: bool,
    pub is_open: bool,
    pub pr_url: String,
}

fn is_lower_hex40(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn split_safe_repo(repository: &str) -> AdapterResult<(&str, &str)> {
    let mut parts = repository.split('/');
    let (Some(owner), Some(name), None) = (parts.next(), parts.next(), parts.next()) else {
        return Err(AdapterError::malformed("invalid repository slug"));
    };
    let valid_part = |s: &str| {
        !s.is_empty()
            && s != "."
            && s != ".."
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    if !valid_part(owner) || !valid_part(name) {
        return Err(AdapterError::malformed("invalid repository slug"));
    }
    Ok((owner, name))
}

pub(crate) fn validate_safe_branch_ref(branch: &str) -> AdapterResult<()> {
    if branch.is_empty()
        || branch.starts_with('/')
        || branch.ends_with('/')
        || branch.contains("..")
        || branch.contains("//")
        || !branch
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/'))
    {
        return Err(AdapterError::malformed("invalid branch ref"));
    }
    Ok(())
}

pub(crate) fn encode_query_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

pub(crate) fn parse_branch_head_oid(raw: &Value) -> AdapterResult<String> {
    let obj = raw
        .get("object")
        .ok_or_else(|| AdapterError::malformed("git ref response missing object"))?;
    if obj.get("type").and_then(Value::as_str) != Some("commit") {
        return Err(AdapterError::malformed("git ref object is not a commit"));
    }
    let sha = obj
        .get("sha")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("git ref response missing object.sha"))?;
    if !is_lower_hex40(sha) {
        return Err(AdapterError::malformed(
            "git ref object.sha is not a 40-hex OID",
        ));
    }
    Ok(sha.to_owned())
}

fn parse_expected_pr_number(repository: &str, expected_pr_url: &str) -> AdapterResult<u64> {
    let trimmed = expected_pr_url.trim().trim_end_matches('/');
    let prefix = "https://github.com/";
    let rest = trimmed.strip_prefix(prefix).ok_or_else(|| {
        AdapterError::malformed("expected_pr_url is not a canonical GitHub PR URL")
    })?;
    let (repo_part, num_part) = rest
        .rsplit_once("/pull/")
        .ok_or_else(|| AdapterError::malformed("expected_pr_url missing /pull/<number>"))?;
    if !repo_part.eq_ignore_ascii_case(repository) {
        return Err(AdapterError::malformed(
            "expected_pr_url repository does not match proposal repository",
        ));
    }
    if num_part.is_empty() || !num_part.bytes().all(|b| b.is_ascii_digit()) {
        return Err(AdapterError::malformed(
            "expected_pr_url has non-numeric pull number",
        ));
    }
    let num: u64 = num_part
        .parse()
        .map_err(|_| AdapterError::malformed("expected_pr_url pull number overflow"))?;
    if num == 0 {
        return Err(AdapterError::malformed(
            "expected_pr_url pull number must be >= 1",
        ));
    }
    Ok(num)
}

pub(crate) fn parse_draft_pr_list_match(
    repository: &str,
    branch: &str,
    expected_pr_url: Option<&str>,
    raw: &Value,
) -> AdapterResult<Option<MatchedDraftPr>> {
    let expected_num = match expected_pr_url {
        Some(url) => Some(parse_expected_pr_number(repository, url)?),
        None => None,
    };
    let arr = raw
        .as_array()
        .ok_or_else(|| AdapterError::malformed("GitHub pulls list returned non-array"))?;
    let mut matches = Vec::new();
    for pr in arr {
        let head_repo = pr
            .get("head")
            .and_then(|h| h.get("repo"))
            .and_then(|r| r.get("full_name"))
            .and_then(Value::as_str);
        let base_repo = pr
            .get("base")
            .and_then(|b| b.get("repo"))
            .and_then(|r| r.get("full_name"))
            .and_then(Value::as_str);
        let head_ref = pr
            .get("head")
            .and_then(|h| h.get("ref"))
            .and_then(Value::as_str);
        let number = pr.get("number").and_then(Value::as_u64).unwrap_or(0);
        if !head_repo.is_some_and(|r| r.eq_ignore_ascii_case(repository))
            || !base_repo.is_some_and(|r| r.eq_ignore_ascii_case(repository))
            || head_ref != Some(branch)
            || number == 0
        {
            continue;
        }
        if let Some(want) = expected_num {
            if number != want {
                continue;
            }
        }
        let base_ref = pr
            .get("base")
            .and_then(|b| b.get("ref"))
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("GitHub PR missing base.ref"))?;
        let head_commit = pr
            .get("head")
            .and_then(|h| h.get("sha"))
            .and_then(Value::as_str)
            .filter(|s| is_lower_hex40(s))
            .ok_or_else(|| AdapterError::malformed("GitHub PR missing valid 40-hex head.sha"))?;
        let is_draft = pr.get("draft").and_then(Value::as_bool).unwrap_or(false);
        let is_open = pr.get("state").and_then(Value::as_str) == Some("open");
        matches.push(MatchedDraftPr {
            repository: repository.to_owned(),
            branch: branch.to_owned(),
            base_ref: base_ref.to_owned(),
            head_commit: head_commit.to_owned(),
            is_draft,
            is_open,
            pr_url: format!("https://github.com/{repository}/pull/{number}"),
        });
    }
    if matches.is_empty() {
        return Ok(None);
    }
    if matches.len() != 1 {
        return Err(AdapterError::conflict(
            None,
            "multiple open pull requests match the managed branch",
        ));
    }
    Ok(matches.into_iter().next())
}

pub(crate) fn parse_commit_forge_evidence(
    matched: MatchedDraftPr,
    commit_json: &Value,
) -> AdapterResult<DraftPrForgeEvidence> {
    if commit_json.get("sha").and_then(Value::as_str) != Some(matched.head_commit.as_str()) {
        return Err(AdapterError::malformed(
            "GitHub commit response sha does not match PR head commit",
        ));
    }
    let head_tree = commit_json
        .get("commit")
        .and_then(|c| c.get("tree"))
        .and_then(|t| t.get("sha"))
        .and_then(Value::as_str)
        .filter(|s| is_lower_hex40(s))
        .ok_or_else(|| AdapterError::malformed("GitHub commit missing valid 40-hex tree sha"))?
        .to_owned();
    let head_signed = commit_json
        .get("commit")
        .and_then(|c| c.get("verification"))
        .and_then(|v| v.get("verified"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let parents_arr = commit_json
        .get("parents")
        .and_then(Value::as_array)
        .ok_or_else(|| AdapterError::malformed("GitHub commit missing parents array"))?;
    let mut head_parents = Vec::with_capacity(parents_arr.len());
    for parent in parents_arr {
        let sha = parent
            .get("sha")
            .and_then(Value::as_str)
            .filter(|s| is_lower_hex40(s))
            .ok_or_else(|| {
                AdapterError::malformed("GitHub commit parent missing valid 40-hex sha")
            })?;
        head_parents.push(sha.to_owned());
    }
    Ok(DraftPrForgeEvidence {
        repository: matched.repository,
        branch: matched.branch,
        base_ref: matched.base_ref,
        head_commit: matched.head_commit,
        head_parents,
        head_signed,
        head_tree,
        is_draft: matched.is_draft,
        is_open: matched.is_open,
        pr_url: matched.pr_url,
    })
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

/// Parse a strict RFC 3339 timestamp with mandatory UTC offset and convert to UTC.
///
/// Rejects leading or trailing whitespace, non-`T`/`t` date-time separators, malformed
/// fractional or offset suffixes, and UTC conversions outside canonical years `0000..=9999`
/// without panicking.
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
    let mut parsed_jobs = Vec::with_capacity(jobs.len());
    let mut workflow_ids = BTreeSet::new();
    let mut max_attempt = 0u64;
    for job in jobs {
        if job.status != "COMPLETED" {
            return None;
        }
        let completed_at = parse_rfc3339_utc(job.completed_at.as_deref()?).ok()?;
        let wf = job.workflow_run_id?;
        let attempt = job.run_attempt?;
        workflow_ids.insert(wf);
        max_attempt = max_attempt.max(attempt);
        parsed_jobs.push((job, completed_at));
    }
    if workflow_ids.len() != 1 || max_attempt < 2 {
        return None;
    }
    let latest = parsed_jobs.iter().map(|(_, ts)| *ts).max()?;
    let candidates: Vec<&CheckRunSummary> = parsed_jobs
        .into_iter()
        .filter_map(|(job, ts)| (ts == latest).then_some(job))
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

fn is_valid_github_login(login: &str) -> bool {
    let base = login.strip_suffix("[bot]").unwrap_or(login);
    let bytes = base.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 39
        || !bytes[0].is_ascii_alphanumeric()
        || !bytes[bytes.len() - 1].is_ascii_alphanumeric()
    {
        return false;
    }
    let mut prev_sep = false;
    for &b in bytes {
        if b.is_ascii_alphanumeric() {
            prev_sep = false;
        } else if matches!(b, b'-' | b'_') && !prev_sep {
            prev_sep = true;
        } else {
            return false;
        }
    }
    true
}

fn is_valid_commit_sha(sha: &str) -> bool {
    sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit())
}

fn validate_repo_slug(repo: &str) -> AdapterResult<String> {
    parse_repo_slug(repo)?;
    Ok(repo.to_ascii_lowercase())
}

fn truncate_utf8_bytes(raw: &str, max_bytes: usize) -> (String, bool) {
    if raw.len() <= max_bytes {
        return (raw.to_owned(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    (raw[..end].to_owned(), true)
}

// A review may consist only of inline comments. A comment itself needs
// a body or we cannot establish what evidence was supplied.
fn required_comment_body(obj: &serde_json::Map<String, Value>) -> AdapterResult<String> {
    obj.get("body")
        .and_then(Value::as_str)
        .filter(|body| !body.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| AdapterError::malformed("missing or invalid external comment body"))
}

fn optional_json_string(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    err_msg: &str,
) -> AdapterResult<Option<String>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(AdapterError::malformed(err_msg)),
    }
}

fn optional_json_i64(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    err_msg: &str,
) -> AdapterResult<Option<i64>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_i64()
            .map(Some)
            .ok_or_else(|| AdapterError::malformed(err_msg)),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubmittedReviewState {
    Approved,
    ChangesRequested,
    Commented,
    Dismissed,
}

impl SubmittedReviewState {
    fn parse(raw: &str) -> AdapterResult<Self> {
        match raw {
            "APPROVED" => Ok(Self::Approved),
            "CHANGES_REQUESTED" => Ok(Self::ChangesRequested),
            "COMMENTED" => Ok(Self::Commented),
            "DISMISSED" => Ok(Self::Dismissed),
            _ => Err(AdapterError::malformed("invalid owner review state")),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Approved => "APPROVED",
            Self::ChangesRequested => "CHANGES_REQUESTED",
            Self::Commented => "COMMENTED",
            Self::Dismissed => "DISMISSED",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingReviewRecord {
    id: u64,
    login_lower: String,
    commit_id: Option<String>,
    body: String,
}

impl PendingReviewRecord {
    fn parse(
        id: u64,
        login_lower: String,
        obj: &serde_json::Map<String, Value>,
        body: String,
    ) -> AdapterResult<Self> {
        let commit_id = match obj.get("commit_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if is_valid_commit_sha(s) => Some(s.to_ascii_lowercase()),
            _ => return Err(AdapterError::malformed("invalid owner review commit_id")),
        };
        Ok(Self {
            id,
            login_lower,
            commit_id,
            body,
        })
    }
}

fn format_canonical_utc_rfc3339(ts: OffsetDateTime) -> AdapterResult<String> {
    ts.format(&Rfc3339)
        .map_err(|_| AdapterError::malformed("invalid owner review submitted_at"))
}

#[derive(Debug, Clone)]
struct SubmittedReviewRecord {
    id: u64,
    login_lower: String,
    commit_id: String,
    state: SubmittedReviewState,
    submitted_at: OffsetDateTime,
    submitted_at_utc: String,
    body: String,
}

impl SubmittedReviewRecord {
    fn parse_json(
        id: u64,
        login_lower: String,
        obj: &serde_json::Map<String, Value>,
        state_raw: &str,
        body: String,
    ) -> AdapterResult<Self> {
        let state = SubmittedReviewState::parse(state_raw)?;
        let commit_id = obj
            .get("commit_id")
            .and_then(Value::as_str)
            .filter(|s| is_valid_commit_sha(s))
            .ok_or_else(|| AdapterError::malformed("invalid owner review commit_id"))?
            .to_ascii_lowercase();
        let submitted_at_raw = obj
            .get("submitted_at")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::malformed("invalid owner review submitted_at"))?;
        let submitted_at = parse_rfc3339_utc(submitted_at_raw)
            .map_err(|_| AdapterError::malformed("invalid owner review submitted_at"))?;
        let submitted_at_utc = format_canonical_utc_rfc3339(submitted_at)?;
        Ok(Self {
            id,
            login_lower,
            commit_id,
            state,
            submitted_at,
            submitted_at_utc,
            body,
        })
    }

    fn from_raw(raw: RawOwnerReview) -> AdapterResult<Self> {
        if raw.id == 0 {
            return Err(AdapterError::malformed("invalid owner review id"));
        }
        let state = SubmittedReviewState::parse(&raw.state)?;
        let submitted_at = parse_rfc3339_utc(&raw.submitted_at)
            .map_err(|_| AdapterError::malformed("invalid owner review submitted_at"))?;
        let submitted_at_utc = format_canonical_utc_rfc3339(submitted_at)?;
        Ok(Self {
            id: raw.id,
            login_lower: String::new(),
            commit_id: String::new(),
            state,
            submitted_at,
            submitted_at_utc,
            body: raw.body.unwrap_or_default(),
        })
    }

    fn matches_evidence(&self, other: &Self) -> bool {
        self.id == other.id
            && self.login_lower == other.login_lower
            && self.commit_id == other.commit_id
            && self.state == other.state
            && self.submitted_at == other.submitted_at
            && self.body == other.body
    }

    fn ordering_key(&self) -> (OffsetDateTime, u64) {
        (self.submitted_at, self.id)
    }

    fn is_actionable_candidate(&self, latest_approved: Option<(OffsetDateTime, u64)>) -> bool {
        matches!(
            self.state,
            SubmittedReviewState::Commented | SubmittedReviewState::ChangesRequested
        ) && latest_approved.is_none_or(|approved| self.ordering_key() > approved)
    }

    fn into_owner_review(self) -> OwnerReview {
        OwnerReview {
            id: self.id,
            body: self.body,
            submitted_at: self.submitted_at_utc,
            state: self.state.as_str().to_owned(),
            comments: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
enum ValidatedReviewRecord {
    Pending(PendingReviewRecord),
    Submitted(SubmittedReviewRecord),
}

impl ValidatedReviewRecord {
    fn id(&self) -> u64 {
        match self {
            Self::Pending(p) => p.id,
            Self::Submitted(s) => s.id,
        }
    }

    fn login_lower(&self) -> &str {
        match self {
            Self::Pending(p) => &p.login_lower,
            Self::Submitted(s) => &s.login_lower,
        }
    }

    fn matches_evidence(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Pending(a), Self::Pending(b)) => a == b,
            (Self::Submitted(a), Self::Submitted(b)) => a.matches_evidence(b),
            _ => false,
        }
    }

    fn parse_json(row: Value) -> AdapterResult<Self> {
        let Some(obj) = row.as_object() else {
            return Err(AdapterError::malformed("invalid owner review record"));
        };
        // Validate reviewer identity and all row evidence BEFORE non-owner or head filtering.
        let login = obj
            .get("user")
            .and_then(Value::as_object)
            .and_then(|u| u.get("login"))
            .and_then(Value::as_str)
            .filter(|s| is_valid_github_login(s))
            .ok_or_else(|| AdapterError::malformed("invalid owner review user login"))?;
        let id = obj
            .get("id")
            .and_then(Value::as_u64)
            .filter(|&id| id > 0)
            .ok_or_else(|| AdapterError::malformed("invalid owner review id"))?;
        let state = obj
            .get("state")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("invalid owner review state"))?;
        let body =
            optional_json_string(obj, "body", "invalid owner review body")?.unwrap_or_default();
        let login_lower = login.to_ascii_lowercase();
        let is_pending_draft =
            state == "PENDING" && matches!(obj.get("submitted_at"), None | Some(Value::Null));
        if is_pending_draft {
            Ok(Self::Pending(PendingReviewRecord::parse(
                id,
                login_lower,
                obj,
                body,
            )?))
        } else {
            Ok(Self::Submitted(SubmittedReviewRecord::parse_json(
                id,
                login_lower,
                obj,
                state,
                body,
            )?))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ValidatedInlineComment {
    id: u64,
    login_lower: String,
    review: Option<u64>,
    body: String,
    path: Option<String>,
    line: Option<i64>,
    side: Option<String>,
    original_line: Option<i64>,
}

impl ValidatedInlineComment {
    fn parse_json(row: Value) -> AdapterResult<Self> {
        let Some(obj) = row.as_object() else {
            return Err(AdapterError::malformed("invalid owner inline comment"));
        };
        let login = obj
            .get("user")
            .and_then(Value::as_object)
            .and_then(|u| u.get("login"))
            .and_then(Value::as_str)
            .filter(|s| is_valid_github_login(s))
            .ok_or_else(|| AdapterError::malformed("invalid owner inline comment user login"))?;
        let id = obj
            .get("id")
            .and_then(Value::as_u64)
            .filter(|&id| id > 0)
            .ok_or_else(|| AdapterError::malformed("invalid owner inline comment id"))?;
        let review = match obj.get("pull_request_review_id") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_u64().filter(|&rid| rid > 0).ok_or_else(|| {
                AdapterError::malformed("invalid owner inline comment review id")
            })?),
        };
        let body = optional_json_string(obj, "body", "invalid owner inline comment body")?
            .unwrap_or_default();
        let path = optional_json_string(obj, "path", "invalid owner inline comment path")?;
        let line = optional_json_i64(obj, "line", "invalid owner inline comment line")?;
        let side = optional_json_string(obj, "side", "invalid owner inline comment side")?;
        let original_line = optional_json_i64(
            obj,
            "original_line",
            "invalid owner inline comment original_line",
        )?;
        Ok(Self {
            id,
            login_lower: login.to_ascii_lowercase(),
            review,
            body,
            path,
            line,
            side,
            original_line,
        })
    }

    fn from_raw(raw: RawInlineComment) -> AdapterResult<Self> {
        if raw.id == 0 {
            return Err(AdapterError::malformed("invalid owner inline comment id"));
        }
        if raw.review == Some(0) {
            return Err(AdapterError::malformed(
                "invalid owner inline comment review id",
            ));
        }
        Ok(Self {
            id: raw.id,
            login_lower: String::new(),
            review: raw.review,
            body: raw.body.unwrap_or_default(),
            path: raw.path,
            line: raw.line,
            side: raw.side,
            original_line: raw.original_line,
        })
    }
}

fn latest_approved_review(
    reviews: &[SubmittedReviewRecord],
) -> Option<(OffsetDateTime, u64, String)> {
    reviews
        .iter()
        .filter(|r| r.state == SubmittedReviewState::Approved)
        .max_by_key(|r| r.ordering_key())
        .map(|r| (r.submitted_at, r.id, r.submitted_at_utc.clone()))
}

fn reduce_validated_owner_reviews(
    reviews: Vec<SubmittedReviewRecord>,
    latest_approved: Option<(OffsetDateTime, u64, String)>,
    comments: Vec<ValidatedInlineComment>,
    ignored_non_owner: usize,
) -> OwnerReviewSummary {
    let approved_key = latest_approved.as_ref().map(|(ts, id, _)| (*ts, *id));
    let approved_at = latest_approved.map(|(_, _, raw)| raw);

    let mut indexed: BTreeMap<u64, (OwnerReview, BTreeMap<u64, OwnerInlineComment>)> =
        BTreeMap::new();
    for review in reviews {
        if !review.is_actionable_candidate(approved_key) {
            continue;
        }
        indexed.insert(review.id, (review.into_owner_review(), BTreeMap::new()));
    }

    for item in comments {
        let Some(review_id) = item.review else {
            continue;
        };
        if item.body.trim().is_empty() {
            continue;
        }
        if let Some((_, comment_map)) = indexed.get_mut(&review_id) {
            comment_map.insert(
                item.id,
                OwnerInlineComment {
                    id: item.id,
                    body: item.body,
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
            // Always preserve unsuperseded `CHANGES_REQUESTED` reviews independently of display
            // body or inline comments so a bodyless blocking review can never appear clean.
            if review.state == SubmittedReviewState::ChangesRequested.as_str()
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
    }
}

/// Streaming page-by-page validator/accumulator for GitHub PR review pages.
///
/// Shared by both [`GhCliClient::owner_reviews`] and
/// [`crate::github_http::HttpGitHubClient::owner_reviews`] so CLI and HTTP transports validate
/// every review row and cross-page duplicate-ID invariant before following the next pagination
/// link, without buffering unvalidated pages in memory.
pub(crate) struct OwnerReviewsAccumulator {
    head_lower: String,
    owner_lower: String,
    seen_by_id: BTreeMap<u64, ValidatedReviewRecord>,
}

impl OwnerReviewsAccumulator {
    pub(crate) fn new(head: &str, owner: &str) -> AdapterResult<Self> {
        if !is_valid_github_login(owner) {
            return Err(AdapterError::malformed("invalid owner login"));
        }
        if !is_valid_commit_sha(head) {
            return Err(AdapterError::malformed("invalid head commit SHA"));
        }
        Ok(Self {
            head_lower: head.to_ascii_lowercase(),
            owner_lower: owner.to_ascii_lowercase(),
            seen_by_id: BTreeMap::new(),
        })
    }

    pub(crate) fn ingest_page(&mut self, rows: Vec<Value>) -> AdapterResult<()> {
        // Normalize and deduplicate ALL rows (owner and non-owner) across pages and commits
        // BEFORE filtering so conflicting duplicate IDs always fail closed on the offending page
        // while identical pagination overlaps count once.
        for row in rows {
            let record = ValidatedReviewRecord::parse_json(row)?;
            let id = record.id();
            if let Some(prev) = self.seen_by_id.get(&id) {
                if !prev.matches_evidence(&record) {
                    return Err(AdapterError::malformed(
                        "conflicting duplicate owner review id",
                    ));
                }
                continue;
            }
            self.seen_by_id.insert(id, record);
        }
        Ok(())
    }

    pub(crate) fn finish_reviews(self) -> ParsedOwnerReviews {
        let mut head_owner_reviews = Vec::new();
        let mut ignored_non_owner = 0usize;
        for record in self.seen_by_id.into_values() {
            if record.login_lower() != self.owner_lower {
                ignored_non_owner += 1;
                continue;
            }
            if let ValidatedReviewRecord::Submitted(submitted) = record {
                if submitted.commit_id == self.head_lower {
                    head_owner_reviews.push(submitted);
                }
            }
        }

        let latest_approved = latest_approved_review(&head_owner_reviews);
        ParsedOwnerReviews {
            owner_lower: self.owner_lower,
            head_owner_reviews,
            latest_approved,
            ignored_non_owner,
            seen_comments_by_id: BTreeMap::new(),
        }
    }
}

/// Validated owner review rows awaiting optional page-by-page inline-comment ingestion and final
/// reduction.
pub(crate) struct ParsedOwnerReviews {
    owner_lower: String,
    head_owner_reviews: Vec<SubmittedReviewRecord>,
    latest_approved: Option<(OffsetDateTime, u64, String)>,
    ignored_non_owner: usize,
    seen_comments_by_id: BTreeMap<u64, ValidatedInlineComment>,
}

impl ParsedOwnerReviews {
    pub(crate) fn needs_inline_comments(&self) -> bool {
        let approved_key = self.latest_approved.as_ref().map(|(ts, id, _)| (*ts, *id));
        self.head_owner_reviews
            .iter()
            .any(|r| r.is_actionable_candidate(approved_key))
    }

    pub(crate) fn ingest_comment_page(&mut self, rows: Vec<Value>) -> AdapterResult<()> {
        for row in rows {
            let comment = ValidatedInlineComment::parse_json(row)?;
            insert_validated_inline_comment(&mut self.seen_comments_by_id, comment)?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> OwnerReviewSummary {
        let mut owner_comments = Vec::new();
        let mut ignored_comments = 0usize;
        for comment in self.seen_comments_by_id.into_values() {
            if comment.login_lower != self.owner_lower {
                ignored_comments += 1;
                continue;
            }
            owner_comments.push(comment);
        }

        reduce_validated_owner_reviews(
            self.head_owner_reviews,
            self.latest_approved,
            owner_comments,
            self.ignored_non_owner + ignored_comments,
        )
    }
}

fn insert_validated_inline_comment(
    seen_by_id: &mut BTreeMap<u64, ValidatedInlineComment>,
    comment: ValidatedInlineComment,
) -> AdapterResult<()> {
    if let Some(prev) = seen_by_id.get(&comment.id) {
        if prev != &comment {
            return Err(AdapterError::malformed(
                "conflicting duplicate owner inline comment id",
            ));
        }
        return Ok(());
    }
    seen_by_id.insert(comment.id, comment);
    Ok(())
}

/// Reduce raw owner reviews + inline comments, letting a later `APPROVED`
/// review on the same commit supersede older `CHANGES_REQUESTED`/`COMMENTED`.
///
/// Fails closed with [`AdapterError::Malformed`] on invalid IDs, non-canonical states,
/// unparseable timestamps, or conflicting duplicate review/comment IDs while tolerating
/// identical pagination overlaps and preserving bodyless unsuperseded `CHANGES_REQUESTED`
/// reviews independently of display content.
pub fn reduce_owner_reviews(
    reviews: Vec<RawOwnerReview>,
    comments: Vec<RawInlineComment>,
    ignored_non_owner: usize,
) -> AdapterResult<OwnerReviewSummary> {
    let mut seen_reviews: BTreeMap<u64, SubmittedReviewRecord> = BTreeMap::new();
    for review in reviews {
        let record = SubmittedReviewRecord::from_raw(review)?;
        if let Some(prev) = seen_reviews.get(&record.id) {
            if !prev.matches_evidence(&record) {
                return Err(AdapterError::malformed(
                    "conflicting duplicate owner review id",
                ));
            }
            continue;
        }
        seen_reviews.insert(record.id, record);
    }

    let validated_reviews: Vec<SubmittedReviewRecord> = seen_reviews.into_values().collect();
    let latest_approved = latest_approved_review(&validated_reviews);
    let mut seen_comments: BTreeMap<u64, ValidatedInlineComment> = BTreeMap::new();
    for comment in comments {
        insert_validated_inline_comment(
            &mut seen_comments,
            ValidatedInlineComment::from_raw(comment)?,
        )?;
    }

    Ok(reduce_validated_owner_reviews(
        validated_reviews,
        latest_approved,
        seen_comments.into_values().collect(),
        ignored_non_owner,
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ValidatedExternalReview {
    Pending(PendingExternalReview),
    Submitted(SubmittedExternalReview),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingExternalReview {
    id: u64,
    login_lower: String,
    commit_id: Option<String>,
    body: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SubmittedExternalReview {
    id: u64,
    login_lower: String,
    state: SubmittedReviewState,
    commit_id: String,
    submitted_at_utc: String,
    updated_at_utc: String,
    body: String,
}

impl ValidatedExternalReview {
    fn id(&self) -> u64 {
        match self {
            Self::Pending(r) => r.id,
            Self::Submitted(r) => r.id,
        }
    }

    fn parse_json(row: Value) -> AdapterResult<Self> {
        let Some(obj) = row.as_object() else {
            return Err(AdapterError::malformed("invalid external review record"));
        };
        let login = obj
            .get("user")
            .and_then(Value::as_object)
            .and_then(|u| u.get("login"))
            .and_then(Value::as_str)
            .filter(|s| is_valid_github_login(s))
            .ok_or_else(|| AdapterError::malformed("invalid external review user login"))?;
        let id = obj
            .get("id")
            .and_then(Value::as_u64)
            .filter(|&id| id > 0)
            .ok_or_else(|| AdapterError::malformed("invalid external review id"))?;
        let state_raw = obj
            .get("state")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("invalid external review state"))?;
        let body =
            optional_json_string(obj, "body", "invalid external review body")?.unwrap_or_default();
        let login_lower = login.to_ascii_lowercase();
        let is_pending_draft =
            state_raw == "PENDING" && matches!(obj.get("submitted_at"), None | Some(Value::Null));
        if is_pending_draft {
            let commit_id = match obj.get("commit_id") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if is_valid_commit_sha(s) => Some(s.to_ascii_lowercase()),
                _ => return Err(AdapterError::malformed("invalid external review commit_id")),
            };
            return Ok(Self::Pending(PendingExternalReview {
                id,
                login_lower,
                commit_id,
                body,
            }));
        }
        let state = SubmittedReviewState::parse(state_raw)
            .map_err(|_| AdapterError::malformed("invalid external review state"))?;
        let commit_id = obj
            .get("commit_id")
            .and_then(Value::as_str)
            .filter(|s| is_valid_commit_sha(s))
            .ok_or_else(|| AdapterError::malformed("invalid external review commit_id"))?
            .to_ascii_lowercase();
        let submitted_raw = obj
            .get("submitted_at")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::malformed("invalid external review submitted_at"))?;
        let submitted_at = parse_rfc3339_utc(submitted_raw)
            .map_err(|_| AdapterError::malformed("invalid external review submitted_at"))?;
        let submitted_at_utc = format_canonical_utc_rfc3339(submitted_at)?;
        let updated_at_utc = match obj.get("updated_at") {
            None | Some(Value::Null) => submitted_at_utc.clone(),
            Some(Value::String(s)) if !s.is_empty() => {
                let ts = parse_rfc3339_utc(s)
                    .map_err(|_| AdapterError::malformed("invalid external review updated_at"))?;
                format_canonical_utc_rfc3339(ts)?
            }
            _ => {
                return Err(AdapterError::malformed(
                    "invalid external review updated_at",
                ))
            }
        };
        Ok(Self::Submitted(SubmittedExternalReview {
            id,
            login_lower,
            state,
            commit_id,
            submitted_at_utc,
            updated_at_utc,
            body,
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ValidatedExternalInlineComment {
    id: u64,
    login_lower: String,
    review_id: Option<u64>,
    commit_id: Option<String>,
    created_at_utc: String,
    updated_at_utc: String,
    body: String,
    path: Option<String>,
    line: Option<i64>,
    original_line: Option<i64>,
}

impl ValidatedExternalInlineComment {
    fn parse_json(row: Value) -> AdapterResult<Self> {
        let Some(obj) = row.as_object() else {
            return Err(AdapterError::malformed("invalid external inline comment"));
        };
        let login = obj
            .get("user")
            .and_then(Value::as_object)
            .and_then(|u| u.get("login"))
            .and_then(Value::as_str)
            .filter(|s| is_valid_github_login(s))
            .ok_or_else(|| AdapterError::malformed("invalid external inline comment user login"))?;
        let id = obj
            .get("id")
            .and_then(Value::as_u64)
            .filter(|&id| id > 0)
            .ok_or_else(|| AdapterError::malformed("invalid external inline comment id"))?;
        let review_id = match obj.get("pull_request_review_id") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_u64().filter(|&rid| rid > 0).ok_or_else(|| {
                AdapterError::malformed("invalid external inline comment review id")
            })?),
        };
        let commit_id = match obj.get("commit_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if is_valid_commit_sha(s) => Some(s.to_ascii_lowercase()),
            _ => {
                return Err(AdapterError::malformed(
                    "invalid external inline comment commit_id",
                ));
            }
        };
        let created_raw = obj
            .get("created_at")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::malformed("invalid external inline comment created_at"))?;
        let created_at = parse_rfc3339_utc(created_raw)
            .map_err(|_| AdapterError::malformed("invalid external inline comment created_at"))?;
        let created_at_utc = format_canonical_utc_rfc3339(created_at)?;
        let updated_at_utc = match obj.get("updated_at") {
            None | Some(Value::Null) => created_at_utc.clone(),
            Some(Value::String(s)) if !s.is_empty() => {
                let ts = parse_rfc3339_utc(s).map_err(|_| {
                    AdapterError::malformed("invalid external inline comment updated_at")
                })?;
                format_canonical_utc_rfc3339(ts)?
            }
            _ => {
                return Err(AdapterError::malformed(
                    "invalid external inline comment updated_at",
                ));
            }
        };
        let body = required_comment_body(obj)?;
        let path = optional_json_string(obj, "path", "invalid external inline comment path")?;
        let line = optional_json_i64(obj, "line", "invalid external inline comment line")?;
        let original_line = optional_json_i64(
            obj,
            "original_line",
            "invalid external inline comment original_line",
        )?;
        Ok(Self {
            id,
            login_lower: login.to_ascii_lowercase(),
            review_id,
            commit_id,
            created_at_utc,
            updated_at_utc,
            body,
            path,
            line,
            original_line,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ValidatedConversationComment {
    id: u64,
    login_lower: String,
    created_at_utc: String,
    updated_at_utc: String,
    body: String,
}

impl ValidatedConversationComment {
    fn parse_json(row: Value) -> AdapterResult<Self> {
        let Some(obj) = row.as_object() else {
            return Err(AdapterError::malformed(
                "invalid external conversation comment",
            ));
        };
        let login = obj
            .get("user")
            .and_then(Value::as_object)
            .and_then(|u| u.get("login"))
            .and_then(Value::as_str)
            .filter(|s| is_valid_github_login(s))
            .ok_or_else(|| {
                AdapterError::malformed("invalid external conversation comment user login")
            })?;
        let id = obj
            .get("id")
            .and_then(Value::as_u64)
            .filter(|&id| id > 0)
            .ok_or_else(|| AdapterError::malformed("invalid external conversation comment id"))?;
        let created_raw = obj
            .get("created_at")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AdapterError::malformed("invalid external conversation comment created_at")
            })?;
        let created_at = parse_rfc3339_utc(created_raw).map_err(|_| {
            AdapterError::malformed("invalid external conversation comment created_at")
        })?;
        let created_at_utc = format_canonical_utc_rfc3339(created_at)?;
        let updated_at_utc = match obj.get("updated_at") {
            None | Some(Value::Null) => created_at_utc.clone(),
            Some(Value::String(s)) if !s.is_empty() => {
                let ts = parse_rfc3339_utc(s).map_err(|_| {
                    AdapterError::malformed("invalid external conversation comment updated_at")
                })?;
                format_canonical_utc_rfc3339(ts)?
            }
            _ => {
                return Err(AdapterError::malformed(
                    "invalid external conversation comment updated_at",
                ));
            }
        };
        let body = required_comment_body(obj)?;
        Ok(Self {
            id,
            login_lower: login.to_ascii_lowercase(),
            created_at_utc,
            updated_at_utc,
            body,
        })
    }
}

/// Streaming page-by-page validator and deduplicator for external PR feedback
/// shared identically by [`GhCliClient`] and [`crate::github_http::HttpGitHubClient`].
pub(crate) struct ExternalFeedbackAccumulator {
    repository: String,
    pr_number: u64,
    head_lower: String,
    trusted_logins_lower: BTreeSet<String>,
    reviews_by_id: BTreeMap<u64, ValidatedExternalReview>,
    inline_by_id: BTreeMap<u64, ValidatedExternalInlineComment>,
    conversation_by_id: BTreeMap<u64, ValidatedConversationComment>,
}

impl ExternalFeedbackAccumulator {
    pub(crate) fn new(
        repository: &str,
        pr_number: u64,
        head: &str,
        trusted_logins: &[String],
    ) -> AdapterResult<Self> {
        let repo = validate_repo_slug(repository)?;
        if pr_number == 0 {
            return Err(AdapterError::malformed("invalid PR number"));
        }
        if !is_valid_commit_sha(head) {
            return Err(AdapterError::malformed("invalid head commit SHA"));
        }
        let mut trusted = BTreeSet::new();
        for login in trusted_logins {
            if !is_valid_github_login(login) {
                return Err(AdapterError::malformed("invalid trusted GitHub login"));
            }
            trusted.insert(login.to_ascii_lowercase());
        }
        Ok(Self {
            repository: repo,
            pr_number,
            head_lower: head.to_ascii_lowercase(),
            trusted_logins_lower: trusted,
            reviews_by_id: BTreeMap::new(),
            inline_by_id: BTreeMap::new(),
            conversation_by_id: BTreeMap::new(),
        })
    }

    pub(crate) fn ingest_reviews_page(&mut self, rows: Vec<Value>) -> AdapterResult<()> {
        for row in rows {
            let record = ValidatedExternalReview::parse_json(row)?;
            if let Some(prev) = self.reviews_by_id.get(&record.id()) {
                if prev != &record {
                    return Err(AdapterError::malformed(
                        "conflicting duplicate external review id",
                    ));
                }
                continue;
            }
            self.reviews_by_id.insert(record.id(), record);
        }
        Ok(())
    }

    pub(crate) fn ingest_inline_comments_page(&mut self, rows: Vec<Value>) -> AdapterResult<()> {
        for row in rows {
            let comment = ValidatedExternalInlineComment::parse_json(row)?;
            if let Some(prev) = self.inline_by_id.get(&comment.id) {
                if prev != &comment {
                    return Err(AdapterError::malformed(
                        "conflicting duplicate external inline comment id",
                    ));
                }
                continue;
            }
            self.inline_by_id.insert(comment.id, comment);
        }
        Ok(())
    }

    pub(crate) fn ingest_conversation_comments_page(
        &mut self,
        rows: Vec<Value>,
    ) -> AdapterResult<()> {
        for row in rows {
            let comment = ValidatedConversationComment::parse_json(row)?;
            if let Some(prev) = self.conversation_by_id.get(&comment.id) {
                if prev != &comment {
                    return Err(AdapterError::malformed(
                        "conflicting duplicate external conversation comment id",
                    ));
                }
                continue;
            }
            self.conversation_by_id.insert(comment.id, comment);
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> AdapterResult<ExternalPrFeedbackSnapshot> {
        let mut review_commits: BTreeMap<u64, String> = BTreeMap::new();
        let mut items: Vec<ExternalFeedbackItem> = Vec::new();
        let mut ignored_trusted_count = 0usize;

        for (id, review) in self.reviews_by_id {
            let (login, commit) = match &review {
                ValidatedExternalReview::Pending(r) => (&r.login_lower, r.commit_id.as_ref()),
                ValidatedExternalReview::Submitted(r) => (&r.login_lower, Some(&r.commit_id)),
            };
            // Inline comments may rely on the parent commit even when the
            // review body itself is excluded from the snapshot.
            if let Some(commit) = commit {
                review_commits.insert(id, commit.clone());
            }
            if self.trusted_logins_lower.contains(login) {
                ignored_trusted_count += 1;
                continue;
            }
            let ValidatedExternalReview::Submitted(review) = review else {
                continue;
            };
            let ext_state = match review.state {
                SubmittedReviewState::Approved => ExternalReviewState::Approved,
                SubmittedReviewState::ChangesRequested => ExternalReviewState::ChangesRequested,
                SubmittedReviewState::Commented => ExternalReviewState::Commented,
                SubmittedReviewState::Dismissed => continue,
            };
            // Always capture CHANGES_REQUESTED even if bodyless; capture COMMENTED and
            // APPROVED review bodies when non-empty.
            if ext_state != ExternalReviewState::ChangesRequested && review.body.trim().is_empty() {
                continue;
            }
            let commit_id = review.commit_id;
            let created_at = review.submitted_at_utc;
            let updated_at = review.updated_at_utc;
            let head_binding = FeedbackHeadBinding::ExactCommit { commit_id };
            let version_digest = ExternalFeedbackItem::compute_version_digest(
                ExternalFeedbackSourceKind::ReviewBody,
                review.id,
                None,
                &review.login_lower,
                Some(ext_state),
                &head_binding,
                &created_at,
                &updated_at,
                None,
                None,
                None,
                &review.body,
            );
            let (body, body_truncated) =
                truncate_utf8_bytes(&review.body, MAX_EXTERNAL_FEEDBACK_BODY_BYTES);
            items.push(ExternalFeedbackItem {
                kind: ExternalFeedbackSourceKind::ReviewBody,
                id: review.id,
                review_id: None,
                author: review.login_lower,
                state: Some(ext_state),
                head_binding,
                created_at,
                updated_at,
                body,
                body_truncated,
                path: None,
                line: None,
                original_line: None,
                version_digest,
            });
            if items.len() > MAX_EXTERNAL_FEEDBACK_ITEMS {
                return Err(AdapterError::malformed(
                    "external PR feedback exceeded maximum item bound (incomplete evidence)",
                ));
            }
        }

        for comment in self.inline_by_id.into_values() {
            if self.trusted_logins_lower.contains(&comment.login_lower) {
                ignored_trusted_count += 1;
                continue;
            }
            let commit_id = comment.commit_id.or_else(|| {
                comment
                    .review_id
                    .and_then(|rid| review_commits.get(&rid).cloned())
            });
            let head_binding = match commit_id {
                Some(commit_id) => FeedbackHeadBinding::ExactCommit { commit_id },
                None => FeedbackHeadBinding::Unpinned,
            };
            let version_digest = ExternalFeedbackItem::compute_version_digest(
                ExternalFeedbackSourceKind::InlineReviewComment,
                comment.id,
                comment.review_id,
                &comment.login_lower,
                None,
                &head_binding,
                &comment.created_at_utc,
                &comment.updated_at_utc,
                comment.path.as_deref(),
                comment.line,
                comment.original_line,
                &comment.body,
            );
            let (body, body_truncated) =
                truncate_utf8_bytes(&comment.body, MAX_EXTERNAL_FEEDBACK_BODY_BYTES);
            items.push(ExternalFeedbackItem {
                kind: ExternalFeedbackSourceKind::InlineReviewComment,
                id: comment.id,
                review_id: comment.review_id,
                author: comment.login_lower,
                state: None,
                head_binding,
                created_at: comment.created_at_utc,
                updated_at: comment.updated_at_utc,
                body,
                body_truncated,
                path: comment.path,
                line: comment.line,
                original_line: comment.original_line,
                version_digest,
            });
            if items.len() > MAX_EXTERNAL_FEEDBACK_ITEMS {
                return Err(AdapterError::malformed(
                    "external PR feedback exceeded maximum item bound (incomplete evidence)",
                ));
            }
        }

        for comment in self.conversation_by_id.into_values() {
            if self.trusted_logins_lower.contains(&comment.login_lower) {
                ignored_trusted_count += 1;
                continue;
            }
            let head_binding = FeedbackHeadBinding::Unpinned;
            let version_digest = ExternalFeedbackItem::compute_version_digest(
                ExternalFeedbackSourceKind::ConversationComment,
                comment.id,
                None,
                &comment.login_lower,
                None,
                &head_binding,
                &comment.created_at_utc,
                &comment.updated_at_utc,
                None,
                None,
                None,
                &comment.body,
            );
            let (body, body_truncated) =
                truncate_utf8_bytes(&comment.body, MAX_EXTERNAL_FEEDBACK_BODY_BYTES);
            items.push(ExternalFeedbackItem {
                kind: ExternalFeedbackSourceKind::ConversationComment,
                id: comment.id,
                review_id: None,
                author: comment.login_lower,
                state: None,
                head_binding,
                created_at: comment.created_at_utc,
                updated_at: comment.updated_at_utc,
                body,
                body_truncated,
                path: None,
                line: None,
                original_line: None,
                version_digest,
            });
            if items.len() > MAX_EXTERNAL_FEEDBACK_ITEMS {
                return Err(AdapterError::malformed(
                    "external PR feedback exceeded maximum item bound (incomplete evidence)",
                ));
            }
        }

        ExternalPrFeedbackSnapshot::new(
            &self.repository,
            self.pr_number,
            &self.head_lower,
            items,
            ignored_trusted_count,
        )
    }
}

mod commit_checks;
pub(crate) use commit_checks::read_commit_checks;

/// Decode the original bytes before any transport or reducer can collapse duplicate keys.
pub(crate) fn parse_strict_json_page(bytes: &[u8]) -> AdapterResult<Value> {
    let raw = std::str::from_utf8(bytes)
        .map_err(|_| AdapterError::malformed("Invalid UTF-8 JSON response body from GitHub"))?;
    parse_json_no_duplicate_keys(raw)
        .map_err(|_| AdapterError::malformed("Invalid JSON response from GitHub"))
}

pub(crate) fn page_array(page: Value) -> AdapterResult<Vec<Value>> {
    let Value::Array(arr) = page else {
        return Err(AdapterError::malformed(
            "GitHub paginated endpoint returned non-array",
        ));
    };
    Ok(arr)
}

/// Validate a `<owner>/<repo>` slug and return the original segments plus canonical [`RepoPath`].
pub(crate) fn parse_repo_slug(repository: &str) -> AdapterResult<(&str, &str, RepoPath)> {
    let repo_path = RepoPath::parse(repository)
        .filter(|path| !path.has_dot_segment())
        .ok_or_else(|| AdapterError::refused(None, "Invalid repository slug"))?;
    let (owner, repo) = repository
        .split_once('/')
        .ok_or_else(|| AdapterError::refused(None, "Invalid repository slug"))?;
    Ok((owner, repo, repo_path))
}

/// Validate a pull request number for GitHub GraphQL `$number: Int!` variables.
pub(crate) fn validate_graphql_pr_number(number: u64) -> AdapterResult<()> {
    if number == 0 || number > i32::MAX as u64 {
        return Err(AdapterError::malformed("Invalid pull request number"));
    }
    Ok(())
}

/// Validate a parsed GitHub GraphQL response envelope, rejecting any non-empty or
/// malformed `errors` payload (including partial errors alongside `data`) as well
/// as missing or non-object `data`.
pub(crate) fn validate_graphql_envelope(body: &Value) -> AdapterResult<()> {
    let obj = body
        .as_object()
        .ok_or_else(|| AdapterError::malformed("GitHub GraphQL response is not an object"))?;
    if let Some(errors) = obj.get("errors") {
        match errors {
            Value::Null => {}
            Value::Array(items) if items.is_empty() => {}
            Value::Array(items) => {
                let msg = items
                    .iter()
                    .filter_map(|e| e.get("message").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("; ");
                let scrubbed: String = scrub_secrets(&msg).chars().take(300).collect();
                let detail = if scrubbed.trim().is_empty() {
                    "GitHub GraphQL returned errors".to_owned()
                } else {
                    format!("GitHub GraphQL error: {scrubbed}")
                };
                return Err(AdapterError::refused(None, detail));
            }
            _ => {
                return Err(AdapterError::malformed(
                    "Invalid GraphQL errors field from GitHub",
                ));
            }
        }
    }
    if !obj.get("data").is_some_and(Value::is_object) {
        return Err(AdapterError::malformed(
            "Missing data object in GraphQL response",
        ));
    }
    Ok(())
}

/// Decode a strict UTF-8 GraphQL JSON response object while rejecting duplicate
/// object keys and any present GraphQL `errors` payload (including partial errors
/// alongside `data`).
pub(crate) fn parse_strict_graphql_response_bytes(bytes: &[u8]) -> AdapterResult<Value> {
    let raw = std::str::from_utf8(bytes)
        .map_err(|_| AdapterError::malformed("Invalid UTF-8 GraphQL response from GitHub"))?;
    let body = parse_json_no_duplicate_keys(raw)
        .map_err(|_| AdapterError::malformed("Invalid GraphQL JSON from GitHub"))?;
    validate_graphql_envelope(&body)?;
    Ok(body)
}

fn optional_positive_u64(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    err_msg: &str,
) -> AdapterResult<Option<u64>> {
    match obj.get(key) {
        Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .filter(|&id| id > 0)
            .map(Some)
            .ok_or_else(|| AdapterError::malformed(err_msg)),
        None => Err(AdapterError::malformed(err_msg)),
    }
}

/// Validated `CheckRun` node retained across pages before optional/non-Actions filtering
/// so duplicate `databaseId` entries with conflicting evidence fail closed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ValidatedCheckRun {
    database_id: u64,
    is_required: bool,
    app_id: Option<u64>,
    name: String,
    status: String,
    conclusion: Option<String>,
    completed_at: Option<String>,
    details_url: Option<String>,
    workflow_run_id: Option<u64>,
    run_attempt: Option<u64>,
}

impl ValidatedCheckRun {
    fn parse(obj: &serde_json::Map<String, Value>) -> AdapterResult<Self> {
        let database_id = obj
            .get("databaseId")
            .and_then(Value::as_u64)
            .filter(|&id| id > 0)
            .ok_or_else(|| AdapterError::malformed("Missing or invalid CheckRun databaseId"))?;
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| AdapterError::malformed("Missing or blank CheckRun name"))?
            .to_owned();
        let is_required = obj
            .get("isRequired")
            .and_then(Value::as_bool)
            .ok_or_else(|| AdapterError::malformed("Missing or invalid CheckRun isRequired"))?;
        let suite = obj
            .get("checkSuite")
            .and_then(Value::as_object)
            .ok_or_else(|| AdapterError::malformed("Missing or invalid CheckRun checkSuite"))?;
        let app_id = match suite.get("app") {
            Some(Value::Null) if !is_required => None,
            Some(Value::Null) => {
                return Err(AdapterError::malformed(
                    "Missing checkSuite.app on required CheckRun",
                ));
            }
            Some(Value::Object(app)) => {
                let id = app
                    .get("databaseId")
                    .and_then(Value::as_u64)
                    .filter(|&id| id > 0)
                    .ok_or_else(|| {
                        AdapterError::malformed("Missing or invalid checkSuite.app.databaseId")
                    })?;
                Some(id)
            }
            _ => {
                return Err(AdapterError::malformed(
                    "Missing or invalid checkSuite.app on CheckRun",
                ));
            }
        };
        let (workflow_run_id, run_attempt) = match suite.get("workflowRun") {
            Some(Value::Null) => (None, None),
            Some(Value::Object(wr)) => (
                optional_positive_u64(
                    wr,
                    "databaseId",
                    "Missing or invalid checkSuite.workflowRun.databaseId",
                )?,
                optional_positive_u64(
                    wr,
                    "runAttempt",
                    "Missing or invalid checkSuite.workflowRun.runAttempt",
                )?,
            ),
            _ => {
                return Err(AdapterError::malformed(
                    "Missing or invalid checkSuite.workflowRun on CheckRun",
                ));
            }
        };
        let is_required_actions = is_required && app_id == Some(ACTIONS_APP_ID);
        let status = obj
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("Missing or invalid CheckRun status"))?;
        let (conclusion, completed_at) = match status {
            "COMPLETED" => {
                let c = obj
                    .get("conclusion")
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
                            "Missing or invalid conclusion on completed CheckRun",
                        )
                    })?;
                let completed = match obj.get("completedAt") {
                    Some(Value::String(raw)) => {
                        let utc = parse_rfc3339_utc(raw).map_err(|_| {
                            AdapterError::malformed("Invalid CheckRun completedAt timestamp")
                        })?;
                        let canonical = utc.format(&Rfc3339).map_err(|_| {
                            AdapterError::malformed("Invalid CheckRun completedAt timestamp")
                        })?;
                        Some(canonical)
                    }
                    Some(Value::Null) if !is_required_actions => None,
                    Some(Value::Null) => {
                        return Err(AdapterError::malformed(
                            "Missing completedAt on completed required CheckRun",
                        ));
                    }
                    _ => {
                        return Err(AdapterError::malformed(
                            "Missing or invalid CheckRun completedAt",
                        ));
                    }
                };
                (Some(c.to_owned()), completed)
            }
            "QUEUED" | "IN_PROGRESS" | "WAITING" | "PENDING" | "REQUESTED" => {
                if obj.get("conclusion") != Some(&Value::Null) {
                    return Err(AdapterError::malformed(
                        "Nonterminal CheckRun must have explicit null conclusion",
                    ));
                }
                if obj.get("completedAt") != Some(&Value::Null) {
                    return Err(AdapterError::malformed(
                        "Nonterminal CheckRun must have explicit null completedAt",
                    ));
                }
                (None, None)
            }
            _ => {
                return Err(AdapterError::malformed("Unrecognized CheckRun status"));
            }
        };
        let details_url = match obj.get("detailsUrl") {
            Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            _ => {
                return Err(AdapterError::malformed(
                    "Missing or invalid CheckRun detailsUrl",
                ));
            }
        };
        Ok(Self {
            database_id,
            is_required,
            app_id,
            name,
            status: status.to_owned(),
            conclusion,
            completed_at,
            details_url,
            workflow_run_id,
            run_attempt,
        })
    }

    fn into_required_actions_summary(self) -> Option<CheckRunSummary> {
        if !self.is_required || self.app_id != Some(ACTIONS_APP_ID) {
            return None;
        }
        Some(CheckRunSummary {
            database_id: self.database_id,
            name: self.name,
            status: self.status,
            conclusion: self.conclusion,
            completed_at: self.completed_at,
            details_url: self.details_url.unwrap_or_default(),
            workflow_run_id: self.workflow_run_id,
            run_attempt: self.run_attempt,
        })
    }
}

/// Control step returned by [`RequiredCiAccumulator::ingest_page`].
pub(crate) enum RequiredCiPageStep {
    NextPage(String),
    Done,
}

/// Streaming per-page validator and reducer shared by CLI and HTTP `required_ci_checks`.
///
/// Validates repository identity, PR number, state, head SHA, commit OID, pagination
/// cursors, page cap, and every `CheckRun` node (including duplicate-ID conflict detection
/// before optional/non-Actions filtering) on every page before advancing.
pub(crate) struct RequiredCiAccumulator {
    owner: String,
    repo: String,
    expected_repo: RepoPath,
    number: u64,
    expected_head_lower: String,
    pages_seen: usize,
    finished: bool,
    seen_cursors: BTreeSet<String>,
    seen_by_id: BTreeMap<u64, ValidatedCheckRun>,
}

impl RequiredCiAccumulator {
    pub(crate) fn new(repository: &str, number: u64, head: &str) -> AdapterResult<Self> {
        let (owner, repo, expected_repo) = parse_repo_slug(repository)?;
        validate_graphql_pr_number(number)?;
        if !is_valid_commit_sha(head) {
            return Err(AdapterError::malformed("Invalid pull request head SHA"));
        }
        Ok(Self {
            owner: owner.to_owned(),
            repo: repo.to_owned(),
            expected_repo,
            number,
            expected_head_lower: head.to_ascii_lowercase(),
            pages_seen: 0,
            finished: false,
            seen_cursors: BTreeSet::new(),
            seen_by_id: BTreeMap::new(),
        })
    }

    pub(crate) fn owner_and_repo(&self) -> (&str, &str) {
        (&self.owner, &self.repo)
    }

    pub(crate) fn ingest_page(&mut self, page: &Value) -> AdapterResult<RequiredCiPageStep> {
        if self.finished {
            return Err(AdapterError::malformed(
                "Unexpected page after completed GitHub check pagination",
            ));
        }
        if self.pages_seen >= MAX_PAGINATION_PAGES {
            return Err(AdapterError::malformed(
                "GitHub check pagination exceeded page cap",
            ));
        }
        validate_graphql_envelope(page)?;

        let repo_obj = page
            .pointer("/data/repository")
            .and_then(Value::as_object)
            .ok_or_else(|| AdapterError::malformed("Missing repository in GraphQL response"))?;
        let remote_repo = repo_obj
            .get("nameWithOwner")
            .and_then(Value::as_str)
            .and_then(RepoPath::parse)
            .filter(|path| !path.has_dot_segment())
            .ok_or_else(|| {
                AdapterError::malformed("Missing or invalid repository nameWithOwner")
            })?;
        if remote_repo != self.expected_repo {
            return Err(AdapterError::malformed(
                "GitHub returned another repository",
            ));
        }

        let pr = repo_obj
            .get("pullRequest")
            .and_then(Value::as_object)
            .ok_or_else(|| AdapterError::malformed("Missing pullRequest in GraphQL response"))?;
        let remote_number = pr
            .get("number")
            .and_then(Value::as_u64)
            .ok_or_else(|| AdapterError::malformed("Missing pullRequest number"))?;
        if remote_number != self.number {
            return Err(AdapterError::malformed(
                "GitHub returned another pull request",
            ));
        }

        let state = pr
            .get("state")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("Missing pullRequest state"))?;
        match state {
            "OPEN" => {}
            "CLOSED" | "MERGED" => {
                return Err(AdapterError::conflict(None, "PR is no longer open"));
            }
            _ => {
                return Err(AdapterError::malformed(
                    "Invalid pullRequest state in GraphQL response",
                ));
            }
        }

        let head_ref_oid = pr
            .get("headRefOid")
            .and_then(Value::as_str)
            .filter(|sha| is_valid_commit_sha(sha))
            .ok_or_else(|| AdapterError::malformed("Missing or invalid pullRequest headRefOid"))?;
        if !head_ref_oid.eq_ignore_ascii_case(&self.expected_head_lower) {
            return Err(AdapterError::conflict(
                None,
                "PR head changed while reading required CI checks",
            ));
        }

        let commit_nodes = pr
            .get("commits")
            .and_then(Value::as_object)
            .and_then(|c| c.get("nodes"))
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::malformed("PR commit unavailable"))?;
        if commit_nodes.len() != 1 {
            return Err(AdapterError::malformed("PR commit unavailable"));
        }
        let commit = commit_nodes[0]
            .as_object()
            .and_then(|n| n.get("commit"))
            .and_then(Value::as_object)
            .ok_or_else(|| AdapterError::malformed("PR commit unavailable"))?;
        let commit_oid = commit
            .get("oid")
            .and_then(Value::as_str)
            .filter(|sha| is_valid_commit_sha(sha))
            .ok_or_else(|| AdapterError::malformed("Missing or invalid commit oid"))?;
        if !commit_oid.eq_ignore_ascii_case(&self.expected_head_lower) {
            return Err(AdapterError::conflict(
                None,
                "PR check results are still changing",
            ));
        }

        let rollup = match commit.get("statusCheckRollup") {
            Some(Value::Null) if self.pages_seen == 0 => {
                self.pages_seen += 1;
                self.finished = true;
                return Ok(RequiredCiPageStep::Done);
            }
            Some(Value::Null) => {
                return Err(AdapterError::conflict(
                    None,
                    "PR check results changed during pagination",
                ));
            }
            Some(Value::Object(obj)) => obj,
            _ => {
                return Err(AdapterError::malformed(
                    "Missing or invalid statusCheckRollup",
                ));
            }
        };

        let contexts = rollup
            .get("contexts")
            .and_then(Value::as_object)
            .ok_or_else(|| AdapterError::malformed("Missing statusCheckRollup contexts"))?;
        let nodes = contexts
            .get("nodes")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::malformed("Missing statusCheckRollup nodes"))?;
        let page_info = contexts
            .get("pageInfo")
            .and_then(Value::as_object)
            .ok_or_else(|| AdapterError::malformed("Missing statusCheckRollup pageInfo"))?;

        for node in nodes {
            let obj = node
                .as_object()
                .ok_or_else(|| AdapterError::malformed("Malformed GitHub check context node"))?;
            match obj.get("__typename").and_then(Value::as_str) {
                Some("StatusContext") => {}
                Some("CheckRun") => {
                    let parsed = ValidatedCheckRun::parse(obj)?;
                    if let Some(existing) = self.seen_by_id.get(&parsed.database_id) {
                        if existing != &parsed {
                            return Err(AdapterError::malformed(
                                "Conflicting duplicate check run databaseId",
                            ));
                        }
                    } else {
                        self.seen_by_id.insert(parsed.database_id, parsed);
                    }
                }
                _ => {
                    return Err(AdapterError::malformed(
                        "Malformed or unrecognized statusCheckRollup context node",
                    ));
                }
            }
        }

        let has_next = page_info
            .get("hasNextPage")
            .and_then(Value::as_bool)
            .ok_or_else(|| {
                AdapterError::malformed("Missing or invalid GitHub check pagination hasNextPage")
            })?;
        self.pages_seen += 1;

        if !has_next {
            match page_info.get("endCursor") {
                None | Some(Value::Null) | Some(Value::String(_)) => {
                    self.finished = true;
                    return Ok(RequiredCiPageStep::Done);
                }
                Some(_) => {
                    return Err(AdapterError::malformed(
                        "Invalid GitHub check pagination endCursor",
                    ));
                }
            }
        }

        let next = page_info
            .get("endCursor")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
            .ok_or_else(|| AdapterError::malformed("Incomplete GitHub check pagination"))?;
        if !self.seen_cursors.insert(next.to_owned()) {
            return Err(AdapterError::malformed(
                "Repeated GitHub check pagination cursor",
            ));
        }
        if self.pages_seen >= MAX_PAGINATION_PAGES {
            return Err(AdapterError::malformed(
                "GitHub check pagination exceeded page cap",
            ));
        }
        Ok(RequiredCiPageStep::NextPage(next.to_owned()))
    }

    pub(crate) fn finish(self) -> RequiredCiReport {
        let mut by_name: BTreeMap<String, Vec<CheckRunSummary>> = BTreeMap::new();
        for run in self.seen_by_id.into_values() {
            if let Some(summary) = run.into_required_actions_summary() {
                by_name
                    .entry(summary.name.clone())
                    .or_default()
                    .push(summary);
            }
        }
        let mut single_job_failures = Vec::new();
        for jobs in by_name.values() {
            if jobs.len() == 1
                && jobs[0].status == "COMPLETED"
                && jobs[0].conclusion.as_deref() == Some("FAILURE")
            {
                single_job_failures.push(jobs[0].clone());
            }
        }
        RequiredCiReport {
            single_job_failures,
            groups: by_name,
        }
    }
}

/// Trim HTTP optional whitespace (RFC 9110 OWS: SP and HTAB only).
fn trim_ows(s: &str) -> &str {
    s.trim_matches(|c| matches!(c, ' ' | '\t'))
}

/// Validate an RFC 9110 / RFC 7230 HTTP `token` (`1*tchar`).
fn is_valid_http_token_bytes(bytes: &[u8]) -> bool {
    !bytes.is_empty()
        && bytes.iter().all(|&b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn is_valid_http_token(s: &str) -> bool {
    is_valid_http_token_bytes(s.as_bytes())
}

fn split_link_values(header: &str) -> AdapterResult<Vec<&str>> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut in_angles = false;
    let mut in_quotes = false;
    let mut escaped = false;
    for (idx, ch) in header.char_indices() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_quotes = false;
            }
            continue;
        }
        if in_angles {
            match ch {
                '>' => in_angles = false,
                '<' => {
                    return Err(AdapterError::malformed(
                        "Malformed GitHub Link pagination header",
                    ));
                }
                _ => {}
            }
            continue;
        }
        match ch {
            '<' => in_angles = true,
            '>' => {
                return Err(AdapterError::malformed(
                    "Malformed GitHub Link pagination header",
                ));
            }
            '"' => in_quotes = true,
            ',' => {
                parts.push(trim_ows(&header[start..idx]));
                start = idx + 1;
            }
            _ => {}
        }
    }
    if in_angles || in_quotes || escaped {
        return Err(AdapterError::malformed(
            "Malformed GitHub Link pagination header",
        ));
    }
    parts.push(trim_ows(&header[start..]));
    Ok(parts)
}

fn is_uri_unreserved_or_sub_delim(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'-' | b'.'
                | b'_'
                | b'~'
                | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
        )
}

fn is_uri_pchar(b: u8) -> bool {
    is_uri_unreserved_or_sub_delim(b) || matches!(b, b':' | b'@')
}

fn is_valid_pct_seq(s: &str, allowed: impl Fn(u8) -> bool) -> bool {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%' {
            if i + 2 >= bytes.len()
                || !bytes[i + 1].is_ascii_hexdigit()
                || !bytes[i + 2].is_ascii_hexdigit()
            {
                return false;
            }
            i += 3;
            continue;
        }
        if !allowed(b) {
            return false;
        }
        i += 1;
    }
    true
}

fn is_valid_uri_authority(authority: &str, require_host: bool) -> bool {
    let (userinfo, host_port) = match authority.split_once('@') {
        Some((u, hp)) => (Some(u), hp),
        None => (None, authority),
    };
    if userinfo
        .is_some_and(|u| !is_valid_pct_seq(u, |b| is_uri_unreserved_or_sub_delim(b) || b == b':'))
    {
        return false;
    }
    let (host, port) = if host_port.starts_with('[') {
        let Some(close_idx) = host_port.find(']') else {
            return false;
        };
        let literal = &host_port[..=close_idx];
        let rest = &host_port[close_idx + 1..];
        let port = if rest.is_empty() {
            None
        } else if let Some(p) = rest.strip_prefix(':') {
            Some(p)
        } else {
            return false;
        };
        let inner = &literal[1..literal.len() - 1];
        if inner.is_empty()
            || !inner
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || matches!(b, b':' | b'.'))
            || url::Host::parse(literal).is_err()
        {
            return false;
        }
        (literal, port)
    } else {
        let (h, p) = match host_port.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (host_port, None),
        };
        if !is_valid_pct_seq(h, is_uri_unreserved_or_sub_delim) {
            return false;
        }
        (h, p)
    };
    if require_host && host.is_empty() {
        return false;
    }
    !port.is_some_and(|p| {
        !p.is_empty() && (!p.bytes().all(|b| b.is_ascii_digit()) || p.parse::<u16>().is_err())
    })
}

/// Component-aware RFC 3986 URI / URI-reference validation (scheme, authority/IP-literal,
/// pchar path, query, fragment, well-formed `%XX` escapes, and `http:`/`https:` authority-slash
/// syntax) run before `Url::parse` so invalid delimiters (e.g. `\`, `[` in path/query, second `#`
/// in fragment) or WHATWG scheme-slash repairs cannot slip past on either `next` or non-`next`
/// Link entries or extension relations.
fn is_valid_rfc3986_uri(raw: &str, require_absolute: bool) -> bool {
    let (before_frag, frag) = match raw.split_once('#') {
        Some((b, f)) => (b, Some(f)),
        None => (raw, None),
    };
    if frag.is_some_and(|f| !is_valid_pct_seq(f, |b| is_uri_pchar(b) || matches!(b, b'/' | b'?'))) {
        return false;
    }
    let (before_query, query) = match before_frag.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (before_frag, None),
    };
    if query.is_some_and(|q| !is_valid_pct_seq(q, |b| is_uri_pchar(b) || matches!(b, b'/' | b'?')))
    {
        return false;
    }

    // RFC 3986 §3.1 / §4.2: a ':' before the first '/' introduces a scheme; otherwise this is a
    // relative reference (path-noscheme forbids ':' in the first path segment).
    let scheme_colon = before_query
        .find([':', '/'])
        .filter(|&idx| before_query.as_bytes()[idx] == b':');
    if let Some(colon_idx) = scheme_colon {
        let scheme = &before_query[..colon_idx];
        let sbytes = scheme.as_bytes();
        if sbytes.is_empty()
            || !sbytes[0].is_ascii_alphabetic()
            || !sbytes
                .iter()
                .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        {
            return false;
        }
        let hier = &before_query[colon_idx + 1..];
        let is_http = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
        if let Some(after_slashes) = hier.strip_prefix("//") {
            let (authority, path) = match after_slashes.split_once('/') {
                Some((a, p)) => (a, p),
                None => (after_slashes, ""),
            };
            if !is_valid_uri_authority(authority, is_http)
                || !is_valid_pct_seq(path, |b| is_uri_pchar(b) || b == b'/')
            {
                return false;
            }
        } else if is_http || !is_valid_pct_seq(hier, |b| is_uri_pchar(b) || b == b'/') {
            return false;
        }
        true
    } else {
        if require_absolute {
            return false;
        }
        if let Some(after_slashes) = before_query.strip_prefix("//") {
            let (authority, path) = match after_slashes.split_once('/') {
                Some((a, p)) => (a, p),
                None => (after_slashes, ""),
            };
            is_valid_uri_authority(authority, false)
                && is_valid_pct_seq(path, |b| is_uri_pchar(b) || b == b'/')
        } else {
            is_valid_pct_seq(before_query, |b| is_uri_pchar(b) || b == b'/')
        }
    }
}

/// Parse an absolute RFC 3986 URI after strict component-aware validation.
fn parse_strict_rfc3986_url(raw: &str) -> Option<Url> {
    if raw.is_empty() || !is_valid_rfc3986_uri(raw, true) {
        return None;
    }
    Url::parse(raw).ok()
}

fn split_link_params(link_value: &str) -> AdapterResult<(&str, Vec<&str>)> {
    if !link_value.starts_with('<') {
        return Err(AdapterError::malformed(
            "Malformed GitHub Link pagination header",
        ));
    }
    let Some(close_idx) = link_value.find('>') else {
        return Err(AdapterError::malformed(
            "Malformed GitHub Link pagination header",
        ));
    };
    let target = &link_value[1..close_idx];
    if !is_valid_rfc3986_uri(target, false) {
        return Err(AdapterError::malformed(
            "Malformed GitHub Link pagination header",
        ));
    }
    let rest = trim_ows(&link_value[close_idx + 1..]);
    if rest.is_empty() {
        return Ok((target, Vec::new()));
    }
    if !rest.starts_with(';') {
        return Err(AdapterError::malformed(
            "Malformed GitHub Link pagination header",
        ));
    }
    let mut params = Vec::new();
    let mut start = 1usize;
    let mut in_quotes = false;
    let mut escaped = false;
    for (idx, ch) in rest.char_indices().skip(1) {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_quotes = false;
            }
            continue;
        }
        match ch {
            '"' => in_quotes = true,
            '<' | '>' => {
                return Err(AdapterError::malformed(
                    "Malformed GitHub Link pagination header",
                ));
            }
            ';' => {
                params.push(trim_ows(&rest[start..idx]));
                start = idx + 1;
            }
            _ => {}
        }
    }
    if in_quotes || escaped {
        return Err(AdapterError::malformed(
            "Malformed GitHub Link pagination header",
        ));
    }
    params.push(trim_ows(&rest[start..]));
    Ok((target, params))
}

fn is_valid_reg_rel_type(token: &str) -> bool {
    let bytes = token.as_bytes();
    !bytes.is_empty()
        && bytes[0].is_ascii_alphabetic()
        && bytes
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
}

enum LinkParamValue<'a> {
    Token(&'a str),
    Quoted(String),
}

fn parse_quoted_string(raw: &str) -> AdapterResult<String> {
    let Some(inner) = raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
        return Err(AdapterError::malformed(
            "Malformed GitHub Link quoted parameter",
        ));
    };
    let mut unquoted = String::with_capacity(inner.len());
    let mut escaped = false;
    for ch in inner.chars() {
        if escaped {
            unquoted.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            return Err(AdapterError::malformed(
                "Malformed GitHub Link quoted parameter",
            ));
        } else {
            unquoted.push(ch);
        }
    }
    if escaped {
        return Err(AdapterError::malformed(
            "Malformed GitHub Link quoted parameter",
        ));
    }
    Ok(unquoted)
}

fn parse_link_param_value(raw: &str) -> AdapterResult<LinkParamValue<'_>> {
    let trimmed = trim_ows(raw);
    if trimmed.starts_with('"') {
        Ok(LinkParamValue::Quoted(parse_quoted_string(trimmed)?))
    } else if is_valid_http_token(trimmed) {
        Ok(LinkParamValue::Token(trimmed))
    } else {
        Err(AdapterError::malformed(
            "Malformed GitHub Link parameter value",
        ))
    }
}

fn rel_param_is_next(value: &LinkParamValue<'_>) -> AdapterResult<bool> {
    match value {
        LinkParamValue::Token(token) => {
            if !is_valid_reg_rel_type(token) {
                return Err(AdapterError::malformed(
                    "Malformed GitHub Link rel parameter",
                ));
            }
            Ok(token.eq_ignore_ascii_case("next"))
        }
        LinkParamValue::Quoted(unquoted) => {
            // RFC 8288 §3.3 + RFC 3986: quoted `relation-types` are `relation-type *( 1*SP
            // relation-type )` where every token is printable ASCII graphic (`reg-rel-type` or
            // RFC 3986 URI), with no leading/trailing SP and no non-SP whitespace or controls
            // (ASCII or Unicode).
            if unquoted.is_empty()
                || unquoted.starts_with(' ')
                || unquoted.ends_with(' ')
                || unquoted.bytes().any(|b| b != b' ' && !b.is_ascii_graphic())
            {
                return Err(AdapterError::malformed(
                    "Malformed GitHub Link rel parameter",
                ));
            }
            let mut is_next = false;
            for token in unquoted.split(' ').filter(|s| !s.is_empty()) {
                if !is_valid_reg_rel_type(token) && parse_strict_rfc3986_url(token).is_none() {
                    return Err(AdapterError::malformed(
                        "Malformed GitHub Link rel parameter",
                    ));
                }
                if token.eq_ignore_ascii_case("next") {
                    is_next = true;
                }
            }
            Ok(is_next)
        }
    }
}

/// Decode a raw `Link` header field value as strict UTF-8 without ASCII control bytes
/// (other than HTAB) and trim outer HTTP OWS (SP and HTAB only).
pub(crate) fn decode_link_header_bytes(bytes: &[u8]) -> AdapterResult<&str> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| AdapterError::malformed("Unreadable GitHub Link pagination header"))?;
    if text.bytes().any(|b| (b < 0x20 && b != b'\t') || b == 0x7f) {
        return Err(AdapterError::malformed(
            "Unreadable GitHub Link pagination header",
        ));
    }
    Ok(trim_ows(text))
}

/// Extract RFC 8288 `rel="next"` URL across one or more `Link` header field values while
/// enforcing same-origin / no-userinfo safety and rejecting malformed syntax or ambiguous
/// distinct `next` targets within a header or across split headers.
pub(crate) fn parse_next_link_values<S: AsRef<str>>(
    headers: &[S],
    expected_base: &str,
) -> AdapterResult<Option<String>> {
    let base_url = Url::parse(expected_base)
        .map_err(|e| AdapterError::refused(None, format!("invalid GitHub API base URL: {e}")))?;
    let mut found: Option<String> = None;

    for header in headers {
        let header = decode_link_header_bytes(header.as_ref().as_bytes())?;
        for part in split_link_values(header)? {
            if part.is_empty() {
                continue;
            }
            let (target, params) = split_link_params(part)?;
            let mut rel_count = 0usize;
            let mut is_next = false;
            for seg in params {
                if seg.is_empty() {
                    continue;
                }
                let Some((raw_key, raw_val)) = seg.split_once('=') else {
                    if !is_valid_http_token(seg)
                        || seg.eq_ignore_ascii_case("rel")
                        || seg.eq_ignore_ascii_case("anchor")
                    {
                        return Err(AdapterError::malformed("Malformed GitHub Link parameter"));
                    }
                    continue;
                };
                let key = trim_ows(raw_key);
                if !is_valid_http_token(key) {
                    return Err(AdapterError::malformed("Malformed GitHub Link parameter"));
                }
                let value = parse_link_param_value(raw_val)?;
                if key.eq_ignore_ascii_case("anchor") {
                    return Err(AdapterError::malformed(
                        "Unsupported GitHub Link anchor parameter",
                    ));
                }
                if !key.eq_ignore_ascii_case("rel") {
                    continue;
                }
                rel_count += 1;
                if rel_count > 1 {
                    return Err(AdapterError::malformed(
                        "Ambiguous GitHub Link rel parameter",
                    ));
                }
                if rel_param_is_next(&value)? {
                    is_next = true;
                }
            }
            if rel_count == 0 {
                return Err(AdapterError::malformed("Missing GitHub Link rel parameter"));
            }
            if !is_next {
                continue;
            }
            let parsed = parse_strict_rfc3986_url(target).ok_or_else(|| {
                AdapterError::malformed("Invalid URL in GitHub Link rel=next header")
            })?;
            let raw_authority_has_userinfo = target
                .split_once("://")
                .map(|(_, rest)| rest.split(['/', '?', '#']).next().unwrap_or(""))
                .is_some_and(|authority| authority.contains('@'));
            if parsed.scheme() != base_url.scheme()
                || parsed.host_str() != base_url.host_str()
                || parsed.port_or_known_default() != base_url.port_or_known_default()
                || raw_authority_has_userinfo
                || !parsed.username().is_empty()
                || parsed.password().is_some()
            {
                return Err(AdapterError::refused(
                    None,
                    "Refused cross-origin or credentialed GitHub pagination link",
                ));
            }
            let next_str = parsed.to_string();
            if let Some(prev) = &found {
                if prev != &next_str {
                    return Err(AdapterError::malformed(
                        "Conflicting GitHub Link rel=next headers",
                    ));
                }
            } else {
                found = Some(next_str);
            }
        }
    }

    Ok(found)
}

pub(crate) fn canonical_pagination_url(raw: &str) -> AdapterResult<String> {
    let mut parsed =
        Url::parse(raw).map_err(|_| AdapterError::malformed("Invalid GitHub pagination URL"))?;
    parsed.set_fragment(None);
    Ok(parsed.to_string())
}

fn is_valid_http_version(proto: &str) -> bool {
    let Some(ver) = proto.strip_prefix("HTTP/") else {
        return false;
    };
    match ver.as_bytes() {
        [major] => matches!(major, b'2' | b'3'),
        [major, b'.', minor] => matches!(
            (major, minor),
            (b'1', b'0' | b'1') | (b'2', b'0') | (b'3', b'0')
        ),
        _ => false,
    }
}

fn close_rejection_status(stdout: &[u8]) -> Option<u16> {
    let (code, _, _) = parse_gh_response(stdout).ok()?;
    matches!(code, 401 | 403 | 404 | 422).then_some(code)
}

fn parse_gh_include_response(stdout: &[u8]) -> AdapterResult<(Vec<String>, &[u8])> {
    let (status, links, body) = parse_gh_response(stdout)?;
    if !(200..300).contains(&status) {
        return Err(AdapterError::malformed(
            "Unexpected HTTP status line from gh api --include",
        ));
    }
    Ok((links, body))
}

fn parse_gh_response(stdout: &[u8]) -> AdapterResult<(u16, Vec<String>, &[u8])> {
    let mut pos = 0usize;
    let mut status_seen = None;
    let mut link_headers = Vec::new();
    while pos < stdout.len() {
        let Some(rel_nl) = stdout[pos..].iter().position(|&b| b == b'\n') else {
            return Err(AdapterError::malformed(
                "Invalid HTTP header framing from gh api --include",
            ));
        };
        let nl_idx = pos + rel_nl;
        let mut line = &stdout[pos..nl_idx];
        if let Some(stripped) = line.strip_suffix(b"\r") {
            line = stripped;
        }
        pos = nl_idx + 1;

        let Some(status) = status_seen else {
            let status_line = std::str::from_utf8(line).map_err(|_| {
                AdapterError::malformed("Invalid HTTP status line from gh api --include")
            })?;
            if status_line
                .bytes()
                .any(|b| (b < 0x20 && b != b'\t') || b == 0x7f)
            {
                return Err(AdapterError::malformed(
                    "Invalid HTTP status line from gh api --include",
                ));
            }
            let Some((proto, after_proto)) = status_line.split_once(' ') else {
                return Err(AdapterError::malformed(
                    "Unexpected HTTP status line from gh api --include",
                ));
            };
            let code = match after_proto.split_once(' ') {
                Some((c, _)) => c,
                None => after_proto,
            };
            if !is_valid_http_version(proto)
                || code.len() != 3
                || !code.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(AdapterError::malformed(
                    "Unexpected HTTP status line from gh api --include",
                ));
            }
            status_seen = Some(code.parse::<u16>().map_err(|_| {
                AdapterError::malformed("Invalid HTTP status code from gh api --include")
            })?);
            continue;
        };

        if line.is_empty() {
            return Ok((status, link_headers, &stdout[pos..]));
        }

        if matches!(line.first(), Some(b' ' | b'\t')) {
            return Err(AdapterError::malformed(
                "Unsupported folded HTTP header from gh api --include",
            ));
        }
        let Some(colon_idx) = line.iter().position(|&b| b == b':') else {
            return Err(AdapterError::malformed(
                "Invalid HTTP header line from gh api --include",
            ));
        };
        let name = &line[..colon_idx];
        if !is_valid_http_token_bytes(name) {
            return Err(AdapterError::malformed(
                "Invalid HTTP header name from gh api --include",
            ));
        }
        if name.eq_ignore_ascii_case(b"link") {
            let value = decode_link_header_bytes(&line[colon_idx + 1..])?;
            link_headers.push(value.to_owned());
        }
    }

    Err(AdapterError::malformed(
        "Missing HTTP header terminator from gh api --include",
    ))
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
/// Project already validated rows. REST callers must use `read_commit_checks` first.
/// Reruns supersede older IDs within the same (exact name, app) pair. A legacy
/// context is independent even when its name matches a check run.
pub fn parse_commit_checks(
    check_runs_payload: &Value,
    combined_status_payload: Option<&Value>,
) -> CommitChecksReport {
    fn rows(v: &Value) -> &[Value] {
        v.as_array().map(Vec::as_slice).unwrap_or_default()
    }
    project_commit_checks(
        rows(&check_runs_payload["check_runs"]),
        combined_status_payload
            .map(|v| rows(&v["statuses"]))
            .unwrap_or_default(),
    )
}

fn project_commit_checks(runs: &[Value], statuses: &[Value]) -> CommitChecksReport {
    // Only a known app can supersede its own previous attempt. Two missing
    // app IDs provide no evidence that the runs came from the same source.
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    enum Source {
        App(u64),
        Unattributed(usize),
    }

    let mut latest_runs: BTreeMap<(String, Source), (u64, &Value)> = BTreeMap::new();
    for (index, run) in runs.iter().enumerate() {
        let Some(name) = run
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        else {
            continue;
        };
        let id = run.get("id").and_then(Value::as_u64).unwrap_or(0);
        let source = run
            .pointer("/app/id")
            .and_then(Value::as_u64)
            .filter(|id| *id > 0)
            .map_or(Source::Unattributed(index), Source::App);
        let key = (name.to_owned(), source);
        match latest_runs.get(&key) {
            Some((prev_id, _)) if *prev_id > id => {}
            _ => {
                latest_runs.insert(key, (id, run));
            }
        }
    }

    let mut report = CommitChecksReport::default();

    for ((name, source), (_, run)) in latest_runs {
        let status = run["status"].as_str().unwrap_or("queued");
        let conclusion = run["conclusion"].as_str();
        let details_url = run.get("details_url").and_then(Value::as_str);
        if matches!(source, Source::App(ACTIONS_APP_ID)) {
            report.actions_runs.insert(
                name.clone(),
                ActionsCheckRun {
                    head_sha: run["head_sha"].as_str().unwrap_or_default().to_owned(),
                    status: status.to_owned(),
                    conclusion: conclusion.map(str::to_owned),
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
        match conclusion {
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

    let mut seen_names = BTreeSet::new();
    for st in statuses {
        let Some(context) = st
            .get("context")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        else {
            continue;
        };
        if !seen_names.insert(context) {
            continue;
        }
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

    report
}

pub(crate) fn parse_landing_pr_graphql(
    parsed: &Value,
    number: u64,
) -> AdapterResult<LandingPrInfo> {
    validate_graphql_envelope(parsed)?;
    let pr = parsed
        .pointer("/data/repository/pullRequest")
        .filter(|v| v.is_object())
        .ok_or_else(|| AdapterError::malformed("Pull request not found in GraphQL reply"))?;
    let pr_obj = pr
        .as_object()
        .ok_or_else(|| AdapterError::malformed("Pull request not found in GraphQL reply"))?;
    if pr_obj.get("number").and_then(Value::as_u64) != Some(number) {
        return Err(AdapterError::malformed(
            "Pull request number mismatch in GraphQL reply",
        ));
    }

    let state_str = pr
        .get("state")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::malformed("Missing pull request state"))?;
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

    let is_draft = pr
        .get("isDraft")
        .and_then(Value::as_bool)
        .ok_or_else(|| AdapterError::malformed("Missing or invalid pull request isDraft"))?;

    Ok(LandingPrInfo {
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
        review_decision: LandingReviewDecision::parse_graphql(pr_obj),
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

pub(crate) fn parse_landing_pr_for_repo(
    parsed: &Value,
    expected_repo: &RepoPath,
    number: u64,
) -> AdapterResult<LandingPrInfo> {
    let info = parse_landing_pr_graphql(parsed, number)?;
    let pr_ref = parse_pr_ref(&info.url)?;
    if pr_ref.repo().path() != expected_repo || pr_ref.number() != number {
        return Err(AdapterError::malformed(
            "GitHub returned another pull request",
        ));
    }
    Ok(info)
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

    async fn run_gh_graphql(&self, args: Vec<String>, timeout: Duration) -> AdapterResult<Value> {
        let spec = self.gh_spec(args, timeout);
        let out = run_checked(self.runner.as_ref(), spec).await?;
        parse_strict_graphql_response_bytes(&out.stdout)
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

    async fn paginate_strict<F>(&self, initial_path: &str, mut on_page: F) -> AdapterResult<()>
    where
        F: FnMut(Value) -> AdapterResult<()>,
    {
        let initial_url = canonical_pagination_url(&format!(
            "{CLI_GITHUB_API_BASE_URL}/{}",
            initial_path.trim_start_matches('/')
        ))?;
        let mut next_url = Some(initial_url);
        let mut seen_urls: BTreeSet<String> = BTreeSet::new();

        for _ in 0..MAX_PAGINATION_PAGES {
            let Some(url) = next_url.take() else {
                break;
            };
            if !seen_urls.insert(url.clone()) {
                return Err(AdapterError::malformed("GitHub pagination loop detected"));
            }
            // Pass the full validated origin-locked URL with `--hostname github.com` and `--` so
            // URL-shaped paths such as `/https://other.example/` or leading dashes can never
            // pivot origin or be interpreted as CLI flags.
            let spec = self.gh_spec(
                vec![
                    "api".into(),
                    "--include".into(),
                    "--hostname".into(),
                    "github.com".into(),
                    "--".into(),
                    url,
                ],
                Duration::from_secs(30),
            );
            let out = run_checked(self.runner.as_ref(), spec).await?;
            let (link_headers, body_bytes) = parse_gh_include_response(&out.stdout)?;
            let link_next = parse_next_link_values(&link_headers, CLI_GITHUB_API_BASE_URL)?;
            on_page(parse_strict_json_page(body_bytes)?)?;
            if let Some(candidate) = link_next {
                next_url = Some(canonical_pagination_url(&candidate)?);
            }
        }
        if next_url.is_some() {
            return Err(AdapterError::malformed(
                "GitHub pagination exceeded page cap",
            ));
        }
        Ok(())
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
        if !order_up_core::is_valid_git_sha1(&head_ref_oid) {
            return Err(AdapterError::malformed("Invalid pull request headRefOid"));
        }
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
        let mut acc = RequiredCiAccumulator::new(repository, number, head)?;
        let (owner, repo) = acc.owner_and_repo();
        let owner = owner.to_owned();
        let repo = repo.to_owned();
        let mut cursor: Option<String> = None;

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
            let page = self.run_gh_graphql(args, self.default_timeout).await?;
            match acc.ingest_page(&page)? {
                RequiredCiPageStep::NextPage(next) => cursor = Some(next),
                RequiredCiPageStep::Done => return Ok(acc.finish()),
            }
        }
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
        let mut reviews = OwnerReviewsAccumulator::new(head, owner)?;
        let base_endpoint = format!("repos/{repository}/pulls/{number}");
        self.paginate_strict(&format!("{base_endpoint}/reviews?per_page=100"), |page| {
            reviews.ingest_page(page_array(page)?)
        })
        .await?;
        let mut parsed = reviews.finish_reviews();
        if parsed.needs_inline_comments() {
            self.paginate_strict(&format!("{base_endpoint}/comments?per_page=100"), |page| {
                parsed.ingest_comment_page(page_array(page)?)
            })
            .await?;
        }
        Ok(parsed.finish())
    }

    async fn external_pr_feedback(
        &self,
        repository: &str,
        number: u64,
        head: &str,
        trusted_logins: &[String],
    ) -> AdapterResult<ExternalPrFeedbackSnapshot> {
        let mut acc = ExternalFeedbackAccumulator::new(repository, number, head, trusted_logins)?;
        let pr_base = format!("repos/{repository}/pulls/{number}");
        self.paginate_strict(&format!("{pr_base}/reviews?per_page=100"), |page| {
            acc.ingest_reviews_page(page_array(page)?)
        })
        .await?;
        self.paginate_strict(&format!("{pr_base}/comments?per_page=100"), |page| {
            acc.ingest_inline_comments_page(page_array(page)?)
        })
        .await?;
        self.paginate_strict(
            &format!("repos/{repository}/issues/{number}/comments?per_page=100"),
            |page| acc.ingest_conversation_comments_page(page_array(page)?),
        )
        .await?;
        acc.finish()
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
        let (owner, name, expected_repo) = parse_repo_slug(repository)?;
        validate_graphql_pr_number(number)?;
        let parsed = self
            .run_gh_graphql(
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
            .await?;
        parse_landing_pr_for_repo(&parsed, &expected_repo, number)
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
            .run_gh_graphql(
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
            )
            .await?;
        let (pr_id, is_draft) = parse_pr_ready_state(&state, expected_head_sha)?;
        if !is_draft {
            return Ok(());
        }
        let mutated = self
            .run_gh_graphql(
                vec![
                    "api".into(),
                    "graphql".into(),
                    "-f".into(),
                    format!("query={MARK_PR_READY_GRAPHQL}"),
                    "-f".into(),
                    format!("id={pr_id}"),
                ],
                Duration::from_secs(30),
            )
            .await?;
        verify_mark_pr_ready_response(&mutated)
    }

    async fn inspect_pr_for_close(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        let (owner, name, _) = parse_repo_slug(repository)?;
        validate_graphql_pr_number(number)?;
        let parsed = self
            .run_gh_graphql(
                vec![
                    "api".into(),
                    "graphql".into(),
                    "-f".into(),
                    format!("query={CLOSE_PR_GRAPHQL}"),
                    "-f".into(),
                    format!("owner={owner}"),
                    "-f".into(),
                    format!("name={name}"),
                    "-F".into(),
                    format!("number={number}"),
                ],
                Duration::from_secs(30),
            )
            .await?;
        crate::github::parse_close_pr(&parsed, number)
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
            .run_gh_graphql(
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

    async fn close_pr(&self, repository: &str, number: u64) -> AdapterResult<()> {
        parse_repo_slug(repository)?;
        validate_graphql_pr_number(number)?;
        let spec = self.gh_spec(
            vec![
                "api".into(),
                "--include".into(),
                "--method".into(),
                "PATCH".into(),
                format!("repos/{repository}/pulls/{number}"),
                "-f".into(),
                "state=closed".into(),
            ],
            Duration::from_secs(30),
        );
        let out = self.runner.run(spec).await?;
        if !out.success() {
            if out.status_code == Some(1) {
                if let Some(code) = close_rejection_status(&out.stdout) {
                    return Err(AdapterError::refused(
                        Some(code),
                        "GitHub rejected PR close",
                    ));
                }
            }
            return Err(AdapterError::unavailable("PR close outcome unknown"));
        }
        let (_, body) = parse_gh_include_response(&out.stdout)?;
        serde_json::from_slice::<Value>(body)
            .map_err(|_| AdapterError::malformed("Invalid PR close response"))?;
        Ok(())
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
        read_commit_checks(repository, head, |path| async move {
            let mut pages = Vec::new();
            self.paginate_strict(&path, |page| {
                pages.push(page);
                Ok(())
            })
            .await?;
            Ok(pages)
        })
        .await
    }

    async fn branch_head_oid(&self, repository: &str, branch: &str) -> AdapterResult<String> {
        let _ = split_safe_repo(repository)?;
        validate_safe_branch_ref(branch)?;
        let raw = self
            .run_gh_json(
                vec![
                    "api".into(),
                    format!("repos/{repository}/git/ref/heads/{branch}"),
                ],
                self.default_timeout,
                None,
            )
            .await?;
        parse_branch_head_oid(&raw)
    }

    async fn inspect_draft_pr_evidence(
        &self,
        repository: &str,
        branch: &str,
        expected_pr_url: Option<&str>,
    ) -> AdapterResult<Option<DraftPrForgeEvidence>> {
        let (owner, _) = split_safe_repo(repository)?;
        validate_safe_branch_ref(branch)?;
        let head_param = encode_query_component(&format!("{owner}:{branch}"));
        let pulls = self
            .run_gh_json(
                vec![
                    "api".into(),
                    format!("repos/{repository}/pulls?state=open&head={head_param}&per_page=10"),
                ],
                self.default_timeout,
                None,
            )
            .await?;
        let Some(matched) = parse_draft_pr_list_match(repository, branch, expected_pr_url, &pulls)?
        else {
            return Ok(None);
        };
        let commit = self
            .run_gh_json(
                vec![
                    "api".into(),
                    format!("repos/{repository}/commits/{}", matched.head_commit),
                ],
                self.default_timeout,
                None,
            )
            .await?;
        parse_commit_forge_evidence(matched, &commit).map(Some)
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
    async fn cli_close_inspection_checks_arguments_and_duplicate_fields() {
        struct Gh(bool);
        #[async_trait]
        impl CommandRunner for Gh {
            async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
                assert_eq!(
                    spec.args,
                    [
                        "api",
                        "graphql",
                        "-f",
                        &format!("query={CLOSE_PR_GRAPHQL}"),
                        "-f",
                        "owner=acme",
                        "-f",
                        "name=demo",
                        "-F",
                        "number=42"
                    ]
                );
                let response = json!({"data":{"repository":{"pullRequest":{
                    "number":42, "url":"https://github.com/acme/demo/pull/42",
                    "headRefName":"order-up/test","headRefOid":"1".repeat(40),
                    "baseRefName":"main","isDraft":false,"state":"OPEN","merged":false
                }}}})
                .to_string();
                let stdout = if self.0 {
                    response.replace(r#""merged":false"#, r#""merged":true,"merged":false"#)
                } else {
                    response
                };
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: stdout.into_bytes(),
                    stderr: vec![],
                })
            }
            async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
                unreachable!()
            }
        }
        let inspect = |duplicate| GhCliClient::new(Arc::new(Gh(duplicate)));
        assert_eq!(
            inspect(false)
                .inspect_pr_for_close("acme/demo", 42)
                .await
                .unwrap()
                .state,
            PullRequestState::Open
        );
        assert!(inspect(true)
            .inspect_pr_for_close("acme/demo", 42)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn cli_close_requires_framed_rejection() {
        struct Gh(&'static str);
        #[async_trait]
        impl CommandRunner for Gh {
            async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
                assert_eq!(
                    spec.args,
                    [
                        "api",
                        "--include",
                        "--method",
                        "PATCH",
                        "repos/acme/demo/pulls/42",
                        "-f",
                        "state=closed"
                    ]
                );
                Ok(CommandOutput {
                    status_code: Some(1),
                    stdout: self.0.as_bytes().to_vec(),
                    stderr: b"gh: denied (HTTP 403)".to_vec(),
                })
            }
            async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
                unreachable!()
            }
        }
        let client = GhCliClient::new(Arc::new(Gh("")));
        for (repo, number) in [("acme/..", 42), ("acme/demo", 0), ("acme/demo", u64::MAX)] {
            assert!(client.close_pr(repo, number).await.is_err());
        }
        for (raw, expected) in [
            ("HTTP/2.0 403 Forbidden\r\n\r\n{}", Some(403)),
            ("HTTP/1.1 422 Invalid\n\n{}", Some(422)),
            ("HTTP/2.0 403", None),
            ("HTTP/2.0 502 Bad Gateway\n\n{}", None),
            ("", None),
        ] {
            let err = GhCliClient::new(Arc::new(Gh(raw)))
                .close_pr("acme/demo", 42)
                .await
                .unwrap_err();
            assert_eq!(err.status_code(), expected);
        }
    }

    #[tokio::test]
    async fn cli_validates_pr_urls_without_rewriting_them() {
        const URL: &str = "https://github.com/Acme/App/pull/42/";
        struct Gh(&'static str, &'static str);
        #[async_trait]
        impl CommandRunner for Gh {
            async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
                let stdout = match spec.args[1].as_str() {
                    "create" => format!("  {}\n", self.0),
                    "view" => {
                        assert_eq!(spec.args[2], URL);
                        json!({
                            "url": "https://github.com/ACME/app/pull/42",
                            "state": "OPEN", "headRefOid": self.1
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

        const VALID_HEAD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let client = GhCliClient::new(Arc::new(Gh(URL, VALID_HEAD)));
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
        assert_eq!(view.head_ref_oid, VALID_HEAD);
        for bad_head in ["", "abc", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"] {
            let bad_head_client = GhCliClient::new(Arc::new(Gh(URL, bad_head)));
            let err = bad_head_client.view_pr(&url).await.unwrap_err();
            assert!(
                matches!(err, AdapterError::Malformed { message } if message == "Invalid pull request headRefOid"),
                "CLI view_pr must reject malformed headRefOid {bad_head:?}"
            );
        }
        let invalid = "https://github.com/acme/app/pull/042";
        let bad_reply = GhCliClient::new(Arc::new(Gh(invalid, VALID_HEAD)));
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
    fn parse_rfc3339_utc_enforces_strict_syntax_and_checked_utc_range() {
        let whole = parse_rfc3339_utc("2026-12-30T11:00:00Z").unwrap();
        let frac = parse_rfc3339_utc("2026-12-30T11:00:00.500Z").unwrap();
        assert!(frac > whole);
        assert_eq!(frac.nanosecond(), 500_000_000);
        assert_eq!(
            parse_rfc3339_utc("2026-12-30t13:00:00.500+02:00").unwrap(),
            frac
        );
        assert!(parse_rfc3339_utc("0000-01-01T01:00:00+01:00").is_ok());
        assert!(parse_rfc3339_utc("9999-12-31T22:59:59-01:00").is_ok());
        let ns_a = parse_rfc3339_utc("2026-12-30T11:00:00.123456788Z").unwrap();
        let ns_b = parse_rfc3339_utc("2026-12-30T11:00:00.123456789Z").unwrap();
        assert!(ns_b > ns_a);
        assert!(parse_rfc3339_utc("2016-12-31T23:59:59.999999999Z").is_ok());

        for bad in [
            "",
            "2026-12-30T11:00:00",
            "2026-12-30X11:00:00Z",
            "2026-12-30 11:00:00Z",
            " 2026-12-30T11:00:00Z",
            "2026-12-30T11:00:00Z\n",
            "2026-12-30T11:00:00.Z",
            "2026-12-30T11:00:00.1234567891Z",
            "2026-12-30T11:00:00.1234567892Z",
            "2016-12-31T23:59:60Z",
            "2016-12-31T23:59:60.500Z",
            "2016-12-31T23:59:60+00:00",
            "2026-12-30T11:00:00+01:00:00",
            "9999-12-31T23:59:59-01:00",
            "0000-01-01T00:00:00+01:00",
        ] {
            assert!(
                matches!(parse_rfc3339_utc(bad), Err(AdapterError::Malformed { .. })),
                "expected malformed timestamp for {bad:?}"
            );
        }
    }

    #[test]
    fn is_valid_github_login_accepts_users_bots_and_rejects_punctuation() {
        for ok in [
            "a",
            "operator",
            "OpErAtOr",
            "foo-bar-1",
            "jdoe_acme",
            "coderabbitai[bot]",
            "github-actions[bot]",
        ] {
            assert!(is_valid_github_login(ok), "expected valid login {ok:?}");
        }
        for bad in [
            "",
            " operator ",
            "operator\n",
            "@operator",
            "operator/",
            "operator.name",
            "-operator",
            "operator-",
            "_operator",
            "operator_",
            "op--er",
            "op__er",
            "op-_er",
            "[bot]",
            "operator[admin]",
            "operator[bot]extra",
            "operator[bot][bot]",
            &"a".repeat(40),
        ] {
            assert!(
                !is_valid_github_login(bad),
                "expected invalid login {bad:?}"
            );
        }
    }

    #[test]
    fn parse_next_link_values_handles_case_quoting_split_headers_and_conflicts() {
        let base = "https://api.github.com";
        let repo_id = parse_next_link_values(
            &[
                r#"<https://api.github.com/repos/a/b/pulls/1/reviews?page=1>; title="a, b; rel=next"; rel="prev""#,
                r#"<https://api.github.com/repositories/42/pulls/1/reviews?page=2>; REL="Next""#,
            ],
            base,
        )
        .unwrap();
        assert_eq!(
            repo_id.as_deref(),
            Some("https://api.github.com/repositories/42/pulls/1/reviews?page=2")
        );

        let identical_dup = parse_next_link_values(
            &[
                "\t <https://api.github.com/repositories/42/pulls/1/reviews?page=2&cursor=a%3Db>\t;\ttitle\t=\t\"caf\u{00e9}\"\t;\trel\t=\tnext\t",
                r#"<https://api.github.com:443/repositories/42/pulls/1/reviews?page=2&cursor=a%3Db>; title*=UTF-8''caf%C3%A9;  rel = "https://example.org/rel%20custom   urn:example:rel  next" "#,
            ],
            base,
        )
        .unwrap();
        assert_eq!(
            identical_dup.as_deref(),
            Some("https://api.github.com/repositories/42/pulls/1/reviews?page=2&cursor=a%3Db")
        );

        // Valid relative non-next reference, bracketed IPv6 literal, and escaped delimiters.
        let relative_and_ipv6 = parse_next_link_values(
            &[
                r#"</repos/a/b/pulls/1/reviews?page=1>; rel="prev", <http://[::1]:8080/p%5B1%5D?q=a%23b#sec%231>; rel="first", <https://api.github.com/repositories/42/pulls/1/reviews?page=2&tag=%5Bok%5D>; rel="https://example.org/rel%231 next""#,
            ],
            base,
        )
        .unwrap();
        assert_eq!(
            relative_and_ipv6.as_deref(),
            Some("https://api.github.com/repositories/42/pulls/1/reviews?page=2&tag=%5Bok%5D")
        );
        let ipv6_next = parse_next_link_values(
            &[r#"<http://[::1]:8080/repos/a/b/pulls/1/reviews?page=2>; rel="next""#],
            "http://[::1]:8080",
        )
        .unwrap();
        assert_eq!(
            ipv6_next.as_deref(),
            Some("http://[::1]:8080/repos/a/b/pulls/1/reviews?page=2")
        );
        // Valid '@' outside authority (in path, query, and fragment) remains allowed.
        let at_outside_authority = parse_next_link_values(
            &[
                r#"<https://api.github.com/repositories/42/@team/reviews?page=2&actor=a@b#tag@1>; rel="next""#,
            ],
            base,
        )
        .unwrap();
        assert_eq!(
            at_outside_authority.as_deref(),
            Some("https://api.github.com/repositories/42/@team/reviews?page=2&actor=a@b#tag@1")
        );

        for malformed in [
            vec![
                r#"<https://api.github.com/p?page=2>; rel="next", <https://api.github.com/p?page=3>; rel="next""#,
            ],
            vec![
                r#"<https://api.github.com/p?page=2>; rel="next""#,
                r#"<https://api.github.com/p?page=3>; rel="next""#,
            ],
            vec![
                r#"<https://api.github.com/p?page=1>; rel="prev", <https://api.github.com/p?page=2"#,
            ],
            vec![
                r#"<https://api.github.com/p?page=1>; title="x"; <https://api.github.com/p?page=2>; rel="next""#,
            ],
            // Missing required rel parameter on any nonempty Link entry.
            vec![r#"<https://api.github.com/p?page=2>; title="next""#],
            vec![r#"<https://api.github.com/p?page=2>"#],
            vec![
                r#"<https://api.github.com/p?page=2>; rel="next", <https://api.github.com/p?page=3>; title="last""#,
            ],
            vec![r#"<https://api.github.com/p?page=2>; rel="prev"; rel="next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel"#],
            vec![r#"<https://api.github.com/p?page=2>; rel="#],
            vec![r#"<https://api.github.com/p?page=2>; rel="""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="   ""#],
            vec![r#"<https://api.github.com/p?page=2>; rel=" next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="next ""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="\ next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="next\ ""#],
            vec!["<https://api.github.com/p?page=2>; rel=\"prev\tnext\""],
            vec!["<https://api.github.com/p?page=2>; rel=\"prev\\\tnext\""],
            vec!["<https://api.github.com/p?page=2>; rel=\"\thttps://example.org/rel next\""],
            vec!["<https://api.github.com/p?page=2>; rel=\"https://example.org/a\u{00a0} next\""],
            vec!["<https://api.github.com/p?page=2>; rel=\"prev\u{2003}next\""],
            vec!["<https://api.github.com/p?page=2>; rel=\"\u{0085}next\""],
            // Invalid RFC 3986 URI characters, component delimiters, percent escapes, and scheme-slash repair inside extension rel.
            vec![r#"<https://api.github.com/p?page=2>; rel="https://example.org\\rel next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="https://example.org/rel%ZZ next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="https://example.org/rel%2 next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="https:example.org/rel next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="https://example.org/rel#one#two next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="https://example.org/rel[bad] next""#],
            // Non-OWS Unicode whitespace and ASCII controls at every structural boundary.
            vec!["\u{0085}<https://api.github.com/p?page=2>; rel=\"next\""],
            vec!["<https://api.github.com/p?page=2>; rel=\"next\"\u{0085}"],
            vec!["<https://api.github.com/p?page=1>; rel=\"prev\",\u{00a0}<https://api.github.com/p?page=2>; rel=\"next\""],
            vec!["<https://api.github.com/p?page=2>; rel=\"next\",\u{0085}"],
            vec!["<https://api.github.com/p?page=2>\u{00a0}; rel=\"next\""],
            vec!["<https://api.github.com/p?page=2>;\u{00a0}rel=\"next\""],
            vec!["<https://api.github.com/p?page=2>; rel\u{00a0}=\"next\""],
            vec!["<https://api.github.com/p?page=2>; rel=\u{0085}next"],
            vec!["<https://api.github.com/p?page=2>; rel=next\u{0085}"],
            vec!["<https://api.github.com/p?page=2>; rel=\u{0085}\"next\""],
            vec!["<https://api.github.com/p?page=2>; rel=\"next\"\u{00a0}"],
            vec!["<https://api.github.com/p?page=2>; rel=\"next\"; title=\"caf\u{00e9}\"\u{0085}"],
            vec!["<https://api.github.com/p?page=2>; rel=\"next\"; foo=bar\u{00a0}"],
            vec!["<https://api.github.com/p?page=2>; rel=\"next\"; \u{0085}"],
            vec!["<https://api.github.com/p?page=2>; rel=\x0bnext"],
            vec!["<https://api.github.com/p?page=2>; rel=\x0cnext"],
            // Invalid RFC 3986 characters, component delimiters, percent escapes, and scheme-slash repair inside `<URI-Reference>` (both next and non-next).
            vec!["< https://api.github.com/p?page=2 >; rel=\"next\""],
            vec!["<https://api.github.com/p?page=2\t>; rel=\"next\""],
            vec!["<\u{0085}https://api.github.com/p?page=2>; rel=\"next\""],
            vec![r#"<https://api.github.com\p?page=2>; rel=next"#],
            vec![
                r#"<https://api.github.com\p?page=1>; rel="prev", <https://api.github.com/p?page=2>; rel="next""#,
            ],
            vec![r#"<https://api.github.com/p?page=2&x=%GG>; rel="next""#],
            vec![r#"<https://api.github.com/p?page=2&x=%2>; rel="next""#],
            vec![r#"<https://api.github.com/p?page=2&x=%>; rel="next""#],
            vec![r#"<https://api.github.com/p?page=2&q={bad}>; rel="next""#],
            vec![r#"<https://api.github.com/p[bad]>; rel="next""#],
            vec![
                r#"<https://api.github.com/p[bad]>; rel="prev", <https://api.github.com/p?page=2>; rel="next""#,
            ],
            vec![r#"<https://api.github.com/p?a[0]=1>; rel="next""#],
            vec![r#"<https://api.github.com/p?page=2#one#two>; rel="next""#],
            vec![r#"<https://[not-ipv6]/p?page=2>; rel="next""#],
            vec![r#"<https:api.github.com/p?page=2>; rel="next""#],
            vec![r#"<https:///api.github.com/p?page=2>; rel="next""#],
            vec![
                r#"<https:api.github.com/p?page=1>; rel=prev, <https://api.github.com/p?page=2>; rel=next"#,
            ],
            vec![
                r#"<https:///api.github.com/p?page=1>; rel=prev, <https://api.github.com/p?page=2>; rel=next"#,
            ],
            // Unsupported RFC 8288 §3.2 anchor parameters (valued or valueless, next or non-next).
            vec![
                r#"<https://api.github.com/repos/a/b/pulls/43/reviews?page=2>; rel=next; anchor="/repos/a/b/pulls/43/reviews""#,
            ],
            vec![
                r#"<https://api.github.com/p?page=2>; rel="next"; ANCHOR="/other""#,
            ],
            vec![r#"<https://api.github.com/p?page=2>; rel="next"; anchor"#],
            vec![
                r#"<https://api.github.com/p?page=1>; rel="prev"; anchor="/other", <https://api.github.com/p?page=2>; rel="next""#,
            ],
            vec![
                r#"<https://api.github.com/p?page=1>; rel="prev"; anchor, <https://api.github.com/p?page=2>; rel="next""#,
            ],
            vec![r#"</relative/only>; rel="next""#],
            vec![r#"<https://api.github.com/p?page=2>; rel=next="#],
            vec![r#"<https://api.github.com/p?page=2>; rel="prev next=""#],
            vec![r#"<https://api.github.com/p?page=2>; rel="foo"bar""#],
            vec![r#"<>; rel="next""#],
        ] {
            assert!(
                matches!(
                    parse_next_link_values(&malformed, base),
                    Err(AdapterError::Malformed { .. })
                ),
                "expected malformed for {malformed:?}"
            );
        }

        for refused in [
            r#"<https://evil.example/p?page=2>; rel="next""#,
            r#"<https://user:pass@api.github.com/p?page=2>; rel="next""#,
            r#"<https://@api.github.com/p?page=2>; rel="next""#,
            r#"<https://:@api.github.com/p?page=2>; rel="next""#,
            r#"<http://api.github.com/p?page=2>; rel="next""#,
            r#"<https://api.github.com:8443/p?page=2>; rel="next""#,
        ] {
            assert!(
                parse_next_link_values(&[refused], base)
                    .unwrap_err()
                    .is_refused(),
                "expected refused for {refused:?}"
            );
        }
    }

    #[test]
    fn parse_gh_include_response_enforces_framing_and_utf8_link_headers() {
        let (links, body) = parse_gh_include_response(
            b"HTTP/2.0 200 OK\nContent-Type: application/json\r\nLink:\t <https://api.github.com/repositories/1/pulls/2/reviews?page=2>; rel=\"next\" \t\r\n\r\n[]",
        )
        .unwrap();
        assert_eq!(
            links,
            vec![r#"<https://api.github.com/repositories/1/pulls/2/reviews?page=2>; rel="next""#]
        );
        assert_eq!(body, b"[]");

        // Valid HTTP protocol versions emitted by gh api --include.
        for valid_status in [
            "HTTP/1.0 200 OK",
            "HTTP/1.1 200 OK",
            "HTTP/2 200",
            "HTTP/2.0 200 OK",
            "HTTP/3 200",
        ] {
            let raw = format!("{valid_status}\n\r\n[]");
            let (links, body) = parse_gh_include_response(raw.as_bytes()).unwrap();
            assert!(links.is_empty());
            assert_eq!(body, b"[]");
        }

        // Non-OWS Unicode leading a Link header value is preserved so parse_next_link_values rejects it.
        let (links, _) = parse_gh_include_response(
            "HTTP/2.0 200 OK\nLink: \u{0085}<https://api.github.com/p?page=2>; rel=\"next\"\r\n\r\n[]"
                .as_bytes(),
        )
        .unwrap();
        assert!(matches!(
            parse_next_link_values(&links, "https://api.github.com"),
            Err(AdapterError::Malformed { .. })
        ));

        for bad in [
            b"[]".as_slice(),
            b"HTTP/2.0 500 Internal Server Error\n\r\n[]".as_slice(),
            b"HTTP/bogus 200 OK\n\r\n[]".as_slice(),
            b"HTTP/1 200 OK\n\r\n[]".as_slice(),
            b"HTTP/1.9 200 OK\n\r\n[]".as_slice(),
            b"HTTP/2.1 200 OK\n\r\n[]".as_slice(),
            b"HTTP/2.0  200 OK\n\r\n[]".as_slice(),
            b"HTTP/2.0 200OK\n\r\n[]".as_slice(),
            b" HTTP/2.0 200 OK\n\r\n[]".as_slice(),
            b"HTTP/2.0\t200 OK\n\r\n[]".as_slice(),
            b"HTTP/2.0\x0c200 OK\n\r\n[]".as_slice(),
            b"HTTP/2.0 200 OK\x0b\n\r\n[]".as_slice(),
            b"HTTP/2.0 200 OK\nLink: <https://api.github.com/p?page=2>; rel=\"next\"\r\n".as_slice(),
            b"HTTP/2.0 200 OK\n\tcontinuation\r\n\r\n[]".as_slice(),
            b"HTTP/2.0 200 OK\nBrokenHeaderWithoutColon\r\n\r\n[]".as_slice(),
            b"HTTP/2.0 200 OK\nBad(Name): value\r\n\r\n[]".as_slice(),
            b"HTTP/2.0 200 OK\nLink: <https://api.github.com/p?page=2>; rel=\"next\"\r\nLink: \xff\xfe\r\n\r\n[]".as_slice(),
        ] {
            assert!(
                matches!(parse_gh_include_response(bad), Err(AdapterError::Malformed { .. })),
                "expected malformed for {bad:?}"
            );
        }
    }

    #[test]
    fn reduce_owner_reviews_rejects_malformed_and_preserves_bodyless_change_requests() {
        let bodyless = reduce_owner_reviews(
            vec![RawOwnerReview {
                id: 10,
                body: None,
                submitted_at: "2026-12-30t12:00:00.500+02:00".into(),
                state: "CHANGES_REQUESTED".into(),
            }],
            vec![],
            0,
        )
        .unwrap();
        assert_eq!(bodyless.reviews.len(), 1);
        assert_eq!(bodyless.reviews[0].id, 10);
        assert_eq!(bodyless.reviews[0].state, "CHANGES_REQUESTED");
        assert_eq!(bodyless.reviews[0].body, "");
        assert_eq!(bodyless.reviews[0].submitted_at, "2026-12-30T10:00:00.5Z");

        // Conflicting duplicate review ID fails closed before approval reduction.
        assert!(matches!(
            reduce_owner_reviews(
                vec![
                    RawOwnerReview {
                        id: 10,
                        body: None,
                        submitted_at: "2026-12-30T10:00:00Z".into(),
                        state: "CHANGES_REQUESTED".into(),
                    },
                    RawOwnerReview {
                        id: 10,
                        body: None,
                        submitted_at: "2026-12-30T10:00:00Z".into(),
                        state: "APPROVED".into(),
                    },
                ],
                vec![],
                0,
            ),
            Err(AdapterError::Malformed { .. })
        ));

        // Conflicting duplicate inline comment ID fails closed even when one copy has empty body.
        assert!(matches!(
            reduce_owner_reviews(
                vec![RawOwnerReview {
                    id: 10,
                    body: Some("note".into()),
                    submitted_at: "2026-12-30T10:00:00Z".into(),
                    state: "COMMENTED".into(),
                }],
                vec![
                    RawInlineComment {
                        id: 77,
                        review: Some(10),
                        body: Some("".into()),
                        path: Some("a.rs".into()),
                        line: Some(1),
                        side: Some("RIGHT".into()),
                        original_line: Some(1),
                    },
                    RawInlineComment {
                        id: 77,
                        review: Some(10),
                        body: Some("fix this".into()),
                        path: Some("a.rs".into()),
                        line: Some(1),
                        side: Some("RIGHT".into()),
                        original_line: Some(1),
                    },
                ],
                0,
            ),
            Err(AdapterError::Malformed { .. })
        ));
    }

    #[test]
    fn close_inspection_preserves_merged_state_and_refuses_inconsistent_evidence() {
        let mut response = json!({"data":{"repository":{"pullRequest":{
            "number":42, "url":"https://github.com/acme/demo/pull/42",
            "headRefName":"order-up/test","headRefOid":"1".repeat(40),
            "baseRefName":"main","isDraft":false,"state":"OPEN","merged":false
        }}}});
        assert_eq!(
            parse_close_pr(&response, 42).unwrap().state,
            PullRequestState::Open
        );
        response["data"]["repository"]["pullRequest"]["merged"] = json!(true);
        assert!(parse_close_pr(&response, 42).is_err());
        response["data"]["repository"]["pullRequest"]["state"] = json!("MERGED");
        assert_eq!(
            parse_close_pr(&response, 42).unwrap().state,
            PullRequestState::Merged
        );
        response["data"]["repository"]["pullRequest"]["merged"] = Value::Null;
        assert!(parse_close_pr(&response, 42).is_err());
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
