//! Guards for `pr-revise` runs, which continue an existing controller-owned
//! pull request instead of starting a fresh branch from the target branch.
//!
//! A revise run is accepted only for an open, same-repository pull request
//! whose head branch is `order-up/*` and whose base is the target branch. The
//! run starts from the live PR head, pushes fast-forward commits to the same
//! branch and updates the existing PR. It never force-pushes or rewrites the
//! commits already on the PR.

use order_up_adapters::github::{LandingPrInfo, PullRequestState};
use order_up_core::forge::PrRef;
use order_up_core::lessons::{
    pr_review_inputs, pr_revise_inputs, ORDER_UP_BRANCH_PREFIX, PR_REVIEW_TASK,
};
use order_up_core::model::RunRow;
use order_up_db::ACTIVE_STAGES;

/// Appended to every rejection so the assistant knows the supported fallback.
pub const FRESH_RUN_HINT: &str =
    "Queue a normal run off the target branch instead (omit kind=\"revise\").";

/// Normalize a GitHub PR URL for comparisons (case-insensitive, no trailing slash).
pub fn normalize_pr_url(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
}

/// Parse a GitHub PR in the configured repository. Each caller decides which
/// PR number to check or retain.
pub(crate) fn parse_pr_in_repository(url: &str, repository: &str) -> Option<PrRef> {
    PrRef::parse_github_pr(url)
        .filter(|pr| pr.repo().path().as_str().eq_ignore_ascii_case(repository))
}

/// Check that a live pull request may be continued by a `pr-revise` run.
///
/// Returns a user-facing reason when the PR is not open, lives in another
/// repository or a fork, is not on a controller-owned `order-up/*` branch, or
/// does not target `base_branch`.
pub fn check_revisable_pr(
    info: &LandingPrInfo,
    repository: &str,
    base_branch: &str,
    pr_number: u64,
) -> Result<(), String> {
    let label = format!("PR #{pr_number}");
    if info.number != pr_number {
        return Err(format!(
            "{label}: GitHub returned PR #{} instead.",
            info.number
        ));
    }
    if parse_pr_in_repository(&info.url, repository).is_none() {
        return Err(format!(
            "{label} is not in the target repository `{repository}`."
        ));
    }
    if info.state != PullRequestState::Open {
        return Err(format!(
            "{label} is {}; only open pull requests can be revised.",
            info.state.as_str().to_ascii_lowercase()
        ));
    }
    if info.is_cross_repository != Some(false) {
        return Err(format!(
            "{label} has its head branch in a fork (or GitHub did not confirm it is in `{repository}`); \
             order up only pushes to branches in the target repository."
        ));
    }
    if !info.head_ref_name.starts_with(ORDER_UP_BRANCH_PREFIX)
        || info.head_ref_name.len() <= ORDER_UP_BRANCH_PREFIX.len()
    {
        return Err(format!(
            "{label} head branch `{}` is not controller-owned (`{ORDER_UP_BRANCH_PREFIX}*`); \
             order up only revises pull requests it opened.",
            info.head_ref_name
        ));
    }
    if info.base_ref_name != base_branch {
        return Err(format!(
            "{label} targets `{}`, not the target branch `{base_branch}`.",
            info.base_ref_name
        ));
    }
    let oid = info.head_ref_oid.trim();
    if oid.len() != 40 || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("{label} did not report a usable head commit."));
    }
    Ok(())
}

/// Find an in-flight run that already owns the pull request or its branch.
///
/// Runs parked in `pr_open` only observe the PR (CI, owner reviews, merge) and
/// tolerate new commits, so they do not block a revision. Read-only
/// `pr-review` runs never push and also do not block. Any other active run
/// with the same PR URL, the same published branch on the same target, or a
/// queued `pr-revise` for the same PR owns it.
pub fn conflicting_revision_owner<'a>(
    runs: &'a [RunRow],
    exclude_run_id: Option<&str>,
    target_id: &str,
    pr_url: &str,
    head_branch: &str,
) -> Option<&'a RunRow> {
    let wanted = normalize_pr_url(pr_url);
    runs.iter().find(|r| {
        if exclude_run_id == Some(r.id.as_str())
            || r.stage == "pr_open"
            || !ACTIVE_STAGES.contains(&r.stage.as_str())
            || r.is_cancelled()
        {
            return false;
        }
        let task_spec = r.task_spec.as_deref();
        if pr_review_inputs(task_spec).is_some()
            || order_up_core::lessons::run_task_kind(task_spec).as_deref() == Some(PR_REVIEW_TASK)
        {
            return false;
        }
        let same_url = r
            .pr_url
            .as_deref()
            .is_some_and(|u| normalize_pr_url(u) == wanted);
        let same_branch =
            r.target_id == target_id && r.published_branch.as_deref() == Some(head_branch);
        let queued_revise = pr_revise_inputs(task_spec).is_some_and(|rv| {
            normalize_pr_url(&rv.pr_url) == wanted
                || (r.target_id == target_id && rv.head_branch == head_branch)
        });
        same_url || same_branch || queued_revise
    })
}

/// Coder prompt section for a `pr-revise` run.
pub fn format_revise_prompt_section(
    pr_number: u64,
    pr_url: &str,
    head_branch: &str,
    pr_head: &str,
    is_remote: bool,
) -> String {
    let start = if is_remote {
        format!(
            "Check out branch `{head_branch}` and confirm its head is `{pr_head}` before editing. \
             Push your new commits to the same branch `{head_branch}` (for `buzz-job-git`, pass `--pr {pr_number}` to status, checkout and publish). \
             Report that branch in your result."
        )
    } else {
        format!(
            "The working tree is already checked out at the pull request head `{pr_head}` (branch `{head_branch}`). \
             Leave your changes in this checkout; order up commits them on top of that head."
        )
    };
    format!(
        "\n\nRevising existing pull request #{pr_number} ({pr_url}). This run continues that PR; it does not start a new one.\n\
         {start}\n\
         Add new commits on top of the existing PR commits. Do not rebase, amend, squash, reset or force-push, \
         and do not open a new pull request: order up rejects candidates that do not descend from `{pr_head}` \
         and updates PR #{pr_number} itself after verification and independent review."
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::github::LandingChecksSummary;
    use serde_json::json;

    const HEAD: &str = "0123456789abcdef0123456789abcdef01234567";

    fn info() -> LandingPrInfo {
        LandingPrInfo {
            url: "https://github.com/acme/app/pull/111".to_owned(),
            number: 111,
            state: PullRequestState::Open,
            is_draft: true,
            is_cross_repository: Some(false),
            head_ref_name: "order-up/pa-3e03eb4f-3e03eb4f".to_owned(),
            base_ref_name: "main".to_owned(),
            head_ref_oid: HEAD.to_owned(),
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
        }
    }

    fn check(i: &LandingPrInfo) -> Result<(), String> {
        check_revisable_pr(i, "acme/app", "main", 111)
    }

    #[test]
    fn accepts_open_same_repo_order_up_pr() {
        assert_eq!(check(&info()), Ok(()));
        assert_eq!(check_revisable_pr(&info(), "ACME/App", "main", 111), Ok(()));
    }

    #[test]
    fn revisable_pr_checks_the_metadata_number_and_the_url_repository() {
        let mut live = info();
        // The live check uses GitHub's number field even if the URL number differs.
        live.url = "https://github.com/Acme/APP/pull/112/".to_owned();
        assert_eq!(check(&live), Ok(()));
        for url in [
            "https://github.com/acme/other/pull/111",
            "https://github.com/acme/app/pulls/111",
            "https://github.com/acme/app/pull/0111",
            "https://github.com/acme/app/pull/111//",
            "https://github.com/acme/app/pull/18446744073709551616",
        ] {
            live.url = url.to_owned();
            assert_eq!(
                check(&live),
                Err("PR #111 is not in the target repository `acme/app`.".to_owned()),
                "{url}"
            );
        }
        live.number = 112;
        assert_eq!(
            check(&live),
            Err("PR #111: GitHub returned PR #112 instead.".to_owned())
        );
    }

    #[test]
    fn rejects_closed_merged_fork_foreign_branch_wrong_repo_and_base() {
        let mut closed = info();
        closed.state = PullRequestState::Closed;
        assert!(check(&closed).unwrap_err().contains("is closed"));

        let mut merged = info();
        merged.state = PullRequestState::Merged;
        assert!(check(&merged).unwrap_err().contains("is merged"));

        let mut fork = info();
        fork.is_cross_repository = Some(true);
        assert!(check(&fork).unwrap_err().contains("fork"));
        let mut unknown = info();
        unknown.is_cross_repository = None;
        assert!(check(&unknown).unwrap_err().contains("fork"));

        let mut human = info();
        human.head_ref_name = "feature/docs".to_owned();
        assert!(check(&human).unwrap_err().contains("not controller-owned"));

        let mut other_repo = info();
        other_repo.url = "https://github.com/other/app/pull/111".to_owned();
        assert!(check(&other_repo)
            .unwrap_err()
            .contains("not in the target repository"));

        let mut stacked = info();
        stacked.base_ref_name = "order-up/parent".to_owned();
        assert!(check(&stacked).unwrap_err().contains("targets"));

        let mut wrong_number = info();
        wrong_number.number = 112;
        assert!(check(&wrong_number).is_err());

        let mut no_head = info();
        no_head.head_ref_oid = String::new();
        assert!(check(&no_head).unwrap_err().contains("head commit"));

        let mut bare_prefix = info();
        bare_prefix.head_ref_name = ORDER_UP_BRANCH_PREFIX.to_owned();
        assert!(check(&bare_prefix)
            .unwrap_err()
            .contains("controller-owned"));
    }

    fn run(id: &str, stage: &str) -> RunRow {
        RunRow {
            id: id.to_owned(),
            issue_id: -1,
            identifier: "PA-1".to_owned(),
            title: "t".to_owned(),
            instructions: String::new(),
            fingerprint: String::new(),
            stage: stage.to_owned(),
            attempt: 1,
            created: String::new(),
            updated: String::new(),
            head: None,
            tree: None,
            agent_id: None,
            summary: String::new(),
            pr_url: None,
            cancel: 0,
            base: None,
            target_id: "app".to_owned(),
            profile_hash: String::new(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            published_head: None,
            published_branch: None,
            order_id: None,
        }
    }

    const URL: &str = "https://github.com/acme/app/pull/111";
    const BRANCH: &str = "order-up/pa-3e03eb4f-3e03eb4f";

    fn owner<'a>(runs: &'a [RunRow], exclude: Option<&str>) -> Option<&'a str> {
        conflicting_revision_owner(runs, exclude, "app", URL, BRANCH).map(|r| r.id.as_str())
    }

    #[test]
    fn pr_open_and_review_runs_do_not_block_a_revision() {
        let mut opener = run("opener", "pr_open");
        opener.pr_url = Some(URL.to_owned());
        opener.published_branch = Some(BRANCH.to_owned());
        let mut review = run("review", "reviewing");
        review.pr_url = Some(URL.to_owned());
        review.task_spec = Some(
            json!({"inputs": {"kind": PR_REVIEW_TASK, "pr_number": 111, "pr_url": URL}})
                .to_string(),
        );
        let mut done = run("done", "done");
        done.pr_url = Some(URL.to_owned());
        assert_eq!(owner(&[opener, review, done], None), None);
    }

    #[test]
    fn in_flight_owner_or_queued_revise_blocks_a_revision() {
        let mut coding = run("coding", "coding");
        coding.pr_url = Some(format!("{}/", URL.to_ascii_uppercase()));
        assert_eq!(owner(std::slice::from_ref(&coding), None), Some("coding"));
        assert_eq!(owner(std::slice::from_ref(&coding), Some("coding")), None);

        let mut branch_only = run("branch", "publication_attention");
        branch_only.published_branch = Some(BRANCH.to_owned());
        assert_eq!(owner(&[branch_only.clone()], None), Some("branch"));
        branch_only.target_id = "other".to_owned();
        assert_eq!(owner(&[branch_only], None), None);

        let mut queued = run("queued", "queued");
        queued.task_spec = Some(
            json!({"inputs": {"kind": order_up_core::lessons::PR_REVISE_TASK,
                "pr_number": 111, "pr_url": URL, "head_branch": BRANCH}})
            .to_string(),
        );
        assert_eq!(owner(&[queued.clone()], None), Some("queued"));
        queued.cancel = 1;
        assert_eq!(owner(&[queued], None), None);
    }

    #[test]
    fn prompt_forbids_history_rewrites_and_names_the_branch() {
        let remote = format_revise_prompt_section(111, URL, BRANCH, HEAD, true);
        assert!(remote.contains("--pr 111"));
        assert!(remote.contains(BRANCH));
        assert!(remote.contains("force-push"));
        let local = format_revise_prompt_section(111, URL, BRANCH, HEAD, false);
        assert!(local.contains("already checked out"));
        assert!(local.contains(HEAD));
    }
}
