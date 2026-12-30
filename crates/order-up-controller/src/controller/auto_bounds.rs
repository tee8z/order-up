//! Per-repository bounded auto-merge policy evaluation (`[targets.<id>.merge.auto_bounds]`).
//!
//! Enforced identically at BOTH `enroll_pr` (`git_enrollment.rs` / `step_publish`)
//! and `verify_land_policy_for_merge` right before `merge_pr` (`land_queue.rs`).
//! Non-qualifying PRs fail closed and remain Open (Ready for review) for human merge
//! with a crisp structured reason naming the exact bound that triggered.

use std::borrow::Cow;
use std::path::Path;

use order_up_adapters::git::{DiffFileStat, GitOps};
use order_up_adapters::github::{CommitChecksReport, GitHub, LandingPrInfo};
use order_up_core::assumptions::collect_irreversible_assumptions_from_review_detail;
use order_up_core::autonomy::infer_model_family;
use order_up_core::config::TargetProfile;
use order_up_core::git_queue::AutoMergeBounds;
use order_up_core::model::RunRow;
use order_up_db::{CodingSessionRow, OrderUpWriteDb};
use serde_json::{json, Value};

use crate::config::ControllerConfig;
use crate::stages::glob_match;

/// Decision returned by [`evaluate_auto_merge_bounds`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AutoMergeDecision {
    Allowed,
    HumanMergeRequired { bound: &'static str, reason: String },
}

impl AutoMergeDecision {
    pub(crate) fn routed(bound: &'static str, reason: impl Into<String>) -> Self {
        Self::HumanMergeRequired {
            bound,
            reason: reason.into(),
        }
    }
}

/// Deterministic inputs to [`evaluate_auto_merge_bounds`] gathered by the trusted controller.
pub(crate) struct AutoMergeEvalInput<'a> {
    pub bounds: &'a AutoMergeBounds,
    pub profile: &'a TargetProfile,
    pub info: &'a LandingPrInfo,
    pub review_detail: &'a Value,
    pub coder_provider: &'a str,
    pub coder_model: &'a str,
    pub coder_family: Option<&'a str>,
    pub diff_stats: Option<&'a [DiffFileStat]>,
    pub had_human_intervention: bool,
    pub recent_merges_in_hour: usize,
    pub main_checks: Option<Result<&'a CommitChecksReport, &'a str>>,
}

/// Pure, fail-closed evaluator for all 11 [`AutoMergeBounds`] rules.
pub(crate) fn evaluate_auto_merge_bounds(input: &AutoMergeEvalInput<'_>) -> AutoMergeDecision {
    let bounds = input.bounds;

    // 1. Carried review bound.
    let is_carried = input
        .review_detail
        .get("carried_review_from_head")
        .is_some();
    if is_carried && !bounds.allow_carried_review {
        return AutoMergeDecision::routed(
            "allow_carried_review",
            "Auto-merge skipped [allow_carried_review]: carried-forward review is not eligible; fresh review on exact head SHA required.",
        );
    }

    // 2. Independent cross-family review bound (`infer_model_family(reviewer) != infer_model_family(coder)`).
    if bounds.require_cross_family_review {
        let effective_review =
            match effective_review_json(input.review_detail, bounds.allow_carried_review) {
                Ok(review) => review,
                Err(reason) => {
                    return AutoMergeDecision::routed(
                        "require_cross_family_review",
                        format!("Auto-merge skipped [require_cross_family_review]: {reason}."),
                    );
                }
            };
        let rev_provider = effective_review
            .pointer("/reviewer/provider")
            .and_then(Value::as_str)
            .unwrap_or("");
        let rev_model = effective_review
            .pointer("/reviewer/model")
            .and_then(Value::as_str)
            .unwrap_or("");
        let coder_fam =
            infer_model_family(input.coder_provider, input.coder_model, input.coder_family);
        let reviewer_fam = infer_model_family(rev_provider, rev_model, None);
        if coder_fam.is_empty()
            || coder_fam == "unknown"
            || reviewer_fam.is_empty()
            || reviewer_fam == "unknown"
        {
            return AutoMergeDecision::routed(
                "require_cross_family_review",
                format!(
                    "Auto-merge skipped [require_cross_family_review]: unable to confirm distinct model families (coder=`{coder_fam}`, reviewer=`{reviewer_fam}`)."
                ),
            );
        }
        if coder_fam.eq_ignore_ascii_case(&reviewer_fam) {
            return AutoMergeDecision::routed(
                "require_cross_family_review",
                format!(
                    "Auto-merge skipped [require_cross_family_review]: reviewer family `{reviewer_fam}` matches coder family `{coder_fam}`."
                ),
            );
        }
    }

    // 3. Diff size (`max_files_changed`, `max_loc_changed`) & `exclude_paths` computed by controller.
    let (files_changed, loc_changed, changed_paths, paths_complete): (
        usize,
        usize,
        Vec<&str>,
        bool,
    ) = if let Some(stats) = input.diff_stats {
        let loc = stats
            .iter()
            .map(|s| s.additions.saturating_add(s.deletions))
            .fold(0usize, usize::saturating_add);
        let paths = stats.iter().map(|s| s.path.as_str()).collect();
        (stats.len(), loc, paths, true)
    } else {
        let paths: Vec<&str> = input.info.files.iter().map(String::as_str).collect();
        let distinct_paths = paths
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        match (
            input.info.changed_files,
            input.info.additions,
            input.info.deletions,
        ) {
            (Some(files_count), Some(adds), Some(dels)) => {
                let complete = !input.info.files_truncated
                    && paths.len() == files_count
                    && distinct_paths == files_count;
                (files_count, adds.saturating_add(dels), paths, complete)
            }
            // Size counts only matter when a size cap is configured; when `exclude_paths` is
            // configured without local diff stats, require explicit `changed_files` matching the
            // exact validated distinct path count to certify completeness.
            _ if bounds.files_changed_cap().is_none() && bounds.loc_changed_cap().is_none() => {
                let complete = !input.info.files_truncated
                    && input.info.changed_files.is_some_and(|files_count| {
                        paths.len() == files_count && distinct_paths == files_count
                    });
                (0, 0, paths, complete)
            }
            _ => {
                return AutoMergeDecision::routed(
                    "max_files_changed",
                    "Auto-merge skipped [max_files_changed]: controller could not compute base..head diff stats.",
                );
            }
        }
    };

    if let Some(cap) = bounds
        .files_changed_cap()
        .filter(|cap| files_changed > *cap)
    {
        return AutoMergeDecision::routed(
            "max_files_changed",
            format!(
                "Auto-merge skipped [max_files_changed]: PR changes {files_changed} files (limit: {cap})."
            ),
        );
    }

    if let Some(cap) = bounds.loc_changed_cap().filter(|cap| loc_changed > *cap) {
        return AutoMergeDecision::routed(
            "max_loc_changed",
            format!(
                "Auto-merge skipped [max_loc_changed]: PR changes {loc_changed} LOC (limit: {cap})."
            ),
        );
    }

    if !bounds.exclude_paths.is_empty() {
        if !paths_complete {
            return AutoMergeDecision::routed(
                "exclude_paths",
                "Auto-merge skipped [exclude_paths]: changed file list is incomplete or truncated; cannot verify excluded paths.",
            );
        }
        for path in &changed_paths {
            for pat in &bounds.exclude_paths {
                if glob_match(pat, path) {
                    return AutoMergeDecision::routed(
                        "exclude_paths",
                        format!(
                            "Auto-merge skipped [exclude_paths]: touches `{path}` (matched `{pat}`)."
                        ),
                    );
                }
            }
        }
    }

    // 4. Signed commits bound.
    if bounds.require_signed_commits && input.info.all_commits_signed != Some(true) {
        return AutoMergeDecision::routed(
            "require_signed_commits",
            "Auto-merge skipped [require_signed_commits]: PR contains unsigned or unverified commits.",
        );
    }

    // 5. Unresolved review threads bound.
    if bounds.require_zero_unresolved_threads {
        match input.info.unresolved_review_threads {
            Some(0) => {}
            Some(n) => {
                return AutoMergeDecision::routed(
                    "require_zero_unresolved_threads",
                    format!(
                        "Auto-merge skipped [require_zero_unresolved_threads]: PR has {n} unresolved review thread(s)."
                    ),
                );
            }
            None => {
                return AutoMergeDecision::routed(
                    "require_zero_unresolved_threads",
                    "Auto-merge skipped [require_zero_unresolved_threads]: unresolved review thread status is unavailable.",
                );
            }
        }
    }

    // 6. Zero human calls (`needs_you` or `order_amendments`) bound.
    if bounds.require_zero_human_calls && input.had_human_intervention {
        return AutoMergeDecision::routed(
            "require_zero_human_calls",
            "Auto-merge skipped [require_zero_human_calls]: run had human intervention (needs_you or order amendment).",
        );
    }

    // 7. Per-repo hourly merge rate limit (`0` = unlimited).
    if let Some(cap) = bounds
        .merges_per_hour_cap()
        .filter(|cap| input.recent_merges_in_hour >= *cap)
    {
        return AutoMergeDecision::routed(
            "max_merges_per_hour",
            format!(
                "Auto-merge skipped [max_merges_per_hour]: repository reached hourly merge cap ({}/{cap}).",
                input.recent_merges_in_hour
            ),
        );
    }

    // 8. Circuit breaker: pause when base branch (`main`) CI is red.
    if bounds.pause_on_main_red {
        match input.main_checks {
            Some(Ok(report)) => {
                if report.incomplete_or_contradictory {
                    return AutoMergeDecision::routed(
                        "pause_on_main_red",
                        format!(
                            "Auto-merge skipped [pause_on_main_red]: base branch `{}` CI status is incomplete or contradictory.",
                            input.profile.branch
                        ),
                    );
                }
                let mut red: Vec<&str> = report.failed.iter().map(|f| f.name.as_str()).collect();
                for (name, run) in &report.actions_runs {
                    if run.status == "completed"
                        && matches!(
                            run.conclusion.as_deref(),
                            Some(
                                "failure"
                                    | "timed_out"
                                    | "cancelled"
                                    | "action_required"
                                    | "startup_failure"
                            )
                        )
                        && !red.contains(&name.as_str())
                    {
                        red.push(name.as_str());
                    }
                }
                if !red.is_empty() {
                    let sanitized_red: Vec<String> = red
                        .iter()
                        .map(|name| order_up_core::expediter::sanitize_display_text(name))
                        .collect();
                    return AutoMergeDecision::routed(
                        "pause_on_main_red",
                        format!(
                            "Auto-merge skipped [pause_on_main_red]: base branch `{}` CI is red ({}).",
                            input.profile.branch,
                            sanitized_red.join(", ")
                        ),
                    );
                }
            }
            Some(Err(_)) => {
                return AutoMergeDecision::routed(
                    "pause_on_main_red",
                    format!(
                        "Auto-merge skipped [pause_on_main_red]: failed to verify base branch `{}` CI status.",
                        input.profile.branch
                    ),
                );
            }
            None => {
                return AutoMergeDecision::routed(
                    "pause_on_main_red",
                    format!(
                        "Auto-merge skipped [pause_on_main_red]: base branch `{}` CI status unavailable.",
                        input.profile.branch
                    ),
                );
            }
        }
    }

    // 9. Irreversible assumptions bound (undo-tier gate in code).
    if bounds.block_irreversible_assumptions {
        match collect_irreversible_assumptions_from_review_detail(input.review_detail) {
            Ok(hits) if hits.is_empty() => {}
            Ok(hits) => {
                let first = &hits[0];
                let extra = if hits.len() > 1 {
                    format!(" (+{} more)", hits.len() - 1)
                } else {
                    String::new()
                };
                return AutoMergeDecision::routed(
                    "block_irreversible_assumptions",
                    format!(
                        "Auto-merge skipped [block_irreversible_assumptions]: {} flagged an irreversible assumption at `{}` ({}){extra}.",
                        first.source,
                        first.location(),
                        first.decision
                    ),
                );
            }
            Err(err) => {
                return AutoMergeDecision::routed(
                    "block_irreversible_assumptions",
                    format!(
                        "Auto-merge skipped [block_irreversible_assumptions]: could not verify assumptions ({err})."
                    ),
                );
            }
        }
    }

    AutoMergeDecision::Allowed
}

fn effective_review_json(
    review_detail: &Value,
    allow_carried: bool,
) -> Result<Cow<'_, Value>, String> {
    if !review_detail.is_object() {
        return Err("review detail is not a JSON object".to_owned());
    }
    if review_detail.get("carried_review_from_head").is_some() {
        if !allow_carried {
            return Err("carried review is not permitted by auto-merge bounds".to_owned());
        }
        let raw_prior = review_detail
            .get("prior_review_detail")
            .and_then(Value::as_str)
            .ok_or_else(|| "carried review is missing string prior_review_detail".to_owned())?;
        let parsed =
            order_up_core::expediter::parse_json_no_duplicate_keys(raw_prior).map_err(|_| {
                "carried prior_review_detail is malformed or contains duplicate keys".to_owned()
            })?;
        if !parsed.is_object() {
            return Err("carried prior_review_detail is not a JSON object".to_owned());
        }
        if parsed.get("carried_review_from_head").is_some()
            || parsed.get("prior_review_detail").is_some()
        {
            return Err("nested carried review details are not permitted".to_owned());
        }
        return Ok(Cow::Owned(parsed));
    }
    if review_detail.get("prior_review_detail").is_some() {
        return Err("fresh review detail unexpectedly contains prior_review_detail".to_owned());
    }
    Ok(Cow::Borrowed(review_detail))
}

pub(crate) fn routed_setting_key(run_id: &str, head: &str) -> String {
    order_up_core::expediter::auto_merge_routed_setting_key(run_id, head)
}

/// Record that a PR was intentionally left Open (Ready for review) for human merge
/// due to a specific `AutoMergeBounds` rule, without closing or demoting the PR.
pub(crate) async fn record_human_merge_routing(
    db: &OrderUpWriteDb,
    run: &RunRow,
    head: &str,
    pr_url: &str,
    bound: &str,
    reason: &str,
) -> anyhow::Result<()> {
    let head_lower = head.trim().to_ascii_lowercase();
    let safe_reason = order_up_core::expediter::sanitize_display_text(reason);
    db.set_setting(
        routed_setting_key(&run.id, &head_lower),
        json!({
            "run_id": run.id,
            "head": head_lower,
            "pr_url": pr_url,
            "bound": bound,
            "reason": safe_reason,
        }),
    )
    .await?;
    let _ = db
        .update_waiting_summary(
            run.id.clone(),
            run.attempt,
            "pr_open".to_owned(),
            format!(
                "Pull request open (ready for review): {pr_url}\n\n{safe_reason} PR remains open for human merge."
            ),
        )
        .await;
    Ok(())
}

/// Gather live controller-computed inputs and evaluate `AutoMergeBounds` for `(run, head, info)`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn evaluate_auto_merge_bounds_live(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    git: &GitOps,
    profile: &TargetProfile,
    run: &RunRow,
    head: &str,
    info: &LandingPrInfo,
    review_detail: &Value,
    coding: &CodingSessionRow,
) -> anyhow::Result<AutoMergeDecision> {
    let Some(bounds) = profile.merge.active_auto_bounds() else {
        return Ok(AutoMergeDecision::Allowed);
    };

    let work_dir = config
        .state
        .join("work")
        .join(&run.id)
        .join(run.attempt.to_string());
    let diff_stats = compute_controller_diff_stats(git, &work_dir, run.base.as_deref(), head).await;

    let had_human_intervention = if bounds.require_zero_human_calls {
        db.read_handle()
            .run_had_human_intervention(&run.id, run.order_id.as_deref())
            .await?
    } else {
        false
    };

    let recent_merges_in_hour = {
        let since = db.now() - time::Duration::hours(1);
        db.read_handle()
            .count_recent_land_merges(&profile.repository, since)
            .await?
    };

    let main_checks_owned = if bounds.pause_on_main_red {
        Some(
            github
                .commit_checks(&profile.repository, &profile.branch)
                .await
                .map_err(|e| e.to_string()),
        )
    } else {
        None
    };
    let main_checks = main_checks_owned
        .as_ref()
        .map(|res| res.as_ref().map_err(String::as_str));

    Ok(evaluate_auto_merge_bounds(&AutoMergeEvalInput {
        bounds,
        profile,
        info,
        review_detail,
        coder_provider: &coding.provider,
        coder_model: &coding.model,
        coder_family: coding.coder_family.as_deref(),
        diff_stats: diff_stats.as_deref(),
        had_human_intervention,
        recent_merges_in_hour,
        main_checks,
    }))
}

async fn compute_controller_diff_stats(
    git: &GitOps,
    work_dir: &Path,
    base: Option<&str>,
    head: &str,
) -> Option<Vec<DiffFileStat>> {
    let base = base?;
    if !work_dir.exists() {
        return None;
    }
    git.diff_numstat(work_dir, base, head).await.ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::github::{FailedCheckDetail, LandingChecksSummary, PullRequestState};
    use order_up_core::git_queue::MergePolicy;

    fn sample_profile() -> TargetProfile {
        TargetProfile {
            name: "Backend".into(),
            project: "BACK".into(),
            repository: "acme/backend".into(),
            branch: "main".into(),
            status_context: None,
            deployment: "Manual".into(),
            manifest: None,
            signoff: false,
            merge_method: None,
            merge: MergePolicy {
                auto_bounds: Some(AutoMergeBounds {
                    enabled: true,
                    max_files_changed: 10,
                    max_loc_changed: 250,
                    max_merges_per_hour: 3,
                    ..AutoMergeBounds::default()
                }),
                ..MergePolicy::default()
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
        }
    }

    fn sample_info() -> LandingPrInfo {
        LandingPrInfo {
            url: "https://github.com/acme/backend/pull/10".into(),
            number: 10,
            state: PullRequestState::Open,
            is_draft: false,
            is_cross_repository: Some(false),
            head_ref_name: "order-up/task-1".into(),
            base_ref_name: "main".into(),
            head_ref_oid: "a".repeat(40),
            mergeable: "MERGEABLE".into(),
            merge_state_status: "CLEAN".into(),
            review_decision: None,
            review_decision_invalid: false,
            checks: LandingChecksSummary {
                passed: 1,
                pending: 0,
                failed: Vec::new(),
                incomplete: false,
                rollup_absent: false,
            },
            changed_files: Some(2),
            additions: Some(20),
            deletions: Some(5),
            files: vec!["src/lib.rs".into(), "src/util.rs".into()],
            files_truncated: false,
            all_commits_signed: Some(true),
            unresolved_review_threads: Some(0),
            squash_commit_body: None,
        }
    }

    fn sample_review() -> Value {
        json!({
            "role": "review",
            "coder": { "provider": "codex", "model": "gpt-5.3-codex" },
            "reviewer": { "provider": "claude", "model": "claude-opus-4-6" },
        })
    }

    fn sample_stats() -> Vec<DiffFileStat> {
        vec![
            DiffFileStat {
                path: "src/lib.rs".into(),
                additions: 20,
                deletions: 5,
                is_binary: false,
            },
            DiffFileStat {
                path: "src/util.rs".into(),
                additions: 10,
                deletions: 0,
                is_binary: false,
            },
        ]
    }

    #[test]
    fn allows_qualifying_pr_and_enforces_every_auto_merge_bound() {
        let profile = sample_profile();
        let bounds = profile.merge.active_auto_bounds().unwrap().clone();
        let info = sample_info();
        let review = sample_review();
        let stats = sample_stats();
        let green = CommitChecksReport {
            passed: vec!["test".into()],
            ..Default::default()
        };

        let base_input = || AutoMergeEvalInput {
            bounds: &bounds,
            profile: &profile,
            info: &info,
            review_detail: &review,
            coder_provider: "codex",
            coder_model: "gpt-5.3-codex",
            coder_family: Some("openai"),
            diff_stats: Some(&stats),
            had_human_intervention: false,
            recent_merges_in_hour: 0,
            main_checks: Some(Ok(&green)),
        };

        assert_eq!(
            evaluate_auto_merge_bounds(&base_input()),
            AutoMergeDecision::Allowed
        );

        // 1. max_files_changed
        let many_files: Vec<DiffFileStat> = (0..11)
            .map(|i| DiffFileStat {
                path: format!("src/f{i}.rs"),
                additions: 1,
                deletions: 0,
                is_binary: false,
            })
            .collect();
        let mut inp = base_input();
        inp.diff_stats = Some(&many_files);
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "max_files_changed",
                ..
            }
        ));

        // 2. max_loc_changed
        let big_loc = vec![DiffFileStat {
            path: "src/lib.rs".into(),
            additions: 200,
            deletions: 60,
            is_binary: false,
        }];
        let mut inp = base_input();
        inp.diff_stats = Some(&big_loc);
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "max_loc_changed",
                ..
            }
        ));

        // 3. exclude_paths
        for sensitive in [
            ".github/workflows/ci.yml",
            ".order-up.toml",
            "deploy/charts/values.yaml",
            "migrations/001_init.sql",
            "docker/Dockerfile.prod",
            "nix/flake.nix",
            "crates/app/src/auth/login.rs",
            "crates/app/src/security/keys.rs",
            "crates/sdk/src/isolation.rs",
            "crates/reaper/src/job_binding.rs",
            "Cargo.toml",
            "Cargo.lock",
            "package.json",
            "pnpm-lock.yaml",
            "flake.lock",
        ] {
            let touched = vec![DiffFileStat {
                path: sensitive.into(),
                additions: 1,
                deletions: 0,
                is_binary: false,
            }];
            let mut inp = base_input();
            inp.diff_stats = Some(&touched);
            assert!(
                matches!(
                    evaluate_auto_merge_bounds(&inp),
                    AutoMergeDecision::HumanMergeRequired {
                        bound: "exclude_paths",
                        ..
                    }
                ),
                "expected {sensitive} to be excluded"
            );
        }

        // 4. require_cross_family_review
        let same_family_review = json!({
            "role": "review",
            "coder": { "provider": "codex", "model": "gpt-5.3-codex" },
            "reviewer": { "provider": "openai", "model": "gpt-5.4" },
        });
        let mut inp = base_input();
        inp.review_detail = &same_family_review;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_cross_family_review",
                ..
            }
        ));

        // 4b. Fresh same-family review smuggling a stray cross-family `prior_review_detail`
        // (without `carried_review_from_head`) MUST fail closed under `require_cross_family_review`.
        let smuggled_prior = json!({
            "role": "review",
            "coder": { "provider": "codex", "model": "gpt-5.3-codex" },
            "reviewer": { "provider": "openai", "model": "gpt-5.4" },
            "prior_review_detail": serde_json::to_string(&review).unwrap(),
        });
        let mut inp = base_input();
        inp.review_detail = &smuggled_prior;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_cross_family_review",
                ..
            }
        ));

        // 5. allow_carried_review = false
        let carried_review = json!({
            "role": "review",
            "carried_review_from_head": "b".repeat(40),
            "prior_review_detail": serde_json::to_string(&review).unwrap(),
        });
        let mut inp = base_input();
        inp.review_detail = &carried_review;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "allow_carried_review",
                ..
            }
        ));

        // 6. require_signed_commits
        let mut unsigned_info = sample_info();
        unsigned_info.all_commits_signed = Some(false);
        let mut inp = base_input();
        inp.info = &unsigned_info;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_signed_commits",
                ..
            }
        ));

        // 7. require_zero_unresolved_threads
        let mut threads_info = sample_info();
        threads_info.unresolved_review_threads = Some(2);
        let mut inp = base_input();
        inp.info = &threads_info;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_zero_unresolved_threads",
                ..
            }
        ));

        // 8. require_zero_human_calls
        let mut inp = base_input();
        inp.had_human_intervention = true;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_zero_human_calls",
                ..
            }
        ));

        // 9. max_merges_per_hour
        let mut inp = base_input();
        inp.recent_merges_in_hour = 3;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "max_merges_per_hour",
                ..
            }
        ));

        // 10. pause_on_main_red
        let red = CommitChecksReport {
            failed: vec![FailedCheckDetail {
                name: "ci/test".into(),
                conclusion: "failure".into(),
                details_url: None,
                summary: None,
            }],
            ..Default::default()
        };
        let mut inp = base_input();
        inp.main_checks = Some(Ok(&red));
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "pause_on_main_red",
                ..
            }
        ));

        // Fail closed when main CI status fetch fails.
        let mut inp = base_input();
        inp.main_checks = Some(Err("github 503"));
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "pause_on_main_red",
                ..
            }
        ));

        // 11. block_irreversible_assumptions: easy/costly allowed, irreversible from reviewer/second_reviewer/coder blocks.
        let easy_and_costly = json!({
            "role": "review",
            "coder": {
                "provider": "codex",
                "model": "gpt-5.3-codex",
                "assumptions": [{
                    "file": "src/lib.rs", "line": 10, "decision": "Cache for 5m",
                    "basis": "Existing TTL", "impact": "Stale reads",
                    "confidence": "high", "reversibility": "easy"
                }]
            },
            "reviewer": { "provider": "claude", "model": "claude-opus-4-6" },
            "verdict": {
                "assumptions": [{
                    "file": "src/util.rs", "line": 22, "decision": "Rename column",
                    "basis": "Schema cleanup", "impact": "Needs backfill",
                    "confidence": "medium", "reversibility": "costly"
                }]
            }
        });
        let mut inp = base_input();
        inp.review_detail = &easy_and_costly;
        assert_eq!(evaluate_auto_merge_bounds(&inp), AutoMergeDecision::Allowed);

        let irreversible_reviewer = json!({
            "role": "review",
            "coder": { "provider": "codex", "model": "gpt-5.3-codex" },
            "reviewer": { "provider": "claude", "model": "claude-opus-4-6" },
            "verdict": {
                "assumptions": [{
                    "file": "src/lib.rs", "line": 42, "decision": "Hard-delete expired rows",
                    "basis": "Disk quota", "impact": "Deleted rows cannot be restored",
                    "confidence": "medium", "reversibility": "irreversible"
                }]
            }
        });
        let mut inp = base_input();
        inp.review_detail = &irreversible_reviewer;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "block_irreversible_assumptions",
                ref reason,
            } if reason.contains("reviewer") && reason.contains("src/lib.rs:42")
        ));

        let irreversible_coder = json!({
            "role": "review",
            "coder": {
                "provider": "codex",
                "model": "gpt-5.3-codex",
                "assumptions": [{
                    "file": "src/util.rs", "line": 7, "decision": "Drop legacy index",
                    "basis": "Cleanup", "impact": "No rollback path",
                    "confidence": "high", "reversibility": "irreversible"
                }]
            },
            "reviewer": { "provider": "claude", "model": "claude-opus-4-6" }
        });
        let mut inp = base_input();
        inp.review_detail = &irreversible_coder;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "block_irreversible_assumptions",
                ref reason,
            } if reason.contains("coder") && reason.contains("src/util.rs:7")
        ));

        let irreversible_second = json!({
            "role": "review",
            "coder": { "provider": "codex", "model": "gpt-5.3-codex" },
            "reviewer": { "provider": "claude", "model": "claude-opus-4-6" },
            "second_review": {
                "verdict": {
                    "assumptions": [{
                        "file": "src/lib.rs", "line": 99, "decision": "Send external webhook",
                        "basis": "Event hook", "impact": "External side effect",
                        "confidence": "medium", "reversibility": "irreversible"
                    }]
                }
            }
        });
        let mut inp = base_input();
        inp.review_detail = &irreversible_second;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "block_irreversible_assumptions",
                ref reason,
            } if reason.contains("second_reviewer") && reason.contains("src/lib.rs:99")
        ));

        // Fail closed on malformed assumptions metadata or unverified coder disclosures.
        let malformed_assumptions = json!({
            "role": "review",
            "coder": { "provider": "codex", "model": "gpt-5.3-codex" },
            "reviewer": { "provider": "claude", "model": "claude-opus-4-6" },
            "verdict": { "assumptions": "corrupt" }
        });
        let mut inp = base_input();
        inp.review_detail = &malformed_assumptions;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "block_irreversible_assumptions",
                ..
            }
        ));

        let unverified_coder = json!({
            "role": "review",
            "coder": {
                "provider": "codex",
                "model": "gpt-5.3-codex",
                "assumptions_unverified": true
            },
            "reviewer": { "provider": "claude", "model": "claude-opus-4-6" }
        });
        let mut inp = base_input();
        inp.review_detail = &unverified_coder;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "block_irreversible_assumptions",
                ..
            }
        ));

        // Persisted sibling `reviewer_assumptions_unverified` keeps `verdict` valid for
        // `evaluate_verdict` round-trips (as used by `git_enrollment.rs`) while still
        // routing to human merge by default and respecting `block_irreversible_assumptions = false`.
        let persisted_unverified_reviewer = json!({
            "role": "review",
            "coder": { "provider": "codex", "model": "gpt-5.3-codex" },
            "reviewer": { "provider": "claude", "model": "claude-opus-4-6" },
            "reviewer_assumptions_unverified": true,
            "verdict": {
                "verdict": "pass",
                "findings": [],
                "test_integrity": {
                    "weakened": false,
                    "hardcoded_or_special_cased": false,
                    "notes": "ok"
                },
                "within_task_scope": true
            }
        });
        assert_eq!(
            order_up_adapters::paseo::evaluate_verdict(
                &persisted_unverified_reviewer["verdict"],
                &[]
            )
            .unwrap()
            .1,
            "pass"
        );
        let mut inp = base_input();
        inp.review_detail = &persisted_unverified_reviewer;
        assert!(matches!(
            evaluate_auto_merge_bounds(&inp),
            AutoMergeDecision::HumanMergeRequired {
                bound: "block_irreversible_assumptions",
                ..
            }
        ));
        let allow_unverified = AutoMergeBounds {
            block_irreversible_assumptions: false,
            ..bounds.clone()
        };
        inp.bounds = &allow_unverified;
        assert_eq!(evaluate_auto_merge_bounds(&inp), AutoMergeDecision::Allowed);

        // Opting out with `block_irreversible_assumptions = false` allows irreversible assumptions.
        let allow_irreversible = AutoMergeBounds {
            block_irreversible_assumptions: false,
            ..bounds.clone()
        };
        let mut inp = base_input();
        inp.bounds = &allow_irreversible;
        inp.review_detail = &irreversible_reviewer;
        assert_eq!(evaluate_auto_merge_bounds(&inp), AutoMergeDecision::Allowed);
    }

    #[test]
    fn default_bounds_leave_size_and_hourly_caps_unlimited_but_keep_signing() {
        let profile = sample_profile();
        let bounds = AutoMergeBounds {
            enabled: true,
            ..AutoMergeBounds::default()
        };
        assert_eq!(bounds.files_changed_cap(), None);
        assert_eq!(bounds.loc_changed_cap(), None);
        assert_eq!(bounds.merges_per_hour_cap(), None);
        let review = sample_review();
        let green = CommitChecksReport {
            passed: vec!["test".into()],
            ..Default::default()
        };
        let huge: Vec<DiffFileStat> = (0..500)
            .map(|i| DiffFileStat {
                path: format!("src/f{i}.rs"),
                additions: 100,
                deletions: 40,
                is_binary: false,
            })
            .collect();
        let info = sample_info();
        let input = |info: &LandingPrInfo| -> AutoMergeDecision {
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &bounds,
                profile: &profile,
                info,
                review_detail: &review,
                coder_provider: "codex",
                coder_model: "gpt-5.3-codex",
                coder_family: Some("openai"),
                diff_stats: Some(&huge),
                had_human_intervention: false,
                recent_merges_in_hour: 1_000,
                main_checks: Some(Ok(&green)),
            })
        };
        assert_eq!(input(&info), AutoMergeDecision::Allowed);

        // Git commit signing stays enforced.
        let mut unsigned = sample_info();
        unsigned.all_commits_signed = Some(false);
        assert!(matches!(
            input(&unsigned),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_signed_commits",
                ..
            }
        ));

        // Missing size counts do not block when no size cap is configured.
        let mut no_counts = sample_info();
        no_counts.changed_files = None;
        no_counts.additions = None;
        no_counts.deletions = None;
        let no_excludes = AutoMergeBounds {
            enabled: true,
            exclude_paths: Vec::new(),
            ..AutoMergeBounds::default()
        };
        assert_eq!(
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &no_excludes,
                profile: &profile,
                info: &no_counts,
                review_detail: &review,
                coder_provider: "codex",
                coder_model: "gpt-5.3-codex",
                coder_family: Some("openai"),
                diff_stats: None,
                had_human_intervention: false,
                recent_merges_in_hour: 0,
                main_checks: Some(Ok(&green)),
            }),
            AutoMergeDecision::Allowed
        );
    }

    #[test]
    fn cross_family_bound_catches_same_family_model_behind_arbitrary_gateway_alias() {
        let profile = sample_profile();
        let bounds = AutoMergeBounds {
            enabled: true,
            require_cross_family_review: true,
            exclude_paths: Vec::new(),
            ..AutoMergeBounds::default()
        };
        let info = sample_info();
        let green = CommitChecksReport {
            passed: vec!["test".into()],
            ..Default::default()
        };

        let same_family_gateway_review = serde_json::json!({
            "reviewer": {
                "provider": "kitchen-gateway",
                "model": "gateway/kimi-k3-1-pro"
            }
        });
        assert!(matches!(
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &bounds,
                profile: &profile,
                info: &info,
                review_detail: &same_family_gateway_review,
                coder_provider: "kitchen-openrouter",
                coder_model: "openrouter/moonshotai/kimi-k3-1-pro",
                coder_family: Some("moonshotai"),
                diff_stats: None,
                had_human_intervention: false,
                recent_merges_in_hour: 0,
                main_checks: Some(Ok(&green)),
            }),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_cross_family_review",
                ..
            }
        ));

        let cross_family_gateway_review = serde_json::json!({
            "reviewer": {
                "provider": "kitchen-gateway",
                "model": "gateway/glm-5-3"
            }
        });
        assert_eq!(
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &bounds,
                profile: &profile,
                info: &info,
                review_detail: &cross_family_gateway_review,
                coder_provider: "kitchen-openrouter",
                coder_model: "openrouter/moonshotai/kimi-k3-1-pro",
                coder_family: Some("moonshotai"),
                diff_stats: None,
                had_human_intervention: false,
                recent_merges_in_hour: 0,
                main_checks: Some(Ok(&green)),
            }),
            AutoMergeDecision::Allowed
        );

        // Equivalent family aliases (`z-ai` vs `zai`, `meta-llama` vs `meta`) must
        // normalize identically across stored coder_family, 3-part catalog slugs,
        // and 2-part gateway inference.
        assert!(matches!(
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &bounds,
                profile: &profile,
                info: &info,
                review_detail: &cross_family_gateway_review,
                coder_provider: "kitchen-openrouter",
                coder_model: "openrouter/z-ai/glm-5-3",
                coder_family: Some("z-ai"),
                diff_stats: None,
                had_human_intervention: false,
                recent_merges_in_hour: 0,
                main_checks: Some(Ok(&green)),
            }),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_cross_family_review",
                ..
            }
        ));

        let llama_gateway_review = serde_json::json!({
            "reviewer": {
                "provider": "kitchen-gateway",
                "model": "gateway/llama-4-maverick"
            }
        });
        assert!(matches!(
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &bounds,
                profile: &profile,
                info: &info,
                review_detail: &llama_gateway_review,
                coder_provider: "kitchen-openrouter",
                coder_model: "openrouter/meta-llama/llama-4-scout",
                coder_family: Some("meta-llama"),
                diff_stats: None,
                had_human_intervention: false,
                recent_merges_in_hour: 0,
                main_checks: Some(Ok(&green)),
            }),
            AutoMergeDecision::HumanMergeRequired {
                bound: "require_cross_family_review",
                ..
            }
        ));

        // Bare unknown-composition IDs (orchestrators and unversioned `gemini-pro`)
        // must NOT satisfy `require_cross_family_review` against an Anthropic coder
        // regardless of the configured provider alias (including `kitchen-google`).
        for provider_alias in [
            "kitchen-antigravity",
            "kitchen-antigravity-real",
            "kitchen-google",
            "kitchen-custom",
        ] {
            for unknown_model in ["gemini-pro-orchestrator", "gemini-pro"] {
                let agy_orchestrator_review = serde_json::json!({
                    "reviewer": {
                        "provider": provider_alias,
                        "model": unknown_model
                    }
                });
                assert!(matches!(
                    evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                        bounds: &bounds,
                        profile: &profile,
                        info: &info,
                        review_detail: &agy_orchestrator_review,
                        coder_provider: "kitchen-claude",
                        coder_model: "claude-opus-5-5",
                        coder_family: Some("anthropic"),
                        diff_stats: None,
                        had_human_intervention: false,
                        recent_merges_in_hour: 0,
                        main_checks: Some(Ok(&green)),
                    }),
                    AutoMergeDecision::HumanMergeRequired {
                        bound: "require_cross_family_review",
                        ..
                    }
                ));
            }
        }
    }

    #[test]
    fn graphql_files_fallback_requires_exact_validated_count_and_sanitizes_main_red_reasons() {
        let profile = sample_profile();
        let review = sample_review();
        let green = CommitChecksReport {
            passed: vec!["test".into()],
            ..Default::default()
        };

        // 1. GraphQL fallback with `changed_files = Some(2)` but only 1 path (e.g., second node
        // was malformed) MUST fail closed for `exclude_paths` even when `files_truncated` is false.
        let mut partial_files = sample_info();
        partial_files.changed_files = Some(2);
        partial_files.files = vec!["src/lib.rs".into()];
        partial_files.files_truncated = false;
        let exclude_bounds = AutoMergeBounds {
            enabled: true,
            exclude_paths: vec!["infra/**".into()],
            ..AutoMergeBounds::default()
        };
        assert!(matches!(
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &exclude_bounds,
                profile: &profile,
                info: &partial_files,
                review_detail: &review,
                coder_provider: "codex",
                coder_model: "gpt-5.3-codex",
                coder_family: Some("openai"),
                diff_stats: None,
                had_human_intervention: false,
                recent_merges_in_hour: 0,
                main_checks: Some(Ok(&green)),
            }),
            AutoMergeDecision::HumanMergeRequired {
                bound: "exclude_paths",
                ..
            }
        ));

        // 1b. Duplicate paths matching `changed_files = 2` (only 1 distinct path) MUST also fail
        // closed for `exclude_paths`.
        let mut dup_files = sample_info();
        dup_files.changed_files = Some(2);
        dup_files.files = vec!["src/lib.rs".into(), "src/lib.rs".into()];
        dup_files.files_truncated = false;
        assert!(matches!(
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &exclude_bounds,
                profile: &profile,
                info: &dup_files,
                review_detail: &review,
                coder_provider: "codex",
                coder_model: "gpt-5.3-codex",
                coder_family: Some("openai"),
                diff_stats: None,
                had_human_intervention: false,
                recent_merges_in_hour: 0,
                main_checks: Some(Ok(&green)),
            }),
            AutoMergeDecision::HumanMergeRequired {
                bound: "exclude_paths",
                ..
            }
        ));

        // 2. Missing `changed_files` with `exclude_paths` and no size cap MUST also fail closed.
        let mut no_count_info = sample_info();
        no_count_info.changed_files = None;
        no_count_info.additions = None;
        no_count_info.deletions = None;
        assert!(matches!(
            evaluate_auto_merge_bounds(&AutoMergeEvalInput {
                bounds: &exclude_bounds,
                profile: &profile,
                info: &no_count_info,
                review_detail: &review,
                coder_provider: "codex",
                coder_model: "gpt-5.3-codex",
                coder_family: Some("openai"),
                diff_stats: None,
                had_human_intervention: false,
                recent_merges_in_hour: 0,
                main_checks: Some(Ok(&green)),
            }),
            AutoMergeDecision::HumanMergeRequired {
                bound: "exclude_paths",
                ..
            }
        ));

        // 3. `pause_on_main_red` MUST strip URL credentials from failing check names and MUST NOT
        // interpolate raw adapter errors into the persisted routing reason.
        let main_red_bounds = AutoMergeBounds {
            enabled: true,
            pause_on_main_red: true,
            exclude_paths: Vec::new(),
            ..AutoMergeBounds::default()
        };
        let cred_red = CommitChecksReport {
            failed: vec![FailedCheckDetail {
                name: "ci https://alice:topsecret_pw@ci.example.com/job/42".into(),
                conclusion: "failure".into(),
                details_url: None,
                summary: None,
            }],
            ..Default::default()
        };
        let info = sample_info();
        let dec_red = evaluate_auto_merge_bounds(&AutoMergeEvalInput {
            bounds: &main_red_bounds,
            profile: &profile,
            info: &info,
            review_detail: &review,
            coder_provider: "codex",
            coder_model: "gpt-5.3-codex",
            coder_family: Some("openai"),
            diff_stats: None,
            had_human_intervention: false,
            recent_merges_in_hour: 0,
            main_checks: Some(Ok(&cred_red)),
        });
        match dec_red {
            AutoMergeDecision::HumanMergeRequired { bound, reason } => {
                assert_eq!(bound, "pause_on_main_red");
                assert!(
                    !reason.contains("topsecret_pw") && !reason.contains("alice:"),
                    "URL credentials must be sanitized out of pause_on_main_red reason: {reason}"
                );
            }
            other => panic!("expected HumanMergeRequired, got {other:?}"),
        }

        let dec_err = evaluate_auto_merge_bounds(&AutoMergeEvalInput {
            bounds: &main_red_bounds,
            profile: &profile,
            info: &info,
            review_detail: &review,
            coder_provider: "codex",
            coder_model: "gpt-5.3-codex",
            coder_family: Some("openai"),
            diff_stats: None,
            had_human_intervention: false,
            recent_merges_in_hour: 0,
            main_checks: Some(Err(
                "raw adapter diagnostic https://bob:secret_tok@internal.host/srv/private/path",
            )),
        });
        match dec_err {
            AutoMergeDecision::HumanMergeRequired { bound, reason } => {
                assert_eq!(bound, "pause_on_main_red");
                assert!(
                    !reason.contains("secret_tok")
                        && !reason.contains("/srv/private/path")
                        && !reason.contains("internal.host"),
                    "raw adapter error must never leak into pause_on_main_red reason: {reason}"
                );
            }
            other => panic!("expected HumanMergeRequired, got {other:?}"),
        }

        // 4. `pause_on_main_red` MUST catch a failing commit status sharing the same name as a
        // passing check run AND reject incomplete/contradictory base-branch commit reports.
        let same_name_status_red = order_up_adapters::github::parse_commit_checks(
            &json!({
                "check_runs": [{
                    "id": 10,
                    "name": "ci",
                    "status": "completed",
                    "conclusion": "success",
                    "app": {"id": 15368}
                }]
            }),
            Some(&json!({
                "state": "failure",
                "total_count": 1,
                "statuses": [{
                    "context": "ci",
                    "state": "failure",
                    "description": "legacy status failed"
                }]
            })),
        );
        let dec_same_name = evaluate_auto_merge_bounds(&AutoMergeEvalInput {
            bounds: &main_red_bounds,
            profile: &profile,
            info: &info,
            review_detail: &review,
            coder_provider: "codex",
            coder_model: "gpt-5.3-codex",
            coder_family: Some("openai"),
            diff_stats: None,
            had_human_intervention: false,
            recent_merges_in_hour: 0,
            main_checks: Some(Ok(&same_name_status_red)),
        });
        assert!(
            matches!(
                dec_same_name,
                AutoMergeDecision::HumanMergeRequired {
                    bound: "pause_on_main_red",
                    ..
                }
            ),
            "failing commit status sharing check run name must pause auto-merge, got: {dec_same_name:?}"
        );

        let contradictory_agg = order_up_adapters::github::parse_commit_checks(
            &json!({"check_runs": []}),
            Some(&json!({
                "state": "failure",
                "total_count": 0,
                "statuses": []
            })),
        );
        assert!(contradictory_agg.incomplete_or_contradictory);
        let dec_contradictory = evaluate_auto_merge_bounds(&AutoMergeEvalInput {
            bounds: &main_red_bounds,
            profile: &profile,
            info: &info,
            review_detail: &review,
            coder_provider: "codex",
            coder_model: "gpt-5.3-codex",
            coder_family: Some("openai"),
            diff_stats: None,
            had_human_intervention: false,
            recent_merges_in_hour: 0,
            main_checks: Some(Ok(&contradictory_agg)),
        });
        assert!(
            matches!(
                dec_contradictory,
                AutoMergeDecision::HumanMergeRequired {
                    bound: "pause_on_main_red",
                    ..
                }
            ),
            "contradictory base-branch commit status aggregate must pause auto-merge, got: {dec_contradictory:?}"
        );
    }
}
