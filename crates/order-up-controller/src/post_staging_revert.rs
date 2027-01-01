//! Opt-in post-staging-deploy failure -> clean **draft** revert PR automation.
//!
//! Hard boundaries enforced fail-closed:
//! - Strict per-target opt-in (`profile.post_staging_revert.enabled == true`).
//! - Refuses hosted read-only mode, `land_dry_run`, read-only repositories,
//!   production-deployed targets, and release branches (`release/*`, `prod*`).
//! - Always opens a **draft** PR (`draft: true`), never promotes or auto-merges,
//!   and never triggers production rollbacks or release workflows.
//! - Scrubs secrets from all failure summaries/commit text and validates PR URLs
//!   strictly through [`PrRef::parse_github_pr`].
//! - Uses a per-target single-flight guard, isolated temp checkouts, durable
//!   claim-before-side-effects (`insert_run` before push/PR), per-commit synthetic
//!   issue IDs (avoiding `one_open_issue` collisions), and durable target-level cooldown.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::{Context, Result};
use order_up_adapters::command::{CommandRunner, CommandSpec};
use order_up_adapters::git::GitOps;
use order_up_adapters::github::{CreateDraftPrRequest, GitHub, PullRequestState};
use order_up_core::config::RuntimeMode;
use order_up_core::forge::PrRef;
use order_up_core::land_queue::scrub_secrets;
use order_up_core::lessons::{
    post_staging_revert_issue_uuid, post_staging_revert_run_id, PostStagingRevertInputs,
    POST_STAGING_REVERT_TASK,
};
use order_up_core::visual_qa::BrowserVisualArtifactRef;
use order_up_core::{format_utc_seconds, OrderUpError, TargetProfile};
use order_up_db::{InsertRunRequest, OrderUpWriteDb, OrderWriteError, UpdateRunFieldsRequest};
use serde_json::json;

use crate::config::ControllerConfig;

/// Context captured from a failing `post-staging-deploy` verification or staging QA check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostStagingFailureContext {
    pub offending_sha: String,
    pub offending_pr_url: Option<String>,
    pub offending_run_id: Option<String>,
    pub failing_stage: String,
    pub failing_trigger: String,
    pub failing_receipt_id: Option<i64>,
    pub failing_summary: String,
    pub trace_diff_headline: Option<String>,
    pub visual_artifacts: Vec<BrowserVisualArtifactRef>,
}

/// Payload when an offending commit cannot be validated for revert.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidCommitSkip {
    pub reason: String,
}

/// Payload when an offending commit is older than `max_age_hours`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TooOldSkip {
    pub age_hours: i64,
    pub max_age_hours: u32,
}

/// Payload when a draft revert run already exists for `(target_id, offending_sha)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupedSkip {
    pub existing_run_id: String,
}

/// Payload when target-level `cooldown_hours` suppresses another revert PR.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CooldownSkip {
    pub cooldown_hours: u32,
}

/// Payload when `git revert` encounters conflicts or fails cleanly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictSkip {
    pub reason: String,
}

/// Payload when a clean draft revert PR was opened and recorded durably.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenedDraftRevert {
    pub run_id: String,
    pub pr_url: String,
    pub branch: String,
    pub revert_sha: String,
}

/// Deterministic outcome of evaluating a post-staging failure for draft revert PR creation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostStagingRevertOutcome {
    SkippedDisabled,
    SkippedNotPostStaging,
    SkippedProductionProtected,
    SkippedReadOnly,
    SkippedDryRun,
    SkippedInFlight,
    SkippedInvalidCommit(InvalidCommitSkip),
    SkippedAlreadyReverted,
    SkippedTooOld(TooOldSkip),
    SkippedNonSingleParent,
    SkippedDeduped(DedupedSkip),
    SkippedCooldown(CooldownSkip),
    SkippedConflict(ConflictSkip),
    OpenedDraftPr(OpenedDraftRevert),
}

fn in_flight_targets() -> &'static Mutex<HashSet<(std::path::PathBuf, String)>> {
    static SET: OnceLock<Mutex<HashSet<(std::path::PathBuf, String)>>> = OnceLock::new();
    SET.get_or_init(|| Mutex::new(HashSet::new()))
}

struct TargetInFlightGuard {
    key: (std::path::PathBuf, String),
}

impl TargetInFlightGuard {
    fn try_acquire(state_dir: &std::path::Path, target_id: &str) -> Option<Self> {
        let key = (state_dir.to_path_buf(), target_id.to_owned());
        let mut guard = in_flight_targets()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if guard.insert(key.clone()) {
            Some(Self { key })
        } else {
            None
        }
    }
}

impl Drop for TargetInFlightGuard {
    fn drop(&mut self) {
        let mut guard = in_flight_targets()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.key);
    }
}

fn cooldown_setting_key(target_id: &str) -> String {
    format!("post_staging_revert:last:{target_id}")
}

fn is_valid_hex40(s: &str) -> bool {
    s.len() == 40
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn sanitize_public_line(raw: &str, max_chars: usize) -> String {
    let scrubbed = scrub_secrets(raw);
    let cleaned: String = scrubbed
        .chars()
        .map(|c| {
            if matches!(c, '\n' | '\r' | '\t' | '|' | '`') || c.is_control() {
                ' '
            } else {
                c
            }
        })
        .collect();
    let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= max_chars {
        collapsed
    } else {
        let truncated: String = collapsed
            .chars()
            .take(max_chars.saturating_sub(1))
            .collect();
        format!("{truncated}…")
    }
}

/// Validates an offending PR URL strictly via [`PrRef::parse_github_pr`] and
/// enforces repository affinity so credentialed or injected URLs never enter public PRs.
pub fn canonicalize_offending_pr_url(raw: Option<&str>, repository: &str) -> Option<String> {
    let candidate = raw?.trim();
    let pr = PrRef::parse_github_pr(candidate)?;
    if !pr.repo().path().as_str().eq_ignore_ascii_case(repository) {
        return None;
    }
    Some(pr.canonical_url())
}

fn is_production_deployment(deployment: &str) -> bool {
    let lower = deployment.to_ascii_lowercase();
    lower
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|tok| tok.starts_with("prod") || matches!(tok, "prd" | "live"))
}

fn is_protected_release_branch(branch: &str) -> bool {
    let lower = branch.trim().to_ascii_lowercase();
    lower.starts_with("release/")
        || lower.starts_with("release-")
        || lower.starts_with("releases/")
        || lower == "release"
        || lower == "prod"
        || lower == "production"
        || lower.starts_with("prod/")
        || lower.starts_with("production/")
}

fn is_revert_commit(subject: &str, body: &str) -> bool {
    let lower_subject = subject.trim().to_ascii_lowercase();
    if lower_subject.starts_with("revert ")
        || lower_subject.starts_with("revert:")
        || lower_subject.starts_with("revert(")
    {
        return true;
    }
    body.to_ascii_lowercase().contains("this reverts commit ")
}

/// Renders a deterministic, secret-scrubbed public draft revert PR body linking
/// the failing post-staging receipt, optional runtime trace diff, and sanitized
/// visual QA frames.
pub fn render_draft_revert_pr_body(
    repository: &str,
    offending_sha: &str,
    offending_subject: &str,
    ctx: &PostStagingFailureContext,
) -> String {
    let short_sha = &offending_sha[..offending_sha.len().min(12)];
    let mut body = String::new();
    body.push_str("## Summary\n\n");
    body.push_str(&format!(
        "Draft revert of `{short_sha}` (`{}`) opened automatically after a `{}` failure on staging.\n\n",
        sanitize_public_line(offending_subject, 140),
        sanitize_public_line(&ctx.failing_trigger, 48),
    ));
    body.push_str(
        "> **Draft only — human approval required:** This PR is opened strictly as a draft, is excluded from automatic promotion and landing, and leaves all production release gates untouched.\n\n",
    );

    body.push_str("## Failing Post-Staging Evidence\n\n");
    body.push_str(&format!("- **Reverted commit:** `{offending_sha}`\n"));
    if let Some(canonical_pr) =
        canonicalize_offending_pr_url(ctx.offending_pr_url.as_deref(), repository)
    {
        body.push_str(&format!("- **Original PR:** {canonical_pr}\n"));
    }
    body.push_str(&format!(
        "- **Failing stage:** `{}` (trigger `{}`)\n",
        sanitize_public_line(&ctx.failing_stage, 64),
        sanitize_public_line(&ctx.failing_trigger, 48),
    ));
    if let Some(receipt_id) = ctx.failing_receipt_id {
        body.push_str(&format!("- **Verification receipt:** `#{receipt_id}`\n"));
    }
    let summary = sanitize_public_line(&ctx.failing_summary, 280);
    if !summary.is_empty() {
        body.push_str(&format!("- **Failure summary:** {summary}\n"));
    }
    if let Some(trace) = ctx
        .trace_diff_headline
        .as_deref()
        .map(|s| sanitize_public_line(s, 200))
        .filter(|s| !s.is_empty())
    {
        body.push_str(&format!("- **Runtime trace diff:** `{trace}`\n"));
    }

    if !ctx.visual_artifacts.is_empty() {
        body.push_str("\n### Visual Browser QA Screenshots\n\n");
        body.push_str(
            "| Criterion | Outcome | Frame | Format | Artifact |\n| --- | --- | --- | --- | --- |\n",
        );
        for item in ctx.visual_artifacts.iter().take(12) {
            let dims = match (item.width, item.height) {
                (Some(w), Some(h)) => format!("{w}×{h}"),
                _ => "—".to_owned(),
            };
            let sha_prefix = &item.sha256[..item.sha256.len().min(12)];
            body.push_str(&format!(
                "| `{}` | {} | `{}` (step {}) | `{}` ({dims}, {} B) | `{}` (`sha256:{sha_prefix}`) |\n",
                sanitize_public_line(&item.criterion, 48),
                item.outcome.as_str().to_ascii_uppercase(),
                item.kind.as_str(),
                item.step,
                item.mime.as_str(),
                item.byte_len,
                sanitize_public_line(&item.artifact_id, 48),
            ));
        }
    }

    body.push_str("\n## Next Steps\n\n");
    body.push_str("1. Confirm the staging failure is caused by the reverted commit rather than a staging environment flake.\n");
    body.push_str("2. Review the clean revert diff and mark this PR ready for merge if you want to land the revert.\n");
    body
}

/// Evaluates a failing `post-staging-deploy` observation and, when opted-in and safe,
/// prepares a clean `git revert` commit and opens a **draft** PR linked to the failure evidence.
#[allow(clippy::too_many_arguments)]
pub async fn maybe_open_post_staging_draft_revert(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    git: &GitOps,
    github: &dyn GitHub,
    runner: &Arc<dyn CommandRunner>,
    enforce_signing: bool,
    target_id: &str,
    profile: &TargetProfile,
    ctx: &PostStagingFailureContext,
) -> Result<PostStagingRevertOutcome> {
    if !profile.post_staging_revert.enabled {
        return Ok(PostStagingRevertOutcome::SkippedDisabled);
    }
    if ctx.failing_trigger != "post-staging-deploy" {
        return Ok(PostStagingRevertOutcome::SkippedNotPostStaging);
    }
    if is_production_deployment(&profile.deployment) || is_protected_release_branch(&profile.branch)
    {
        return Ok(PostStagingRevertOutcome::SkippedProductionProtected);
    }
    if config.land_dry_run {
        return Ok(PostStagingRevertOutcome::SkippedDryRun);
    }
    if (config.runtime == RuntimeMode::Remote && !config.github_write_enabled)
        || github.is_read_only_for(&profile.repository)
    {
        return Ok(PostStagingRevertOutcome::SkippedReadOnly);
    }
    let offending_sha = ctx.offending_sha.trim().to_ascii_lowercase();
    if !is_valid_hex40(&offending_sha) {
        return Ok(PostStagingRevertOutcome::SkippedInvalidCommit(
            InvalidCommitSkip {
                reason: "offending_sha must be a 40-hex commit SHA".to_owned(),
            },
        ));
    }

    let Some(_in_flight) = TargetInFlightGuard::try_acquire(&config.state, target_id) else {
        return Ok(PostStagingRevertOutcome::SkippedInFlight);
    };

    let now = db.now();
    let now_unix = now.unix_timestamp();
    let run_id = post_staging_revert_run_id(target_id, &offending_sha);
    let issue_uuid = post_staging_revert_issue_uuid(target_id, &offending_sha);
    let synthetic_issue_id = crate::controller::synthetic_trackerless_issue_id(
        uuid::Uuid::parse_str(&issue_uuid).expect("valid v5 uuid"),
    );

    // Durable exact-commit dedupe before touching git or GitHub.
    if let Some(existing) = db.read_handle().run_by_id(&run_id).await? {
        return Ok(PostStagingRevertOutcome::SkippedDeduped(DedupedSkip {
            existing_run_id: existing.id,
        }));
    }

    // Durable target-level cooldown check across distinct commits.
    let cooldown_key = cooldown_setting_key(target_id);
    let cooldown_secs = i64::from(profile.post_staging_revert.cooldown_hours) * 3600;
    if let Some(last_val) = db.setting_value(&cooldown_key).await? {
        if let Some(last_ts) = last_val.get("ts").and_then(serde_json::Value::as_i64) {
            if now_unix.saturating_sub(last_ts) < cooldown_secs {
                return Ok(PostStagingRevertOutcome::SkippedCooldown(CooldownSkip {
                    cooldown_hours: profile.post_staging_revert.cooldown_hours,
                }));
            }
        }
    }

    // Prepare a unique isolated checkout of the target branch (never clobbering another task's dir).
    let short_sha = &offending_sha[..12];
    let reverts_parent = config.state.join("post-staging-reverts").join(target_id);
    std::fs::create_dir_all(&reverts_parent)?;
    let work_tmp = tempfile::Builder::new()
        .prefix(&format!("revert-{short_sha}-"))
        .tempdir_in(&reverts_parent)?;
    let work_dir = work_tmp.path().join("repo");

    let remote_url = config.source_remote(target_id, profile);
    let target_git = git.for_target(profile);
    target_git
        .prepare_checkout(
            &config.state,
            target_id,
            &profile.repository,
            &profile.branch,
            &remote_url,
            &work_dir,
        )
        .await
        .context("prepare checkout for post-staging draft revert")?;

    // Verify offending_sha is an ancestor of HEAD on the target branch.
    let ancestor = runner
        .run(
            CommandSpec::new(
                "git",
                vec![
                    "-c".into(),
                    "core.hooksPath=/dev/null".into(),
                    "merge-base".into(),
                    "--is-ancestor".into(),
                    offending_sha.clone(),
                    "HEAD".into(),
                ],
            )
            .with_cwd(&work_dir),
        )
        .await?;
    if !ancestor.success() {
        return Ok(PostStagingRevertOutcome::SkippedInvalidCommit(
            InvalidCommitSkip {
                reason: "offending_sha is not an ancestor of target branch HEAD".to_owned(),
            },
        ));
    }

    // Inspect parents, commit timestamp, subject, and body (for revert-loop detection).
    let show = runner
        .run(
            CommandSpec::new(
                "git",
                vec![
                    "-c".into(),
                    "core.hooksPath=/dev/null".into(),
                    "show".into(),
                    "-s".into(),
                    "--format=%P%n%ct%n%s%n%b".into(),
                    offending_sha.clone(),
                ],
            )
            .with_cwd(&work_dir),
        )
        .await?;
    if !show.success() {
        return Ok(PostStagingRevertOutcome::SkippedInvalidCommit(
            InvalidCommitSkip {
                reason: "could not inspect offending commit metadata".to_owned(),
            },
        ));
    }
    let show_text = String::from_utf8_lossy(&show.stdout);
    let mut lines = show_text.lines();
    let parents_line = lines.next().unwrap_or("");
    let commit_ts: i64 = lines.next().unwrap_or("0").trim().parse().unwrap_or(0);
    let subject = lines.next().unwrap_or("").trim().to_owned();
    let commit_body: String = lines.collect::<Vec<_>>().join("\n");

    let parent_count = parents_line.split_whitespace().count();
    if parent_count != 1 {
        return Ok(PostStagingRevertOutcome::SkippedNonSingleParent);
    }
    if is_revert_commit(&subject, &commit_body) {
        return Ok(PostStagingRevertOutcome::SkippedAlreadyReverted);
    }
    let age_secs = now_unix.saturating_sub(commit_ts);
    let max_age_secs = i64::from(profile.post_staging_revert.max_age_hours) * 3600;
    if commit_ts <= 0 || age_secs > max_age_secs {
        return Ok(PostStagingRevertOutcome::SkippedTooOld(TooOldSkip {
            age_hours: age_secs / 3600,
            max_age_hours: profile.post_staging_revert.max_age_hours,
        }));
    }

    // Run a clean `git revert` on a dedicated revert branch; abort cleanly on any conflict.
    let branch = format!("revert/post-staging-{short_sha}");
    let checkout_branch = runner
        .run(
            CommandSpec::new(
                "git",
                vec![
                    "-c".into(),
                    "core.hooksPath=/dev/null".into(),
                    "checkout".into(),
                    "-B".into(),
                    branch.clone(),
                ],
            )
            .with_cwd(&work_dir),
        )
        .await?;
    if !checkout_branch.success() {
        return Ok(PostStagingRevertOutcome::SkippedConflict(ConflictSkip {
            reason: "could not create revert branch".to_owned(),
        }));
    }

    let mut revert_args: Vec<String> = vec![
        "-c".into(),
        "core.hooksPath=/dev/null".into(),
        "-c".into(),
        "user.name=Order Up".into(),
        "-c".into(),
        "user.email=order-up@users.noreply.github.com".into(),
    ];
    if enforce_signing {
        if let Some(ref key) = config.signing_key {
            revert_args.extend([
                "-c".into(),
                "gpg.format=ssh".into(),
                "-c".into(),
                format!("user.signingkey={}", key.display()),
            ]);
        }
        revert_args.extend(["-c".into(), "commit.gpgsign=true".into()]);
    } else {
        revert_args.extend(["-c".into(), "commit.gpgsign=false".into()]);
    }
    if profile.signoff {
        revert_args.extend(["revert".into(), "--signoff".into(), "--no-edit".into()]);
    } else {
        revert_args.extend(["revert".into(), "--no-edit".into()]);
    }
    revert_args.push(offending_sha.clone());

    let mut revert_spec = CommandSpec::new("git", revert_args).with_cwd(&work_dir);
    if !enforce_signing {
        revert_spec = revert_spec
            .with_env("GIT_CONFIG_NOSYSTEM", "1")
            .with_env("GIT_CONFIG_GLOBAL", "/dev/null");
    }

    let revert_out = runner.run(revert_spec).await?;
    if !revert_out.success() {
        let _ = runner
            .run(
                CommandSpec::new(
                    "git",
                    vec![
                        "-c".into(),
                        "core.hooksPath=/dev/null".into(),
                        "revert".into(),
                        "--abort".into(),
                    ],
                )
                .with_cwd(&work_dir),
            )
            .await;
        return Ok(PostStagingRevertOutcome::SkippedConflict(ConflictSkip {
            reason: sanitize_public_line(&String::from_utf8_lossy(&revert_out.stderr), 200),
        }));
    }

    let revert_sha = target_git
        .rev_parse(&work_dir, "HEAD")
        .await
        .context("resolve revert commit SHA")?;

    // Build fully redacted body & task_spec and claim the durable run row BEFORE
    // pushing any branch or opening any GitHub PR so crashes/races never orphan PRs.
    let body = render_draft_revert_pr_body(&profile.repository, &offending_sha, &subject, ctx);
    let pr_title = format!(
        "revert: {} (post-staging failure)",
        sanitize_public_line(&subject, 90)
    );
    let canonical_pr =
        canonicalize_offending_pr_url(ctx.offending_pr_url.as_deref(), &profile.repository);
    let scrubbed_trace = ctx
        .trace_diff_headline
        .as_deref()
        .map(|s| sanitize_public_line(s, 200))
        .filter(|s| !s.is_empty());
    let inputs = PostStagingRevertInputs {
        offending_sha: offending_sha.clone(),
        offending_pr_url: canonical_pr,
        offending_run_id: ctx.offending_run_id.clone(),
        failing_stage: sanitize_public_line(&ctx.failing_stage, 64),
        failing_trigger: sanitize_public_line(&ctx.failing_trigger, 48),
        failing_receipt_id: ctx.failing_receipt_id,
        failing_summary: sanitize_public_line(&ctx.failing_summary, 280),
        trace_diff_headline: scrubbed_trace,
        visual_artifacts: ctx.visual_artifacts.clone(),
    };
    let mut task_inputs = serde_json::to_value(&inputs)?;
    if let Some(obj) = task_inputs.as_object_mut() {
        obj.insert("kind".into(), json!(POST_STAGING_REVERT_TASK));
    }
    let task_spec = serde_json::to_string(&json!({ "inputs": task_inputs }))?;
    let identifier = format!("REVERT-{}", &short_sha[..8]);

    match db
        .insert_run(InsertRunRequest {
            run_id: Some(run_id.clone()),
            issue_id: synthetic_issue_id,
            identifier,
            title: pr_title.clone(),
            instructions: body.clone(),
            fingerprint: format!("post-staging-revert:{target_id}:{offending_sha}"),
            target_id: target_id.to_owned(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(task_spec),
            feedback_parent: None,
            attach_kind: Some("upkeep".to_owned()),
            initial_stage: "preparing".to_owned(),
            initial_summary: format!(
                "Claimed post-staging draft revert for {short_sha} ({}) at {}",
                sanitize_public_line(&ctx.failing_stage, 64),
                format_utc_seconds(now)
            ),
        })
        .await
    {
        Ok(_) => {}
        Err(OrderWriteError::Domain(OrderUpError::Conflict(_))) => {
            return Ok(PostStagingRevertOutcome::SkippedDeduped(DedupedSkip {
                existing_run_id: run_id,
            }));
        }
        Err(err) => return Err(err.into()),
    }

    // Push the clean revert branch and open (or reuse) a strictly DRAFT PR.
    let publish_res: Result<String> = async {
        target_git
            .push_branch(&work_dir, &revert_sha, &branch)
            .await
            .context("push post-staging revert branch")?;

        if let Some(existing_pr) = github
            .find_branch_pr(&profile.repository, &profile.branch, &branch, &revert_sha)
            .await
            .ok()
            .flatten()
            .filter(|pr| pr.state == PullRequestState::Open)
        {
            return Ok(existing_pr.url);
        }

        let body_file = work_dir.join(".order-up-draft-revert-body.md");
        std::fs::write(&body_file, &body)?;
        github
            .create_draft_pr(&CreateDraftPrRequest {
                repository: profile.repository.clone(),
                base_branch: profile.branch.clone(),
                head_branch: branch.clone(),
                title: pr_title,
                body_file,
                cwd: Some(work_dir.clone()),
            })
            .await
            .context("open draft revert PR")
    }
    .await;

    let pr_url = match publish_res {
        Ok(url) => url,
        Err(err) => {
            let _ = db
                .update_run_fields(UpdateRunFieldsRequest {
                    run_id: run_id.clone(),
                    stage: Some("failed".to_owned()),
                    head: Some(revert_sha.clone()),
                    tree: None,
                    base: Some(offending_sha.clone()),
                    stage_hash: None,
                    agent_id: None,
                    summary: Some(sanitize_public_line(
                        &format!("Post-staging draft revert failed: {err}"),
                        240,
                    )),
                    pr_url: None,
                    published_head: None,
                    published_branch: None,
                })
                .await;
            return Err(err);
        }
    };

    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: run_id.clone(),
        stage: Some("pr_open".to_owned()),
        head: Some(revert_sha.clone()),
        tree: None,
        base: Some(offending_sha.clone()),
        stage_hash: None,
        agent_id: None,
        summary: Some(format!(
            "Draft revert PR opened for {short_sha} after post-staging-deploy failure ({}) at {}",
            sanitize_public_line(&ctx.failing_stage, 64),
            format_utc_seconds(now)
        )),
        pr_url: Some(pr_url.clone()),
        published_head: Some(revert_sha.clone()),
        published_branch: Some(branch.clone()),
    })
    .await
    .context("persist opened post-staging draft revert PR URL")?;

    db.set_setting(
        cooldown_key,
        json!({
            "run_id": run_id,
            "offending_sha": offending_sha,
            "ts": now_unix,
        }),
    )
    .await
    .context("persist post-staging revert cooldown timestamp")?;

    Ok(PostStagingRevertOutcome::OpenedDraftPr(OpenedDraftRevert {
        run_id,
        pr_url,
        branch,
        revert_sha,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::visual_qa::{VisualArtifactKind, VisualArtifactMime, VisualArtifactOutcome};

    #[test]
    fn production_and_release_guards_reject_variants() {
        assert!(is_production_deployment("Production"));
        assert!(is_production_deployment("linode-prod"));
        assert!(is_production_deployment("prod1"));
        assert!(is_production_deployment("prodservice"));
        assert!(is_production_deployment("prd"));
        assert!(is_production_deployment("live"));
        assert!(!is_production_deployment("Staging"));
        assert!(!is_production_deployment("Manual"));
        assert!(!is_production_deployment("Non-reproducible staging"));

        assert!(is_protected_release_branch("release/v1.2"));
        assert!(is_protected_release_branch("release-2026"));
        assert!(is_protected_release_branch("prod"));
        assert!(!is_protected_release_branch("main"));
        assert!(!is_protected_release_branch("staging"));
    }

    #[test]
    fn revert_commit_detection_handles_case_scope_and_body_footer() {
        assert!(is_revert_commit("Revert \"feat: add checkout\"", ""));
        assert!(is_revert_commit("revert(ui): undo checkout", ""));
        assert!(is_revert_commit("REVERT: undo checkout", ""));
        assert!(is_revert_commit(
            "fix(ui): roll back broken form",
            "This reverts commit deadbeefdeadbeefdeadbeefdeadbeefdeadbeef."
        ));
        assert!(!is_revert_commit(
            "feat(ui): update checkout",
            "normal body"
        ));
    }

    #[test]
    fn draft_revert_body_scrubs_secrets_validates_pr_url_and_links_screenshots() {
        let sha = "a".repeat(40);
        let ctx = PostStagingFailureContext {
            offending_sha: sha.clone(),
            offending_pr_url: Some("https://github.com/example/app/pull/42".to_owned()),
            offending_run_id: Some("run-42".to_owned()),
            failing_stage: "staging-smoke".to_owned(),
            failing_trigger: "post-staging-deploy".to_owned(),
            failing_receipt_id: Some(901),
            failing_summary:
                "HTTP 500 with token ghp_1234567890abcdef1234567890abcdef1234 | pipe\nnewline"
                    .to_owned(),
            trace_diff_headline: Some("new error span checkout::submit".to_owned()),
            visual_artifacts: vec![BrowserVisualArtifactRef {
                artifact_id: "vis-0123456789abcdef01234567".to_owned(),
                criterion: "checkout-flow".to_owned(),
                step: 3,
                kind: VisualArtifactKind::Failure,
                outcome: VisualArtifactOutcome::Fail,
                mime: VisualArtifactMime::Jpeg,
                sha256: "f".repeat(64),
                byte_len: 14_320,
                width: Some(1280),
                height: Some(720),
            }],
        };

        let body =
            render_draft_revert_pr_body("example/app", &sha, "feat(ui): update checkout", &ctx);
        assert!(body.contains("Draft only — human approval required"));
        assert!(body.contains("production release gates untouched"));
        assert!(body.contains("https://github.com/example/app/pull/42"));
        assert!(body.contains("`#901`"));
        assert!(body.contains("new error span checkout::submit"));
        assert!(body.contains("Visual Browser QA Screenshots"));
        assert!(body.contains("vis-0123456789abcdef01234567"));
        assert!(body.contains("1280×720"));
        assert!(!body.contains("ghp_1234567890abcdef1234567890abcdef1234"));

        // Credentialed or cross-repo PR URLs must be rejected from PR body.
        assert!(canonicalize_offending_pr_url(
            Some("https://user:secret@github.com/example/app/pull/42"),
            "example/app"
        )
        .is_none());
        assert!(canonicalize_offending_pr_url(
            Some("https://github.com/other/repo/pull/42"),
            "example/app"
        )
        .is_none());
    }
}
